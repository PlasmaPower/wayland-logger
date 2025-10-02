mod drm;
mod message;
mod socket;

use crate::message::WaylandMessage;
use clap::Parser;
use drm::{dma_buf_export_wait_sync_file, DrmHandle, TimelineAndPoint};
use eyre::{bail, ensure, eyre, Context, Result};
use fnv::FnvHashMap;
use image::{ImageBuffer, Rgba};
use log::{info, trace, warn};
use memmap2::Mmap;
use parking_lot::Mutex;
use socket::UnixStreamPlus;
use std::{
    ops::DerefMut,
    os::fd::{AsFd, OwnedFd},
    path::{Path, PathBuf},
    sync::{atomic::AtomicUsize, Arc},
};
use tokio::{
    net::{UnixListener, UnixStream},
    select,
};

#[derive(Debug, Clone)]
struct ShmBufferData {
    mmap: Arc<Mutex<Mmap>>,
    offset: u32,
    width: u32,
    height: u32,
    stride: u32,
    fmt: u32,
}

#[derive(Debug, Clone)]
struct DmaBufferData {
    fds: Vec<Arc<OwnedFd>>,
    // TODO: other data
}

#[derive(Debug, Clone)]
enum BufferData {
    Shm(ShmBufferData),
    Dma(DmaBufferData),
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Rect {
    x: u32,
    y: u32,
    w: u32,
    h: u32,
}

impl Rect {
    #[must_use]
    fn scale(mut self, scale: u32) -> Rect {
        self.x *= scale;
        self.y *= scale;
        self.w *= scale;
        self.h *= scale;
        self
    }
}

#[derive(Debug, Clone)]
enum Object {
    // Core
    Display,
    Registry,

    // Globals
    Compositor,
    LinuxDrmSyncobjManager,
    LinuxDmabuf,
    SecurityContextManager,
    Shm,

    // Instances
    Surface {
        attached_buf_id: Option<u32>,
        buffer_scale: u32,
        damage: Vec<Rect>,
        buffer_damage: Vec<Rect>,
        acquire_point: Option<TimelineAndPoint>,
        release_point: Option<TimelineAndPoint>,
    },
    Buffer(BufferData),
    LinuxDrmSyncobjTimeline {
        fd: Arc<OwnedFd>,
    },
    LinuxDrmSyncobjSurface {
        surface_id: u32,
    },
    LinuxBufferParams {
        fds: Vec<Arc<OwnedFd>>,
    },
    ShmPool {
        mmap: Arc<Mutex<Mmap>>,
    },
}

struct ConnectionState {
    global_state: Arc<GlobalState>,
    objects: FnvHashMap<u32, Object>,
}

impl ConnectionState {
    fn new(global_state: Arc<GlobalState>) -> Self {
        let mut objects = FnvHashMap::default();
        objects.insert(1, Object::Display);
        Self {
            global_state,
            objects,
        }
    }
}

fn parse_u32(data: &mut &[u8]) -> Result<u32> {
    ensure!(data.len() >= 4, "data is too small for a u32");
    let num = u32::from_ne_bytes(data[..4].try_into().unwrap());
    *data = &data[4..];
    Ok(num)
}

fn parse_string(data: &mut &[u8]) -> Result<String> {
    let len = parse_u32(data).wrap_err("error parsing string length")? as usize;
    let len_padded = len.next_multiple_of(32 / 8);
    ensure!(
        data.len() >= len_padded,
        "data is too small for string data",
    );
    let mut s = String::from_utf8(data[..len].to_vec()).wrap_err("string is not valid UTF-8")?;
    if s.ends_with('\0') {
        s.pop();
    } else {
        warn!("String is not null terminated");
    }
    *data = &data[len_padded..];
    Ok(s)
}

impl ConnectionState {
    async fn handle_client_message(
        &mut self,
        message: WaylandMessage<'_>,
        fds: &mut [Arc<OwnedFd>],
        fd_idx: &mut usize,
    ) -> Result<()> {
        let obj = self.objects.get_mut(&message.header.object_id);
        trace!(
            "Request object {} ({:?}) opcode {}",
            message.header.object_id,
            obj,
            message.header.opcode,
        );
        let mut data = message.arguments;
        match (obj, message.header.opcode) {
            (Some(Object::Display), 1) => {
                // get_registry
                let new_id = parse_u32(&mut data)?;
                self.objects.insert(new_id, Object::Registry);
            }
            (Some(Object::Registry), 0) => {
                // bind
                let _name = parse_u32(&mut data)?;
                let iface_str = parse_string(&mut data)?;
                let _iface_version = parse_u32(&mut data)?;
                let new_id = parse_u32(&mut data)?;
                let known_iface = match iface_str.as_str() {
                    "wl_compositor" => Some(Object::Compositor),
                    "wp_linux_drm_syncobj_manager_v1" => Some(Object::LinuxDrmSyncobjManager),
                    "zwp_linux_dmabuf_v1" => Some(Object::LinuxDmabuf),
                    "wp_security_context_manager_v1" => Some(Object::SecurityContextManager),
                    "wl_shm" => Some(Object::Shm),
                    _ => None,
                };
                if let Some(known_iface) = known_iface {
                    self.objects.insert(new_id, known_iface);
                }
            }
            (Some(Object::Compositor), 0) => {
                // create_surface
                let new_id = parse_u32(&mut data)?;
                self.objects.insert(
                    new_id,
                    Object::Surface {
                        attached_buf_id: None,
                        buffer_scale: 1,
                        damage: Vec::new(),
                        buffer_damage: Vec::new(),
                        acquire_point: None,
                        release_point: None,
                    },
                );
            }
            (Some(Object::LinuxDrmSyncobjManager), 1) => {
                // get_surface
                let new_id = parse_u32(&mut data)?;
                let surface_id = parse_u32(&mut data)?;
                self.objects.entry(surface_id).or_insert(Object::Surface {
                    attached_buf_id: None,
                    buffer_scale: 1,
                    damage: Vec::new(),
                    buffer_damage: Vec::new(),
                    acquire_point: None,
                    release_point: None,
                });
                self.objects
                    .insert(new_id, Object::LinuxDrmSyncobjSurface { surface_id });
            }
            (Some(Object::LinuxDrmSyncobjManager), 2) => {
                // import_timeline
                let new_id = parse_u32(&mut data)?;
                let Some(fd) = fds.get(*fd_idx).cloned() else {
                    bail!("no fd supplied for wp_linux_drm_syncobj_manager_v1::import_timeline");
                };
                *fd_idx += 1;
                self.objects
                    .insert(new_id, Object::LinuxDrmSyncobjTimeline { fd });
            }
            (Some(Object::LinuxDrmSyncobjSurface { surface_id }), 1 | 2) => {
                // set_acquire_point or set_release_point
                let surface_id = *surface_id;
                let timeline_id = parse_u32(&mut data)?;
                let Some(Object::LinuxDrmSyncobjTimeline { fd: timeline_fd }) =
                    self.objects.get_mut(&timeline_id)
                else {
                    bail!("missing timeline with id {timeline_id}");
                };
                let point_hi = parse_u32(&mut data)?;
                let point_lo = parse_u32(&mut data)?;
                let point = TimelineAndPoint {
                    timeline_fd: timeline_fd.clone(),
                    point: point_lo as u64 | ((point_hi as u64) << 32),
                };
                let Some(Object::Surface {
                    acquire_point,
                    release_point,
                    ..
                }) = self.objects.get_mut(&surface_id)
                else {
                    bail!("missing surface with id {surface_id}");
                };
                if message.header.opcode == 1 {
                    *acquire_point = Some(point);
                } else {
                    *release_point = Some(point);
                }
            }
            (
                Some(Object::Surface {
                    attached_buf_id, ..
                }),
                1,
            ) => {
                // attach
                let buf_id = parse_u32(&mut data)?;
                *attached_buf_id = Some(buf_id);
                self.objects
                    .entry(buf_id)
                    .or_insert(Object::Buffer(BufferData::Unknown));
                info!("Buffer {} attach", buf_id);
            }
            (Some(Object::Surface { buffer_scale, .. }), 8) => {
                // set_buffer_scale
                *buffer_scale = parse_u32(&mut data)?;
            }
            (Some(Object::Surface { damage, .. }), 2) => {
                // damage
                damage.push(Rect {
                    x: parse_u32(&mut data)?,
                    y: parse_u32(&mut data)?,
                    w: parse_u32(&mut data)?,
                    h: parse_u32(&mut data)?,
                });
            }
            (Some(Object::Surface { buffer_damage, .. }), 9) => {
                // damage_buffer
                buffer_damage.push(Rect {
                    x: parse_u32(&mut data)?,
                    y: parse_u32(&mut data)?,
                    w: parse_u32(&mut data)?,
                    h: parse_u32(&mut data)?,
                });
            }
            (
                Some(Object::Surface {
                    attached_buf_id,
                    buffer_scale,
                    damage,
                    buffer_damage,
                    acquire_point,
                    release_point,
                }),
                6,
            ) => {
                // commit
                let attached_buf_id = attached_buf_id.take();
                let acquire_point = acquire_point.take();
                let release_point = release_point.take();
                let buffer_scale = *buffer_scale;
                let damage = std::mem::replace(damage, Vec::new());
                let mut buffer_damage = std::mem::replace(buffer_damage, Vec::new());
                let buffer = attached_buf_id.and_then(|id| self.objects.get(&id));
                info!("Buffer commit with acquire point {acquire_point:?} and release point {release_point:?}");
                if acquire_point.is_none() {
                    if let Some(Object::Buffer(BufferData::Dma(data))) = buffer {
                        for fd in &data.fds {
                            if matches!(dma_buf_export_wait_sync_file(fd), Ok(Some(_))) {
                                info!("Buffer has unused sync file!");
                            }
                        }
                    }
                    tokio::time::sleep(self.global_state.config.commit_delay.into()).await;
                }
                if let Some(acquire_point) = acquire_point {
                    let global_state = self.global_state.clone();
                    tokio::spawn(async move {
                        match global_state
                            .drm_handle
                            .wait_on_point(acquire_point.clone())
                            .await
                        {
                            Ok(()) => info!("Acquire point {acquire_point:?} signaled"),
                            Err(err) => {
                                warn!("Failed to wait on acquire point {acquire_point:?}: {err}")
                            }
                        }
                    });
                }
                if let Some(release_point) = release_point {
                    let global_state = self.global_state.clone();
                    tokio::spawn(async move {
                        match global_state
                            .drm_handle
                            .wait_on_point(release_point.clone())
                            .await
                        {
                            Ok(()) => info!("Release point {release_point:?} signaled"),
                            Err(err) => {
                                warn!("Failed to wait on release point {release_point:?}: {err}")
                            }
                        }
                    });
                }
                if self.global_state.config.dump_shm_frames {
                    if let Some(Object::Buffer(BufferData::Shm(buffer))) = buffer {
                        if buffer.fmt == 0 {
                            let filename = format!(
                                "frame-{:04}.png",
                                self.global_state
                                    .shm_frame_idx
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                            );
                            buffer_damage
                                .extend(damage.iter().cloned().map(|d| d.scale(buffer_scale)));
                            dump_shm_frame(buffer, &buffer_damage, filename).await?;
                        } else {
                            warn!("Unsupported format {} for --dump-shm-frames", buffer.fmt);
                        }
                    }
                }
            }
            (Some(Object::Buffer(_)), 0) => {
                // destroy
                info!("Buffer {} destroyed", message.header.object_id);
            }
            (Some(Object::LinuxDmabuf), 1) => {
                // create_params
                let new_id = parse_u32(&mut data)?;
                self.objects
                    .insert(new_id, Object::LinuxBufferParams { fds: Vec::new() });
            }
            (Some(Object::LinuxBufferParams { fds: params_fds }), 1) => {
                // add
                let Some(fd) = fds.get(*fd_idx) else {
                    bail!("no fd supplied for zwp_linux_buffer_params_v1::add");
                };
                params_fds.push(fd.clone());
                *fd_idx += 1;
            }
            (Some(Object::LinuxBufferParams { fds: params_fds }), 3) => {
                // create_immed
                let new_id = parse_u32(&mut data)?;
                let params_fds = params_fds.clone();
                self.objects.insert(
                    new_id,
                    Object::Buffer(BufferData::Dma(DmaBufferData { fds: params_fds })),
                );
            }
            (Some(Object::SecurityContextManager), 1) => {
                // create_listener
                info!("Security context manager creating child listener");
                let Some(fd) = fds.get(*fd_idx) else {
                    bail!("no fd supplied for wp_security_context_manager_v1::create_listener");
                };
                let std_child_listener: std::os::unix::net::UnixListener = fd.try_clone()?.into();
                std_child_listener.set_nonblocking(true)?;
                let child_listener = UnixListener::from_std(std_child_listener)?;
                let proxied_listener = tempfile::Builder::new()
                    .prefix("wayland-logger-security-child")
                    .make(|path| UnixListener::bind(path))
                    .wrap_err("failed to create new unix socket")?;
                fds[*fd_idx] = Arc::new(proxied_listener.as_fd().try_clone_to_owned()?);
                accept_and_proxy(
                    self.global_state.clone(),
                    proxied_listener,
                    child_listener,
                    |c| &c,
                );
                *fd_idx += 2;
            }
            (Some(Object::Shm), 0) => {
                // create_pool
                let Some(fd) = fds.get(*fd_idx) else {
                    bail!("no fd supplied for wl_shm::create_pool");
                };
                let new_id = parse_u32(&mut data)?;
                let size = parse_u32(&mut data)?;
                let mmap = unsafe { memmap2::MmapOptions::new().len(size as usize).map(fd)? };
                self.objects.insert(
                    new_id,
                    Object::ShmPool {
                        mmap: Arc::new(Mutex::new(mmap)),
                    },
                );
                *fd_idx += 1;
            }
            (Some(Object::ShmPool { mmap }), 0) => {
                // create_buffer
                let mmap = mmap.clone();
                let new_id = parse_u32(&mut data)?;
                let offset = parse_u32(&mut data)?;
                let width = parse_u32(&mut data)?;
                let height = parse_u32(&mut data)?;
                let stride = parse_u32(&mut data)?;
                let fmt = parse_u32(&mut data)?;
                self.objects.insert(
                    new_id,
                    Object::Buffer(BufferData::Shm(ShmBufferData {
                        mmap,
                        offset,
                        width,
                        height,
                        stride,
                        fmt,
                    })),
                );
            }
            (Some(Object::ShmPool { mmap }), 2) => {
                // resize
                let size = parse_u32(&mut data)?;
                unsafe {
                    mmap.lock()
                        .remap(size as usize, memmap2::RemapOptions::new().may_move(true))?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    async fn handle_parent_message(&mut self, message: WaylandMessage<'_>) -> Result<()> {
        let obj = self.objects.get_mut(&message.header.object_id);
        trace!(
            "Event object {} ({:?}) opcode {}",
            message.header.object_id,
            obj,
            message.header.opcode,
        );
        let mut data = message.arguments;
        match (obj, message.header.opcode) {
            (Some(Object::Display), 1) => {
                // delete_id
                let id = parse_u32(&mut data)?;
                self.objects.remove(&id);
            }
            (Some(Object::Buffer(_)), 0) => {
                // release
                info!("Buffer {} released", message.header.object_id);
            }
            (Some(Object::LinuxBufferParams { fds: params_fds }), 0) => {
                // created
                let new_id = parse_u32(&mut data)?;
                let params_fds = params_fds.clone();
                self.objects.insert(
                    new_id,
                    Object::Buffer(BufferData::Dma(DmaBufferData { fds: params_fds })),
                );
            }
            _ => {}
        }
        Ok(())
    }
}

fn draw_damage<C: DerefMut<Target = [u8]>>(
    image: &mut ImageBuffer<Rgba<u8>, C>,
    rect: Rect,
    pixel: Rgba<u8>,
) {
    use std::cmp::min;

    if image.width() == 0 || image.height() == 0 || rect.w == 0 || rect.h == 0 {
        return;
    }

    let x1 = min(rect.x, image.width() - 1).saturating_sub(1);
    let y1 = min(rect.y, image.height() - 1).saturating_sub(1);
    let x2 = min(rect.x + rect.w + 1, image.width() - 1);
    let y2 = min(rect.y + rect.h + 1, image.height() - 1);
    for x in x1..=x2 {
        image.put_pixel(x, y1, pixel);
        image.put_pixel(x, y2, pixel);
    }
    for y in y1..=y2 {
        image.put_pixel(x1, y, pixel);
        image.put_pixel(x2, y, pixel);
    }
    for x in x1..=x2 {
        for y in y1..=y2 {
            let p = image.get_pixel_mut(x, y);
            // double alpha
            p[3] = p[3].saturating_mul(2);
            p[3] = p[3].saturating_add(1);
        }
    }
}

async fn dump_shm_frame(buffer: &ShmBufferData, buffer_damage: &[Rect], out: String) -> Result<()> {
    let buffer_data = buffer.mmap.lock();
    let mut rgba_data = Vec::with_capacity(buffer.width as usize * buffer.height as usize * 4);
    for row in 0..buffer.height {
        for col in 0..buffer.width {
            let base = (buffer.offset + row * buffer.stride + col * 4) as usize;
            rgba_data.push(buffer_data[base + 2]); // r
            rgba_data.push(buffer_data[base + 1]); // g
            rgba_data.push(buffer_data[base + 0]); // b
            rgba_data.push(buffer_data[base + 3] / 2); // a (halved)
        }
    }
    let mut image_data =
        ImageBuffer::<Rgba<u8>, _>::from_raw(buffer.width, buffer.height, rgba_data)
            .ok_or_else(|| eyre!("failed to create image buffer"))?;
    for damage in buffer_damage {
        draw_damage(&mut image_data, *damage, Rgba([255, 0, 0, 255]));
    }
    image_data.save(out)?;

    Ok(())
}

async fn handle_client_impl(
    global_state: Arc<GlobalState>,
    child_conn: UnixStream,
    parent_conn: UnixStream,
) -> Result<()> {
    let mut client_conn = UnixStreamPlus::new(child_conn);
    let mut parent_conn = UnixStreamPlus::new(parent_conn);
    let mut client_message_buf = Vec::new();
    let mut parent_message_buf = Vec::new();
    let mut state = ConnectionState::new(global_state);
    loop {
        select! {
            res = client_conn.receive_message(&mut client_message_buf) => {
                let mut fds = res?;
                let mut remaining_messages = client_message_buf.as_slice();
                let mut fd_idx = 0;
                while !remaining_messages.is_empty() {
                    let message = WaylandMessage::try_from(remaining_messages)?;
                    remaining_messages = &remaining_messages[message.header.message_length.into()..];
                    state.handle_client_message(message, &mut fds, &mut fd_idx).await.wrap_err("failed to handle client message")?;
                }
                if fds.len() != fd_idx {
                    warn!("Not all file descriptors accounted for");
                }
                parent_conn.send(&client_message_buf, &fds).await?;
            }
            res = parent_conn.receive_message(&mut parent_message_buf) => {
                let fds = res?;
                let mut remaining_messages = parent_message_buf.as_slice();
                while !remaining_messages.is_empty() {
                    let message = WaylandMessage::try_from(remaining_messages)?;
                    remaining_messages = &remaining_messages[message.header.message_length.into()..];
                    state.handle_parent_message(message).await.wrap_err("failed to handle parent message")?;
                }
                client_conn.send(&parent_message_buf, &fds).await?;
            }
        }
    }
}

async fn handle_client(
    global_state: Arc<GlobalState>,
    child_conn: UnixStream,
    parent_conn: UnixStream,
) {
    match handle_client_impl(global_state, child_conn, parent_conn).await {
        Ok(()) => {}
        Err(err) => {
            let io_err = err.downcast_ref::<std::io::Error>();
            if io_err
                .map(|e| {
                    use std::io::ErrorKind;
                    !matches!(
                        e.kind(),
                        ErrorKind::UnexpectedEof
                            | ErrorKind::ConnectionReset
                            | ErrorKind::BrokenPipe,
                    )
                })
                .unwrap_or(true)
            {
                warn!("Failed to forward Wayland requests: {err:#}");
            }
        }
    }
}

fn accept_and_proxy<C: Send + Sync + 'static>(
    global_state: Arc<GlobalState>,
    parent_display: impl AsRef<Path> + Send + Sync + 'static,
    child_display: C,
    get_child_display: fn(&C) -> &UnixListener,
) {
    tokio::spawn(async move {
        loop {
            let child_conn = get_child_display(&child_display)
                .accept()
                .await
                .expect("failed to accept incoming Wayland connection")
                .0;
            let parent_conn = UnixStream::connect(parent_display.as_ref())
                .await
                .expect("failed to connect to Wayland display");
            tokio::spawn(handle_client(global_state.clone(), child_conn, parent_conn));
        }
    });
}

#[derive(Parser)]
struct Config {
    #[arg(short, long, default_value = "0ms")]
    commit_delay: humantime::Duration,
    #[arg(long, default_value = "/dev/dri/card0")]
    drm_path: PathBuf,
    #[arg(long)]
    dump_shm_frames: bool,
    #[arg()]
    command: Vec<String>,
}

struct GlobalState {
    config: Config,
    drm_handle: DrmHandle,
    shm_frame_idx: AtomicUsize,
}

#[tokio::main]
async fn main() -> Result<()> {
    let config = Config::parse();

    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let mut parent_display = PathBuf::from(
        std::env::var("WAYLAND_DISPLAY")
            .or_else(|_| std::env::var("WAYLAND_SOCKET"))
            .wrap_err("failed to read WAYLAND_DISPLAY")?,
    );
    if parent_display.is_relative() {
        let runtime_dir = PathBuf::from(
            std::env::var("XDG_RUNTIME_DIR").wrap_err("failed to read XDG_RUNTIME_DIR")?,
        );
        parent_display = runtime_dir.join(parent_display);
    }

    // do an initial test connection
    UnixStream::connect(&parent_display)
        .await
        .wrap_err("failed to connect to Wayland display")?;

    let child_display = tempfile::Builder::new()
        .prefix("wayland-logger")
        .make(|path| UnixListener::bind(path))
        .wrap_err("failed to create new unix socket")?;

    let child_display_path = child_display.path().to_path_buf();

    let drm_handle = DrmHandle::new(&config.drm_path)
        .wrap_err("failed to open DRM device (set with cli opt)")?;
    let global_state = Arc::new(GlobalState {
        config,
        drm_handle,
        shm_frame_idx: Default::default(),
    });

    accept_and_proxy(global_state.clone(), parent_display, child_display, |f| {
        f.as_file()
    });

    let Some(command) = global_state.config.command.first() else {
        bail!("a command to run must be specified as an argument")
    };

    let status = tokio::process::Command::new(command)
        .args(&global_state.config.command[1..])
        .env("WAYLAND_DISPLAY", child_display_path)
        //.env_remove("DISPLAY")
        .env_remove("WAYLAND_SOCKET")
        .status()
        .await?;
    if !status.success() {
        bail!("child process didn't exit successfully: {status}");
    }

    Ok(())
}
