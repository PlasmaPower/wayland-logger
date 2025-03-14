mod message;
mod socket;

use crate::message::WaylandMessage;
use eyre::{bail, ensure, Context, Result};
use fnv::FnvHashMap;
use log::{debug, info, warn};
use parking_lot::Mutex;
use socket::FdCloseOnDrop;
use std::{
    os::unix::net::{UnixListener, UnixStream},
    path::PathBuf,
    sync::Arc,
};

#[derive(Debug, PartialEq, Eq, Clone)]
struct TimelineAndPoint {
    timeline_fd: Arc<FdCloseOnDrop>,
    point: u64,
}

#[derive(Debug, PartialEq, Eq, Clone)]
enum Object {
    // Core
    Display,
    Registry,

    // Globals
    Compositor,
    LinuxDrmSyncobjManager,

    // Instances
    Surface {
        acquire_point: Option<TimelineAndPoint>,
        release_point: Option<TimelineAndPoint>,
    },
    Buffer,
    LinuxDrmSyncobjTimeline {
        fd: Arc<FdCloseOnDrop>,
    },
    LinuxDrmSyncobjSurface {
        surface_id: u32,
    },
}

struct ConnectionState {
    objects: FnvHashMap<u32, Object>,
}

impl Default for ConnectionState {
    fn default() -> Self {
        let mut objects = FnvHashMap::default();
        objects.insert(1, Object::Display);
        Self { objects }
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
    ensure!(data.len() >= len, "data is too small for string data");
    let mut s = String::from_utf8(data[..len].to_vec()).wrap_err("string is not valid UTF-8")?;
    *data = &data[len..];
    if s.ends_with('\0') {
        s.pop();
    } else {
        warn!("String is not null terminated");
    }
    Ok(s)
}

fn handle_child_to_parent(
    state: Arc<Mutex<ConnectionState>>,
    mut child_conn: UnixStream,
    mut parent_conn: UnixStream,
) -> Result<()> {
    let mut message_buf = Vec::new();
    loop {
        let fds = socket::receive_message(&mut child_conn, &mut message_buf)?;
        if message_buf.is_empty() {
            return Ok(());
        }
        let mut state = state.lock();
        let mut remaining_messages = message_buf.as_slice();
        let mut remaining_fds = fds.as_slice();
        while !remaining_messages.is_empty() {
            // TODO: there might be more than one message in message_buf
            // How do we deal with fds from unknown request types?
            // It's hard to tell which fds belong to the requests we care about (namely, creating a timeline)
            // Maybe we can just hope it lines up? Or try to get the type of the fd somehow?
            let message = WaylandMessage::try_from(remaining_messages)?;
            remaining_messages = &remaining_messages[message.header.message_length.into()..];
            debug!(
                "Request object {} opcode {}",
                message.header.object_id, message.header.opcode,
            );
            let obj = state.objects.get_mut(&message.header.object_id);
            let mut data = message.arguments;
            match (obj, message.header.opcode) {
                (Some(Object::Display), 1) => {
                    // get_registry
                    let new_id = parse_u32(&mut data)?;
                    state.objects.insert(new_id, Object::Registry);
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
                        _ => None,
                    };
                    if let Some(known_iface) = known_iface {
                        state.objects.insert(new_id, known_iface);
                    }
                }
                (Some(Object::Compositor), 0) => {
                    // create_surface
                    let new_id = parse_u32(&mut data)?;
                    state.objects.insert(
                        new_id,
                        Object::Surface {
                            acquire_point: None,
                            release_point: None,
                        },
                    );
                }
                (Some(Object::LinuxDrmSyncobjManager), 1) => {
                    // get_surface
                    let new_id = parse_u32(&mut data)?;
                    let surface_id = parse_u32(&mut data)?;
                    state.objects.entry(surface_id).or_insert(Object::Surface {
                        acquire_point: None,
                        release_point: None,
                    });
                    state
                        .objects
                        .insert(new_id, Object::LinuxDrmSyncobjSurface { surface_id });
                }
                (Some(Object::LinuxDrmSyncobjManager), 2) => {
                    // import_timeline
                    let new_id = parse_u32(&mut data)?;
                    let Some(fd) = remaining_fds.first().cloned() else {
                        bail!(
                            "no fd supplied for wp_linux_drm_syncobj_manager_v1::import_timeline",
                        );
                    };
                    remaining_fds = &remaining_fds[1..];
                    state
                        .objects
                        .insert(new_id, Object::LinuxDrmSyncobjTimeline { fd });
                }
                (Some(Object::LinuxDrmSyncobjSurface { surface_id }), 1 | 2) => {
                    // set_acquire_point or set_release_point
                    let surface_id = *surface_id;
                    let timeline_id = parse_u32(&mut data)?;
                    let Some(Object::LinuxDrmSyncobjTimeline { fd: timeline_fd }) =
                        state.objects.get_mut(&timeline_id)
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
                    }) = state.objects.get_mut(&surface_id)
                    else {
                        bail!("missing surface with id {surface_id}");
                    };
                    if message.header.opcode == 1 {
                        *acquire_point = Some(point);
                    } else {
                        *release_point = Some(point);
                    }
                }
                (Some(Object::Surface { .. }), 1) => {
                    // attach
                    let buf_id = parse_u32(&mut data)?;
                    state.objects.entry(buf_id).or_insert(Object::Buffer);
                    info!("Buffer {} attach", buf_id);
                }
                (
                    Some(Object::Surface {
                        acquire_point,
                        release_point,
                    }),
                    6,
                ) => {
                    // commit
                    info!("Buffer commit");
                    *acquire_point = None;
                    *release_point = None;
                }
                (Some(Object::Buffer), 0) => {
                    // destroy
                    info!("Buffer {} destroyed", message.header.object_id);
                }
                _ => {}
            }
        }
        if !remaining_fds.is_empty() {
            warn!("Not all file descriptors accounted for");
        }
        socket::send_message(&mut parent_conn, &message_buf, &fds)?;
    }
}

fn handle_parent_to_child(
    state: Arc<Mutex<ConnectionState>>,
    mut child_conn: UnixStream,
    mut parent_conn: UnixStream,
) -> Result<()> {
    let mut message_buf = Vec::new();
    loop {
        let fds = socket::receive_message(&mut parent_conn, &mut message_buf)?;
        if message_buf.is_empty() {
            return Ok(());
        }
        let mut state = state.lock();
        let mut remaining_messages = message_buf.as_slice();
        while !remaining_messages.is_empty() {
            let message = WaylandMessage::try_from(remaining_messages)?;
            remaining_messages = &remaining_messages[message.header.message_length.into()..];
            debug!(
                "Event object {} opcode {}",
                message.header.object_id, message.header.opcode,
            );
            let obj = state.objects.get_mut(&message.header.object_id);
            let mut data = message.arguments;
            match (obj, message.header.opcode) {
                (Some(Object::Display), 1) => {
                    // delete_id
                    let id = parse_u32(&mut data)?;
                    state.objects.remove(&id);
                }
                (Some(Object::Buffer), 0) => {
                    // release
                    info!("Buffer {} released", message.header.object_id);
                }
                _ => {}
            }
        }
        socket::send_message(&mut child_conn, &message_buf, &fds)?;
    }
}

fn handle_client(child_conn: UnixStream, parent_conn: UnixStream) {
    let state = Arc::new(Mutex::new(ConnectionState::default()));
    let state2 = state.clone();
    let child_conn2 = child_conn.try_clone().unwrap();
    let parent_conn2 = parent_conn.try_clone().unwrap();
    std::thread::spawn(move || {
        let child_conn2 = child_conn.try_clone().unwrap();
        let parent_conn2 = parent_conn.try_clone().unwrap();
        if let Err(err) = handle_child_to_parent(state, child_conn, parent_conn) {
            let io_err = err.downcast_ref::<std::io::Error>();
            if io_err
                .map(|e| {
                    e.kind() != std::io::ErrorKind::UnexpectedEof
                        && e.kind() != std::io::ErrorKind::ConnectionReset
                })
                .unwrap_or(true)
            {
                warn!("Failed to forward Wayland requests: {err}");
            }
            let _ = child_conn2.shutdown(std::net::Shutdown::Both);
            let _ = parent_conn2.shutdown(std::net::Shutdown::Both);
        }
    });
    std::thread::spawn(move || {
        let child_conn = child_conn2.try_clone().unwrap();
        let parent_conn = parent_conn2.try_clone().unwrap();
        if let Err(err) = handle_parent_to_child(state2, child_conn, parent_conn) {
            let io_err = err.downcast_ref::<std::io::Error>();
            if io_err
                .map(|e| {
                    e.kind() != std::io::ErrorKind::UnexpectedEof
                        && e.kind() != std::io::ErrorKind::ConnectionReset
                })
                .unwrap_or(true)
            {
                warn!("Failed to forward Wayland events: {err}");
            }
            let _ = child_conn2.shutdown(std::net::Shutdown::Both);
            let _ = parent_conn2.shutdown(std::net::Shutdown::Both);
        }
    });
}

fn main() -> Result<()> {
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
    UnixStream::connect(&parent_display).expect("failed to connect to Wayland display");

    let child_display = tempfile::Builder::new()
        .prefix("wayland-logger")
        .make(|path| UnixListener::bind(path))
        .wrap_err("failed to create new unix socket")?;

    let child_display_path = child_display.path().to_path_buf();

    std::thread::spawn(move || {
        for child_conn in child_display.as_file().incoming() {
            let child_conn = child_conn.expect("failed to accept incoming Wayland connection");
            let parent_conn =
                UnixStream::connect(&parent_display).expect("failed to connect to Wayland display");
            handle_client(child_conn, parent_conn);
        }
    });

    let mut args = std::env::args();
    args.next();

    let Some(command) = args.next() else {
        bail!("a command to run must be specified as an argument")
    };

    let status = std::process::Command::new(command)
        .args(args)
        .env("WAYLAND_DISPLAY", child_display_path)
        .env_remove("DISPLAY")
        .env_remove("WAYLAND_SOCKET")
        .status()?;
    if !status.success() {
        bail!("child process didn't exit successfully: {status}");
    }

    Ok(())
}
