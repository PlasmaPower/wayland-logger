mod message;
mod socket;

use crate::message::WaylandMessage;
use eyre::{bail, ensure, Context, Result};
use fnv::FnvHashMap;
use log::warn;
use parking_lot::Mutex;
use std::{
    os::unix::net::{UnixListener, UnixStream},
    path::PathBuf,
    sync::Arc,
};

#[derive(Debug, PartialEq, Eq, Clone)]
enum Object {
    Display,
    Registry,
    LinuxDmabuf,
    LinuxDmabufParams,
    Buffer,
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
    Ok(u32::from_ne_bytes(data[..4].try_into().unwrap()))
}

fn parse_string(data: &mut &[u8]) -> Result<String> {
    let len = parse_u32(data).wrap_err("error parsing string length")? as usize;
    ensure!(data.len() >= len, "data is too small for string data");
    let mut s = String::from_utf8(data[..len].to_vec()).wrap_err("string is not valid UTF-8")?;
    if s.ends_with('\0') {
        s.pop();
    } else {
        warn!("string is not null terminated");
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
        let message = WaylandMessage::try_from(message_buf.as_slice())?;
        println!(
            "request object {} opcode {}",
            message.header.object_id, message.header.opcode,
        );
        let mut state = state.lock();
        let obj = state.objects.get_mut(&message.header.object_id);
        let mut data = message.arguments.as_slice();
        match (obj, message.header.opcode) {
            (Some(Object::Display), 1) => {
                // get_registry
                let registry_id = parse_u32(&mut data)?;
                state.objects.insert(registry_id, Object::Registry);
            }
            (Some(Object::Registry), 0) => {
                let _name = parse_u32(&mut data)?;
                let iface_str = parse_string(&mut data)?;
                let _iface_version = parse_u32(&mut data)?;
                let new_id = parse_u32(&mut data)?;
                let known_iface = match iface_str.as_str() {
                    "zwp_linux_dmabuf_v1" => Some(Object::LinuxDmabuf),
                    "wl_drm" => {
                        warn!("client is using unimplemented wl_drm Mesa DRM protocol");
                        None
                    }
                    "wl_shm_pool" => {
                        warn!("client is using unimplemented wl_shm_pool Mesa DRM protocol");
                        None
                    }
                    _ => None,
                };
                if let Some(known_iface) = known_iface {
                    state.objects.insert(new_id, known_iface);
                }
            }
            (Some(Object::LinuxDmabuf), 1) => {
                let new_id = parse_u32(&mut data)?;
                state.objects.insert(new_id, Object::LinuxDmabufParams);
            }
            (Some(Object::LinuxDmabufParams), 1) => {}
            _ => {}
        }
        socket::send_message(&mut parent_conn, &message_buf, fds)?;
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
        let message = WaylandMessage::try_from(message_buf.as_slice())?;
        println!(
            "event object {} opcode {}",
            message.header.object_id, message.header.opcode,
        );
        let mut state = state.lock();
        let obj = state.objects.get_mut(&message.header.object_id);
        let mut data = message.arguments.as_slice();
        match (obj, message.header.opcode) {
            (Some(Object::Display), 1) => {
                // delete_id
                let id = parse_u32(&mut data)?;
                state.objects.remove(&id);
            }
            _ => {}
        }
        socket::send_message(&mut child_conn, &message_buf, fds)?;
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
                .map(|e| e.kind() != std::io::ErrorKind::UnexpectedEof)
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
                .map(|e| e.kind() != std::io::ErrorKind::UnexpectedEof)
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
            let mut child_conn = child_conn.unwrap();
            let mut parent_conn =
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
