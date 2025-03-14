use eyre::Result;
use log::warn;
use nix::{
    cmsg_space,
    sys::socket::{self, ControlMessage, ControlMessageOwned, MsgFlags},
    unistd::close,
};
use std::{
    io::{IoSlice, IoSliceMut},
    os::{
        fd::{AsRawFd, RawFd},
        unix::net::UnixStream,
    },
    sync::Arc,
};

#[derive(Debug, PartialEq, Eq)]
pub struct FdCloseOnDrop(pub RawFd);

impl Drop for FdCloseOnDrop {
    fn drop(&mut self) {
        if let Err(err) = close(self.0) {
            warn!("Failed to close file descriptor on drop: {err}");
        }
    }
}

pub fn send_message(
    sock: &mut UnixStream,
    message: &[u8],
    fds: &[Arc<FdCloseOnDrop>],
) -> Result<()> {
    let iov = &[IoSlice::new(message)];

    let raw_fds: Vec<_> = fds.iter().map(|f| f.0).collect();
    socket::sendmsg::<()>(
        sock.as_raw_fd(),
        iov,
        &[ControlMessage::ScmRights(&raw_fds)],
        MsgFlags::empty(),
        None,
    )?;

    Ok(())
}

const MAX_FDS: usize = 28;
const MAX_MSG_LEN: usize = 4096;

pub fn receive_message(
    sock: &mut UnixStream,
    mut message_out: &mut Vec<u8>,
) -> Result<Vec<Arc<FdCloseOnDrop>>> {
    message_out.resize(MAX_MSG_LEN, 0);
    let iov = &mut [IoSliceMut::new(&mut message_out)];
    let mut cmsg_buffer = cmsg_space!([RawFd; MAX_FDS]);
    let msg = socket::recvmsg::<()>(
        sock.as_raw_fd(),
        iov,
        Some(&mut cmsg_buffer),
        MsgFlags::MSG_CMSG_CLOEXEC,
    )?;
    let mut fds_out = Vec::new();
    for cmsg in msg.cmsgs()? {
        if let ControlMessageOwned::ScmRights(fds) = cmsg {
            for fd in fds {
                fds_out.push(Arc::new(FdCloseOnDrop(fd)));
            }
        }
    }
    let msg_len = msg.bytes;
    message_out.truncate(msg_len);

    Ok(fds_out)
}
