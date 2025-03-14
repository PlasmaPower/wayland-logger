use eyre::Result;
use nix::{
    cmsg_space,
    sys::socket::{self, ControlMessage, ControlMessageOwned, MsgFlags},
};
use std::{
    io::{IoSlice, IoSliceMut},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
        unix::net::UnixStream,
    },
    sync::Arc,
};

pub fn send_message(sock: &mut UnixStream, message: &[u8], fds: &[Arc<OwnedFd>]) -> Result<()> {
    let iov = &[IoSlice::new(message)];

    let raw_fds: Vec<_> = fds.iter().map(|f| f.as_raw_fd()).collect();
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
) -> Result<Vec<Arc<OwnedFd>>> {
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
                let owned_fd = unsafe { OwnedFd::from_raw_fd(fd) };
                fds_out.push(Arc::new(owned_fd));
            }
        }
    }
    let msg_len = msg.bytes;
    message_out.truncate(msg_len);

    Ok(fds_out)
}
