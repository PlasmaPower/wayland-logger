use eyre::Result;
use nix::{
    cmsg_space,
    sys::socket::{self, ControlMessage, ControlMessageOwned, MsgFlags},
};
use std::{
    io::{IoSlice, IoSliceMut},
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    sync::Arc,
};
use tokio::{io::Interest, net::UnixStream};

pub struct UnixStreamPlus(UnixStream);

impl UnixStreamPlus {
    pub fn new(stream: UnixStream) -> UnixStreamPlus {
        UnixStreamPlus(stream)
    }

    pub async fn send(&mut self, message: &[u8], fds: &[Arc<OwnedFd>]) -> Result<()> {
        let iov = &[IoSlice::new(message)];
        let raw_fds: Vec<_> = fds.iter().map(|f| f.as_raw_fd()).collect();
        self.0
            .async_io(Interest::WRITABLE, || {
                socket::sendmsg::<()>(
                    self.0.as_raw_fd(),
                    iov,
                    &[ControlMessage::ScmRights(&raw_fds)],
                    MsgFlags::empty(),
                    None,
                )
                .map_err(std::io::Error::from)
            })
            .await?;
        Ok(())
    }

    const MAX_FDS: usize = 28;
    const MAX_MSG_LEN: usize = 1024 * 1024;

    pub async fn receive_message(
        &mut self,
        mut message_out: &mut Vec<u8>,
    ) -> Result<Vec<Arc<OwnedFd>>> {
        // Use uninitialized memory for message_out (technically unsound)
        if message_out.len() < Self::MAX_MSG_LEN {
            message_out.reserve(Self::MAX_MSG_LEN - message_out.len());
            unsafe {
                message_out.set_len(Self::MAX_MSG_LEN);
            }
        }
        let iov = &mut [IoSliceMut::new(&mut message_out)];
        let mut cmsg_buffer = cmsg_space!([RawFd; Self::MAX_FDS]);
        let (msg_len, fds_out) = self
            .0
            .async_io(Interest::READABLE, || {
                let msg = socket::recvmsg::<()>(
                    self.0.as_raw_fd(),
                    iov,
                    Some(&mut cmsg_buffer),
                    MsgFlags::MSG_CMSG_CLOEXEC,
                )
                .map_err(std::io::Error::from)?;

                let mut fds_out = Vec::new();
                for cmsg in msg.cmsgs()? {
                    if let ControlMessageOwned::ScmRights(fds) = cmsg {
                        for fd in fds {
                            let owned_fd = unsafe { OwnedFd::from_raw_fd(fd) };
                            fds_out.push(Arc::new(owned_fd));
                        }
                    }
                }
                Ok((msg.bytes, fds_out))
            })
            .await?;
        message_out.truncate(msg_len);

        Ok(fds_out)
    }
}
