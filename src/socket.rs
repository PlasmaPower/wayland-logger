use eyre::Result;
use libc::{
    c_void, cmsghdr, iovec, msghdr, recvmsg, sendmsg, CMSG_DATA, CMSG_FIRSTHDR, CMSG_LEN,
    CMSG_NXTHDR, CMSG_SPACE, MSG_CMSG_CLOEXEC, SCM_RIGHTS, SOL_SOCKET,
};
use std::{
    io,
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
        unsafe {
            libc::close(self.0);
        }
    }
}

pub fn send_message(
    sock: &mut UnixStream,
    message: &[u8],
    fds: &[Arc<FdCloseOnDrop>],
) -> Result<()> {
    // Prepare the main message header
    let mut iov = iovec {
        iov_base: message.as_ptr() as *mut c_void,
        iov_len: message.len(),
    };

    // Control message buffer (for the FDs)
    let msg_len = (fds.len() * std::mem::size_of::<RawFd>()) as _;
    let control_space = unsafe { CMSG_SPACE(msg_len) as usize };
    // TODO: does this need to be aligned?
    let mut control_buffer = vec![0u8; control_space];

    unsafe {
        let cmsg = control_buffer.as_mut_ptr() as *mut cmsghdr;
        (*cmsg).cmsg_len = CMSG_LEN(msg_len) as usize;
        (*cmsg).cmsg_level = SOL_SOCKET;
        (*cmsg).cmsg_type = SCM_RIGHTS;

        // Store the file descriptor inside the ancillary data
        let data_ptr = CMSG_DATA(cmsg) as *mut RawFd;
        for (i, fd) in fds.iter().enumerate() {
            *data_ptr.offset(i as isize) = fd.0;
        }
    }

    // Build the msghdr structure
    let msg = msghdr {
        msg_name: std::ptr::null_mut(),
        msg_namelen: 0,
        msg_iov: &mut iov,
        msg_iovlen: 1,
        msg_control: control_buffer.as_mut_ptr() as *mut c_void,
        msg_controllen: control_buffer.len(),
        msg_flags: 0,
    };

    // Send message with file descriptor
    let ret = unsafe { sendmsg(sock.as_raw_fd(), &msg, 0) };
    if ret == -1 {
        return Err(io::Error::last_os_error().into());
    }

    Ok(())
}

const MAX_FDS: usize = 28;
const MAX_MSG_LEN: usize = 4096;

pub fn receive_message(
    sock: &mut UnixStream,
    message_out: &mut Vec<u8>,
) -> Result<Vec<Arc<FdCloseOnDrop>>> {
    // Allocate buffer for message data
    message_out.clear();
    message_out.reserve(MAX_MSG_LEN);
    let mut iov = iovec {
        iov_base: message_out.as_mut_ptr() as *mut c_void,
        iov_len: MAX_MSG_LEN,
    };

    // Allocate control message buffer for receiving file descriptors
    let control_len =
        unsafe { libc::CMSG_SPACE((MAX_FDS * std::mem::size_of::<RawFd>()) as u32) as usize };
    let mut control_buffer = vec![0u8; control_len];

    // Prepare the msghdr structure
    let mut msg = msghdr {
        msg_name: std::ptr::null_mut(),
        msg_namelen: 0,
        msg_iov: &mut iov,
        msg_iovlen: 1,
        msg_control: control_buffer.as_mut_ptr() as *mut c_void,
        msg_controllen: control_buffer.len(),
        msg_flags: 0,
    };

    // Receive message and ancillary data
    let ret = unsafe { recvmsg(sock.as_raw_fd(), &mut msg, MSG_CMSG_CLOEXEC) };
    if ret == -1 {
        return Err(io::Error::last_os_error().into());
    }

    // Resize buffer to actual received size
    unsafe {
        message_out.set_len(ret as usize);
    }

    // Extract file descriptors
    let mut fds = Vec::new();
    unsafe {
        let mut cmsg = CMSG_FIRSTHDR(&msg);
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == SOL_SOCKET && (*cmsg).cmsg_type == SCM_RIGHTS {
                let data_ptr = CMSG_DATA(cmsg) as *const RawFd;
                let data_len = ((*cmsg).cmsg_len as usize) - CMSG_LEN(0) as usize;
                let num_fds = data_len / std::mem::size_of::<RawFd>();

                for i in 0..num_fds {
                    fds.push(Arc::new(FdCloseOnDrop(*data_ptr.add(i))));
                }
            }
            cmsg = CMSG_NXTHDR(&msg, cmsg);
        }
    }

    Ok(fds)
}
