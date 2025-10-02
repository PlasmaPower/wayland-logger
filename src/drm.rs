use drm::{control::Device as ControlDevice, Device};
use eyre::Result;
use nix::sys::eventfd::{EfdFlags, EventFd};
use std::{
    fs::{File, OpenOptions},
    os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd},
    path::Path,
    sync::Arc,
};
use tokio::io::{unix::AsyncFd, Interest};

#[derive(Debug, Clone)]
pub struct TimelineAndPoint {
    pub timeline_fd: Arc<OwnedFd>,
    pub point: u64,
}

pub struct DrmHandle(File);

impl DrmHandle {
    pub fn new(path: impl AsRef<Path>) -> Result<DrmHandle> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        Ok(DrmHandle(file))
    }

    pub async fn wait_on_point(&self, point: TimelineAndPoint) -> Result<()> {
        let syncobj = self.fd_to_syncobj(point.timeline_fd.as_fd(), false)?;
        let eventfd = EventFd::from_flags(EfdFlags::EFD_CLOEXEC | EfdFlags::EFD_NONBLOCK)?;
        self.syncobj_eventfd(syncobj, point.point, eventfd.as_fd(), false)?;
        let async_fd = AsyncFd::with_interest(eventfd, Interest::READABLE)?;
        // no need to use this guard as we're dropping everything after it gets signaled
        let _ = async_fd.readable().await?;
        Ok(())
    }
}

impl AsFd for DrmHandle {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }
}

impl Device for DrmHandle {}

impl ControlDevice for DrmHandle {}

#[repr(C)]
struct DmaBufExportSyncFile {
    flags: u32,
    fd: i32,
}

const DMA_BUF_SYNC_READ: u32 = 1 << 0;

nix::ioctl_readwrite!(export_sync_file_ioctl, b'b', 2, DmaBufExportSyncFile);

pub fn dma_buf_export_wait_sync_file(dma_buf: &impl AsRawFd) -> Result<Option<Arc<OwnedFd>>> {
    unsafe {
        let mut params = DmaBufExportSyncFile {
            flags: DMA_BUF_SYNC_READ,
            fd: -1,
        };
        export_sync_file_ioctl(dma_buf.as_raw_fd(), &mut params)?;
        if params.fd >= 0 {
            Ok(Some(Arc::new(OwnedFd::from_raw_fd(params.fd))))
        } else {
            Ok(None)
        }
    }
}
