use eyre::Result;
use nix::sys::epoll::*;
use nix::sys::eventfd::{EfdFlags, EventFd};
use nix::unistd::write;
use parking_lot::Mutex;
use std::os::fd::AsFd;
use std::sync::mpsc::{RecvError, TryRecvError};
use std::{collections::HashMap, sync::mpsc};

pub fn epoll_listener<FD: AsFd + Send + Sync, T: Send + Sync>(
    eventfd_receiver: mpsc::Receiver<(FD, T)>,
    output_sender: mpsc::Sender<(FD, T)>,
) {
    let wakeup_fd =
        EventFd::from_flags(EfdFlags::EFD_NONBLOCK).expect("Failed to create wakeup EventFd");
    let pending_eventfds: Mutex<Vec<Result<(FD, T), RecvError>>> = Default::default();
    std::thread::scope(|scope| -> Result<()> {
        let epoll_fd = Epoll::new(EpollCreateFlags::empty())?;

        // Register the wakeup eventfd with epoll
        let wakeup_event = EpollEvent::new(EpollFlags::EPOLLIN, 0);
        epoll_fd.add(&wakeup_fd, wakeup_event)?;

        let wakeup_fd2 = &wakeup_fd;
        let pending_eventfds2 = &pending_eventfds;
        scope.spawn(move || {
            // Check for new eventfds
            let mut done = false;
            while !done {
                let mut received = eventfd_receiver
                    .recv()
                    .map_err(|_| TryRecvError::Disconnected);
                let mut pending_eventfds = pending_eventfds2.lock();
                while let Ok(success) = received {
                    pending_eventfds.push(Ok(success));
                    received = eventfd_receiver.try_recv();
                }
                match received {
                    Ok(success) => pending_eventfds.push(Ok(success)),
                    Err(TryRecvError::Disconnected) => {
                        done = true;
                        pending_eventfds.push(Err(RecvError))
                    }
                    Err(TryRecvError::Empty) => {}
                }
                // Write to the wakeup_fd to force epoll to return immediately
                let _ = write(wakeup_fd2, &1u64.to_ne_bytes());
            }
        });

        let mut last_epoll_id = 0;
        let mut epoll_id_map = HashMap::new();
        let mut events = vec![EpollEvent::empty(); 10];
        loop {
            // Check for new eventfds
            {
                let mut pending_eventfds = pending_eventfds.lock();
                for received in pending_eventfds.drain(..) {
                    let Ok((efd, data)) = received else {
                        return Ok(());
                    };
                    last_epoll_id += 1;
                    let event = EpollEvent::new(EpollFlags::EPOLLIN, last_epoll_id);
                    epoll_fd
                        .add(&efd, event)
                        .expect("Failed to register eventfd");

                    epoll_id_map.insert(last_epoll_id, (efd, data));
                }
                wakeup_fd.defuse()?;
            }

            // Wait for events
            let nfds = epoll_fd.wait(&mut events, EpollTimeout::NONE)?;

            for i in 0..nfds {
                let triggered_id = events[i].data();

                if triggered_id == 0 {
                    // Consume the wakeup eventfd value to reset it
                    continue;
                }

                if let Some((efd, data)) = epoll_id_map.remove(&triggered_id) {
                    epoll_fd.delete(&efd)?;
                    output_sender.send((efd, data)).unwrap();
                }
            }
        }
    })
    .expect("Failed to listen for eventfds with epoll");
}
