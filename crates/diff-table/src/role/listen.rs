//! A TCP listener on a thread of its own.

use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// The pause after an accept fails. An error such as "too many open files" comes back at once
/// on each try, so without a pause the thread would spin.
const ACCEPT_PAUSE: Duration = Duration::from_millis(100);

/// Accepts connections on a thread, and gives each one to a handler on a thread of its own, so
/// a slow handshake does not delay the others. A drop stops the listener.
#[derive(Debug)]
pub(crate) struct Listener {
    address: SocketAddr,
    closed: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Listener {
    /// Starts to accept on `listener`. The threads have the name `name`.
    pub(crate) fn spawn<F>(name: &str, listener: TcpListener, handler: F) -> io::Result<Self>
    where
        F: Fn(TcpStream) + Send + Sync + 'static,
    {
        let address = listener.local_addr()?;
        let closed = Arc::new(AtomicBool::new(false));
        let handler = Arc::new(handler);
        let flag = Arc::clone(&closed);
        let connection = format!("{name}-connection");
        let thread = thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                for stream in listener.incoming() {
                    if flag.load(Ordering::SeqCst) {
                        return;
                    }
                    let stream = match stream {
                        Ok(stream) => stream,
                        Err(e) => {
                            tracing::warn!(error = %e, "an accept failed");
                            thread::sleep(ACCEPT_PAUSE);
                            continue;
                        }
                    };
                    let handler = Arc::clone(&handler);
                    let spawned = thread::Builder::new()
                        .name(connection.clone())
                        .spawn(move || handler(stream));
                    if let Err(e) = spawned {
                        tracing::warn!(error = %e, "a connection closes, because its thread did not start");
                    }
                }
            })?;
        Ok(Self {
            address,
            closed,
            thread: Some(thread),
        })
    }

    /// Returns the address of the listener.
    pub(crate) fn local_addr(&self) -> SocketAddr {
        self.address
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
        // A connection wakes the thread, so that it sees the flag. A listener on all the
        // interfaces gets the connection on the loopback interface.
        let mut wake = self.address;
        if wake.ip().is_unspecified() {
            wake.set_ip(match wake {
                SocketAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
                SocketAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
            });
        }
        match TcpStream::connect(wake) {
            Ok(_) => {
                if let Some(thread) = self.thread.take() {
                    let _ = thread.join();
                }
            }
            // The thread cannot wake, so it stays until the process ends. It accepts no more
            // work, because it checks the flag first.
            Err(e) => tracing::warn!(error = %e, address = %wake, "a listener thread did not wake"),
        }
    }
}
