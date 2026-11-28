//! A TCP listener on a thread of its own.

use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};

/// Accepts connections on a thread, and gives each one to a handler on a thread of its own, so
/// a slow handshake does not hold back the others. A drop stops the listener.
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
                    let Ok(stream) = stream else { continue };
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
        // A connection wakes the thread, so that it sees the flag.
        let _ = TcpStream::connect(self.address);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
