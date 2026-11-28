//! The TCP transport: links between processes.
//!
//! A transport connects a link end to a TCP connection. After the handshake, two threads move
//! the messages. A reader thread decodes each frame and sends its message on a channel. A
//! writer thread encodes the messages of a channel into frames. The role gets a [`LinkEnd`],
//! so its code is the same as for a link in one process.
//!
//! The end that connects calls [`connect`]. The end that listens gives each accepted
//! connection to [`accept`], which reads the kind of link from the hello. Then the listening
//! end calls [`Accepted::into_link`].
//!
//! When either end closes, the transport closes the connection. Then the other end's receiver
//! closes, as it does for a channel whose sender is gone.
//!
//! A process can also stop with no close, for example when its machine loses power. So each
//! connection uses TCP keepalive. On Linux and macOS, an end finds a lost peer in about 25
//! seconds. Other systems use their own keepalive interval, which can be longer.
//!
//! # Examples
//!
//! ```
//! use std::net::TcpListener;
//! use std::thread;
//!
//! use diff_table::link::frame::LinkKind;
//! use diff_table::link::{ControlEvent, ControlRequest, tcp};
//!
//! let listener = TcpListener::bind("127.0.0.1:0")?;
//! let address = listener.local_addr()?.to_string();
//! let server = thread::spawn(move || {
//!     let (stream, _) = listener.accept().expect("a connection");
//!     let accepted = tcp::accept(stream, "build-1").expect("a handshake");
//!     assert_eq!(accepted.link(), LinkKind::Control);
//!     let end = accepted.into_link::<ControlEvent, ControlRequest>(None).expect("threads");
//!     end.recv().expect("a request")
//! });
//! let client = tcp::connect::<ControlRequest, ControlEvent>(
//!     &address,
//!     LinkKind::Control,
//!     "build-1",
//!     None,
//! )?;
//! client.send(ControlRequest::Open { view_server: "vs-1".into() })?;
//! assert!(matches!(server.join().expect("no panic"), ControlRequest::Open { .. }));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use flume::{Receiver, Sender};
use socket2::{SockRef, TcpKeepalive};

use crate::link::channel::{self, LinkEnd};
use crate::link::frame::{
    FrameError, FrameReader, HandshakeError, Hello, LinkKind, Message, write_frame,
};

/// The largest frame that a transport sends or accepts. Row batches are about 1 MiB, so the
/// limit only stops a length that is not real.
pub const MAX_FRAME: usize = 256 << 20;

/// The largest hello frame. The hello is small, and its limit stops a stranger from making a
/// reader keep a large buffer before the handshake checks the build.
const MAX_HELLO: usize = 64 << 10;

/// The time that a handshake can take before the connection closes.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The time that a connect can take before it fails.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The idle time before the first keepalive probe, the time between probes, and the number of
/// probes with no answer before the connection fails. Together they find a lost peer in about
/// 25 seconds. Only Linux and macOS take the interval and the number of probes here.
const KEEPALIVE_IDLE: Duration = Duration::from_secs(10);
#[cfg(any(target_os = "linux", target_os = "macos"))]
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);
#[cfg(any(target_os = "linux", target_os = "macos"))]
const KEEPALIVE_RETRIES: u32 = 3;

/// The number of bytes that a reader asks the socket for in each read.
const READ_CHUNK: usize = 64 << 10;

/// The writer puts the messages that wait into one write until it has this many bytes.
const WRITE_BYTES: usize = 1 << 20;

/// Why a connection did not become a link.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TcpError {
    /// The connection failed.
    #[error("the connection failed")]
    Io(#[from] io::Error),
    /// The other end has another protocol, version, or build.
    #[error("the handshake failed")]
    Handshake(#[from] HandshakeError),
    /// The other end sent a frame that is not valid.
    #[error("the other end sent a frame that is not valid")]
    Frame(#[from] FrameError),
}

/// Connects to the process at `address`, and prepares the connection with [`prepare`]. It
/// tries each address that `address` resolves to, and each try fails after 10 seconds with no
/// answer.
///
/// # Errors
///
/// Returns an error if the address does not resolve, or if no address of it connects.
pub fn dial(address: &str) -> io::Result<TcpStream> {
    let mut last = None;
    for addr in address.to_socket_addrs()? {
        match TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT) {
            Ok(stream) => {
                prepare(&stream)?;
                return Ok(stream);
            }
            Err(e) => last = Some(e),
        }
    }
    Err(last.unwrap_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "the address resolves to nothing",
        )
    }))
}

/// Prepares a connection between two processes of a cluster. It sends small messages at
/// once, with no delay, and it turns on TCP keepalive, so that it finds a lost peer.
///
/// # Errors
///
/// Returns an error if the system refuses an option.
pub fn prepare(stream: &TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let keepalive = TcpKeepalive::new().with_time(KEEPALIVE_IDLE);
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let keepalive = keepalive
        .with_interval(KEEPALIVE_INTERVAL)
        .with_retries(KEEPALIVE_RETRIES);
    SockRef::from(stream).set_tcp_keepalive(&keepalive)
}

/// Opens a link of the kind `link` to the process at `address`. `build` must be equal to the
/// build of the other process.
///
/// With a `capacity`, at most that many messages wait in each direction, and a send to a full
/// link waits. Without one, the link has no limit.
///
/// # Errors
///
/// Returns an error if the connection fails, or if the handshake fails.
pub fn connect<S, R>(
    address: &str,
    link: LinkKind,
    build: &str,
    capacity: Option<usize>,
) -> Result<LinkEnd<S, R>, TcpError>
where
    S: Message + Send + 'static,
    R: Message + Send + 'static,
{
    let mut stream = dial(address)?;
    stream.set_read_timeout(Some(HANDSHAKE_TIMEOUT))?;
    let ours = Hello::new(link, build);
    send_hello(&mut stream, &ours)?;
    let mut reader = FrameReader::new(MAX_HELLO);
    let theirs = read_hello(&mut stream, &mut reader)?;
    ours.check(&theirs)?;
    reader.set_max(MAX_FRAME);
    stream.set_read_timeout(None)?;
    Ok(bridge(stream, reader, capacity)?)
}

/// A connection that a listener accepted, after a good handshake.
#[derive(Debug)]
pub struct Accepted {
    stream: TcpStream,
    reader: FrameReader,
    link: LinkKind,
}

/// Does the handshake of a connection that a listener accepted. The other end must have the
/// build `build`.
///
/// The handshake waits for the hello of the other end, so call it on a thread of its own, not
/// on the thread that accepts.
///
/// # Errors
///
/// Returns an error if the connection fails, or if the handshake fails. If the hellos do not
/// match, this end sends its hello first, so the other end can report the mismatch too.
pub fn accept(mut stream: TcpStream, build: &str) -> Result<Accepted, TcpError> {
    prepare(&stream)?;
    stream.set_read_timeout(Some(HANDSHAKE_TIMEOUT))?;
    let mut reader = FrameReader::new(MAX_HELLO);
    let theirs = read_hello(&mut stream, &mut reader)?;
    let ours = Hello::new(theirs.link(), build);
    send_hello(&mut stream, &ours)?;
    ours.check(&theirs)?;
    reader.set_max(MAX_FRAME);
    stream.set_read_timeout(None)?;
    Ok(Accepted {
        stream,
        reader,
        link: theirs.link(),
    })
}

impl Accepted {
    /// Returns the kind of link that the other end opened.
    #[must_use]
    pub fn link(&self) -> LinkKind {
        self.link
    }

    /// Turns the connection into a link end. `capacity` is as in [`connect`].
    ///
    /// # Errors
    ///
    /// Returns an error if the threads of the transport do not start.
    pub fn into_link<S, R>(self, capacity: Option<usize>) -> io::Result<LinkEnd<S, R>>
    where
        S: Message + Send + 'static,
        R: Message + Send + 'static,
    {
        bridge(self.stream, self.reader, capacity)
    }
}

fn send_hello(stream: &mut TcpStream, hello: &Hello) -> Result<(), TcpError> {
    let mut out = Vec::new();
    write_frame(&mut out, hello, MAX_FRAME)?;
    stream.write_all(&out)?;
    Ok(())
}

fn read_hello(stream: &mut TcpStream, reader: &mut FrameReader) -> Result<Hello, TcpError> {
    let frame = read_frame(stream, reader)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "the connection closed before the handshake",
        )
    })?;
    Ok(Hello::decode(frame)?)
}

/// Reads until the next whole frame. Returns `None` if the connection closes.
fn read_frame(stream: &mut TcpStream, reader: &mut FrameReader) -> Result<Option<Bytes>, TcpError> {
    loop {
        if let Some(frame) = reader.next_frame()? {
            return Ok(Some(frame));
        }
        let buffer = reader.buffer();
        let len = buffer.len();
        buffer.resize(len + READ_CHUNK, 0);
        let read = stream.read(&mut buffer[len..]);
        buffer.truncate(len + *read.as_ref().unwrap_or(&0));
        match read {
            Ok(0) => return Ok(None),
            Ok(_) => {}
            // A signal stopped the read before any byte came, so read again.
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e.into()),
        }
    }
}

/// Starts the threads that move the messages of `stream`, and returns the end of the role.
fn bridge<S, R>(
    stream: TcpStream,
    reader: FrameReader,
    capacity: Option<usize>,
) -> io::Result<LinkEnd<S, R>>
where
    S: Message + Send + 'static,
    R: Message + Send + 'static,
{
    let (role, transport) = match capacity {
        Some(capacity) => channel::bounded::<S, R>(capacity),
        None => channel::unbounded(),
    };
    let (received, to_send) = transport.into_parts();
    let writer = stream.try_clone()?;
    thread::Builder::new()
        .name("link-writer".into())
        .spawn(move || write_loop(writer, &to_send))?;
    thread::Builder::new()
        .name("link-reader".into())
        .spawn(move || read_loop(stream, reader, &received))?;
    Ok(role)
}

/// Sends the messages of `messages` until the role drops its end or the connection fails.
fn write_loop<S: Message>(mut stream: TcpStream, messages: &Receiver<S>) {
    let mut out = Vec::new();
    'messages: while let Ok(message) = messages.recv() {
        out.clear();
        let mut next = Some(message);
        while let Some(message) = next.take() {
            if let Err(e) = write_frame(&mut out, &message, MAX_FRAME) {
                tracing::warn!(error = %e, "a link closes, because a message does not fit in a frame");
                break 'messages;
            }
            if out.len() < WRITE_BYTES {
                next = messages.try_recv().ok();
            }
        }
        if stream.write_all(&out).is_err() {
            break;
        }
    }
    let _ = stream.shutdown(Shutdown::Both);
}

/// Receives the messages of the connection until it closes or the role drops its end.
fn read_loop<R: Message>(mut stream: TcpStream, mut reader: FrameReader, messages: &Sender<R>) {
    loop {
        let frame = match read_frame(&mut stream, &mut reader) {
            Ok(Some(frame)) => frame,
            Ok(None) => break,
            Err(e) => {
                tracing::debug!(error = %e, "a link closes");
                break;
            }
        };
        match R::decode(frame) {
            Ok(message) => {
                if messages.send(message).is_err() {
                    break;
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "a link closes, because a frame does not decode");
                break;
            }
        }
    }
    let _ = stream.shutdown(Shutdown::Both);
}

#[cfg(test)]
mod tests;
