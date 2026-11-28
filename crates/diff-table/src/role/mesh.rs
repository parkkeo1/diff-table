//! The connections between the timely workers of the worker groups in a generation.
//!
//! Timely can connect its processes itself, but it binds a new listener for each computation,
//! it waits for a missing process forever, and it cannot tell one computation from the next.
//! So the worker groups connect themselves, and they give timely the sockets.
//!
//! Each worker group listens on its timely address for its whole life. For a generation, group
//! *i* connects to each group before it in the member list, and accepts a connection from each
//! group after it. Each connection starts with a header that names the generation and the
//! group's place in the list. A connection for a later generation waits until this group
//! starts that generation, and a connection for an earlier generation closes.

use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

use diff_table_compute::StopSignal;
use diff_table_link::Generation;
use flume::Receiver;

use super::listen::Listener;

/// The first bytes of each header.
const MAGIC: [u8; 4] = *b"DTMS";

/// The time between two tries to connect to a group that does not listen yet, and between two
/// checks of the stop signal.
const RETRY: Duration = Duration::from_millis(50);

/// The time that a header can take to arrive.
const HEADER_TIMEOUT: Duration = Duration::from_secs(10);

/// The sockets to the other groups of a generation, in the order of the members. The place of
/// this group is `None`.
pub(crate) type Sockets = Vec<Option<TcpStream>>;

/// The connections that arrived, by generation and by place.
type Arrived = BTreeMap<Generation, BTreeMap<usize, TcpStream>>;

/// The timely listener of a worker group, and the connections that arrived on it.
#[derive(Debug)]
pub(crate) struct Mesh {
    arrived: Arc<Mutex<Arrived>>,
    /// A message for each connection that arrives.
    wake: Receiver<()>,
    _listener: Listener,
}

impl Mesh {
    /// Accepts connections on `listener` on a thread of its own, until the mesh drops.
    pub(crate) fn listen(listener: TcpListener) -> io::Result<Self> {
        let arrived = Arc::new(Mutex::new(Arrived::new()));
        let (woken, wake) = flume::unbounded();
        let shared = Arc::clone(&arrived);
        let listener = Listener::spawn(
            "timely-listener",
            listener,
            move |mut stream| match header(&mut stream) {
                Ok((generation, place)) => {
                    shared
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .entry(generation)
                        .or_default()
                        .insert(place, stream);
                    let _ = woken.send(());
                }
                Err(e) => tracing::debug!(error = %e, "a timely connection closes"),
            },
        )?;
        Ok(Self {
            arrived,
            wake,
            _listener: listener,
        })
    }

    /// Connects this group, at place `place`, to the other groups of `generation` at
    /// `addresses`. Returns `None` if `stop` stops first.
    pub(crate) fn connect(
        &self,
        generation: Generation,
        place: usize,
        addresses: &[String],
        stop: &StopSignal,
    ) -> io::Result<Option<Sockets>> {
        let mut sockets: Sockets = (0..addresses.len()).map(|_| None).collect();
        for (i, address) in addresses.iter().enumerate().take(place) {
            let Some(stream) = dial(address, generation, place, stop)? else {
                return Ok(None);
            };
            sockets[i] = Some(stream);
        }
        let later = addresses.len() - place - 1;
        loop {
            {
                let mut arrived = self.lock();
                // Connections of earlier generations close.
                *arrived = arrived.split_off(&generation);
                let ours = arrived.entry(generation).or_default();
                // A connection from a place that does not connect to this one closes.
                ours.retain(|&i, _| i > place && i < addresses.len());
                if ours.len() == later {
                    for (i, stream) in arrived.remove(&generation).into_iter().flatten() {
                        sockets[i] = Some(stream);
                    }
                    return Ok(Some(sockets));
                }
            }
            if stop.is_stopped() {
                return Ok(None);
            }
            let _ = self.wake.recv_timeout(RETRY);
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Arrived> {
        self.arrived.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Connects to the group at `address` until it works, and sends the header.
fn dial(
    address: &str,
    generation: Generation,
    place: usize,
    stop: &StopSignal,
) -> io::Result<Option<TcpStream>> {
    loop {
        if stop.is_stopped() {
            return Ok(None);
        }
        match TcpStream::connect(address) {
            Ok(mut stream) => {
                let mut header = Vec::with_capacity(20);
                header.extend_from_slice(&MAGIC);
                header.extend_from_slice(&generation.get().to_le_bytes());
                header.extend_from_slice(&(place as u64).to_le_bytes());
                stream.write_all(&header)?;
                return Ok(Some(stream));
            }
            Err(_) => thread::sleep(RETRY),
        }
    }
}

/// Reads the header of a connection, and returns its generation and the place of its group.
fn header(stream: &mut TcpStream) -> io::Result<(Generation, usize)> {
    stream.set_read_timeout(Some(HEADER_TIMEOUT))?;
    let mut bytes = [0; 20];
    stream.read_exact(&mut bytes)?;
    stream.set_read_timeout(None)?;
    stream.set_nodelay(true)?;
    if bytes[..4] != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the connection is not from a worker group",
        ));
    }
    let number = |range: std::ops::Range<usize>| {
        u64::from_le_bytes(bytes[range].try_into().expect("8 bytes"))
    };
    let place = usize::try_from(number(12..20))
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "the place is too large"))?;
    Ok((Generation::new(number(4..12)), place))
}
