//! The view server thread, and the client sessions of a view server in this process.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use diff_table_link::channel::{ControlClient, RowClient};
use diff_table_link::{ControlEvent, ControlRequest, GroupAddress, GroupId, RowHello, RowMessage};
use diff_table_view::{ClientEvent, ClientId, ClientRequest, Hub, Output};
use flume::{Receiver, Selector, Sender, TrySendError};
use rustc_hash::FxHashMap;

use super::Connect;

/// The time before the view server tries again to open a compute session that failed to open.
const RETRY: Duration = Duration::from_millis(100);

/// The number of events that wait for one client. A client that lags by this many events loses
/// its session, so a client that stops reading cannot fill the memory of the view server.
pub const CLIENT_QUEUE: usize = 1024;

/// Connects client sessions to a view server thread, and stops it.
#[derive(Debug, Clone)]
pub(crate) struct ViewHandle {
    clients: Clients,
}

impl ViewHandle {
    /// Returns the handle that opens client sessions.
    pub(crate) fn clients(&self) -> &Clients {
        &self.clients
    }

    /// Stops the view server. Its client sessions close.
    pub(crate) fn stop(&self) {
        let _ = self.clients.inbox.send(Event::Stop);
    }
}

/// Opens client sessions on a view server in this process. A clone opens sessions on the same
/// view server.
///
/// A server of the client protocol holds one of these, and it opens a session for each client
/// that connects.
#[derive(Debug, Clone)]
pub struct Clients {
    inbox: Sender<Event>,
    next_client: Arc<AtomicU64>,
}

impl Clients {
    /// Opens a client session. If the view server is stopped, the event channel of the session
    /// closes at once, and its requests fail with [`Stopped`].
    #[must_use]
    pub fn connect(&self) -> LocalClient {
        let id = self.next_client.fetch_add(1, Ordering::Relaxed);
        let (events, rx) = flume::bounded(CLIENT_QUEUE);
        let _ = self.inbox.send(Event::Connect(id, events));
        LocalClient {
            sender: ClientSender {
                id,
                inbox: self.inbox.clone(),
            },
            events: rx,
        }
    }
}

enum Event {
    Connect(ClientId, Sender<ClientEvent>),
    Request(ClientId, ClientRequest),
    Disconnect(ClientId),
    Stop,
}

/// A client session of a view server in this process.
///
/// Send requests with [`LocalClient::send`], and receive events from
/// [`LocalClient::events`]. A drop closes the session, which releases its nodes and closes its
/// viewports.
#[derive(Debug)]
pub struct LocalClient {
    sender: ClientSender,
    events: Receiver<ClientEvent>,
}

/// The view server of a [`LocalClient`] is stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the view server is stopped")]
pub struct Stopped;

impl LocalClient {
    /// Returns the ID of the session in its view server.
    #[must_use]
    pub fn id(&self) -> ClientId {
        self.sender.id
    }

    /// Sends a request to the view server.
    ///
    /// # Errors
    ///
    /// Returns an error if the view server is stopped.
    pub fn send(&self, request: ClientRequest) -> Result<(), Stopped> {
        self.sender.send(request)
    }

    /// Returns a sender of requests for this session. Other threads or tasks can send with
    /// it while this value receives the events.
    #[must_use]
    pub fn sender(&self) -> &ClientSender {
        &self.sender
    }

    /// Returns the events of the session, in order. The channel closes when the view server
    /// stops, or when [`CLIENT_QUEUE`] events wait because the client does not read them. Then
    /// the session is closed.
    #[must_use]
    pub fn events(&self) -> &Receiver<ClientEvent> {
        &self.events
    }
}

/// Sends requests for one client session. A drop of a sender does not close the session, and
/// after the session closes, the view server ignores its requests.
#[derive(Debug, Clone)]
pub struct ClientSender {
    id: ClientId,
    inbox: Sender<Event>,
}

impl ClientSender {
    /// Returns the ID of the session in its view server.
    #[must_use]
    pub fn id(&self) -> ClientId {
        self.id
    }

    /// Sends a request to the view server.
    ///
    /// # Errors
    ///
    /// Returns an error if the view server is stopped.
    pub fn send(&self, request: ClientRequest) -> Result<(), Stopped> {
        self.inbox
            .send(Event::Request(self.id, request))
            .map_err(|_| Stopped)
    }
}

impl Drop for LocalClient {
    fn drop(&mut self) {
        let _ = self.sender.inbox.send(Event::Disconnect(self.sender.id));
    }
}

/// Starts the thread of a view server with the name `name`. It opens its links with
/// `connect`. It stops after [`ViewHandle::stop`], or when every handle and client is gone.
pub(crate) fn spawn<C: Connect>(
    name: String,
    connect: C,
) -> io::Result<(ViewHandle, JoinHandle<()>)> {
    let (events, inbox) = flume::unbounded();
    let runtime = Runtime {
        name,
        connect,
        hub: Hub::new(),
        inbox,
        clients: FxHashMap::default(),
        session: None,
        retry_at: None,
    };
    let thread = thread::Builder::new()
        .name("view-server".into())
        .spawn(move || runtime.run())?;
    let handle = ViewHandle {
        clients: Clients {
            inbox: events,
            next_client: Arc::default(),
        },
    };
    Ok((handle, thread))
}

/// The links of a compute session. The row links open when the session opens.
struct Session {
    control: ControlClient,
    rows: Vec<(GroupId, RowClient)>,
}

/// One message from one link. `None` means that the link closed.
enum Ready {
    Event(Option<Event>),
    Control(Option<ControlEvent>),
    Rows(GroupId, Option<RowMessage>),
    Retry,
}

struct Runtime<C> {
    name: String,
    connect: C,
    hub: Hub,
    inbox: Receiver<Event>,
    clients: FxHashMap<ClientId, Sender<ClientEvent>>,
    session: Option<Session>,
    /// When to try again to open a compute session.
    retry_at: Option<Instant>,
}

impl<C: Connect> Runtime<C> {
    fn run(mut self) {
        self.open();
        loop {
            match self.select() {
                Ready::Event(None | Some(Event::Stop)) => return,
                Ready::Event(Some(Event::Connect(id, events))) => {
                    self.clients.insert(id, events);
                    self.hub.connect(id);
                }
                Ready::Event(Some(Event::Request(id, request))) => self.hub.client(id, request),
                Ready::Event(Some(Event::Disconnect(id))) => {
                    self.clients.remove(&id);
                    self.hub.disconnect(id);
                }
                Ready::Control(Some(ControlEvent::Opened {
                    session,
                    generation,
                    groups,
                })) => self.opened(session, generation, groups),
                Ready::Control(Some(event)) => self.hub.control(event),
                Ready::Control(None) | Ready::Rows(_, None) => self.lost(false),
                Ready::Rows(group, Some(message)) => self.hub.rows(group, message),
                Ready::Retry => self.open(),
            }
            self.send();
        }
    }

    fn select(&self) -> Ready {
        let selector = Selector::new().recv(&self.inbox, |m| Ready::Event(m.ok()));
        let Some(session) = &self.session else {
            return match self.retry_at {
                Some(at) => selector.wait_deadline(at).unwrap_or(Ready::Retry),
                None => selector.wait(),
            };
        };
        let mut selector = selector.recv(session.control.receiver(), |m| Ready::Control(m.ok()));
        for (group, link) in &session.rows {
            let group = *group;
            selector = selector.recv(link.receiver(), move |m| Ready::Rows(group, m.ok()));
        }
        selector.wait()
    }

    /// Opens a control link, and asks the coordinator for a compute session.
    fn open(&mut self) {
        self.retry_at = None;
        let opened = self.connect.control().and_then(|control| {
            control
                .send(ControlRequest::Open {
                    view_server: self.name.clone(),
                })
                .map_err(|_| io::Error::new(io::ErrorKind::NotConnected, "the link closed"))?;
            Ok(control)
        });
        match opened {
            Ok(control) => {
                self.session = Some(Session {
                    control,
                    rows: Vec::new(),
                });
            }
            Err(error) => {
                tracing::warn!(%error, "the view server cannot open a control link");
                self.retry_at = Some(Instant::now() + RETRY);
            }
        }
    }

    /// Opens a row link to each worker group, and then gives the session to the hub.
    fn opened(
        &mut self,
        session: diff_table_link::SessionId,
        generation: diff_table_link::Generation,
        groups: Vec<GroupAddress>,
    ) {
        let hello = RowHello {
            session,
            generation,
        };
        let mut rows = Vec::with_capacity(groups.len());
        for g in &groups {
            tracing::debug!(group = %g.group, address = %g.address, "the view server opens a row link");
            match self.connect.rows(&g.address, hello) {
                Ok(link) => {
                    tracing::debug!(group = %g.group, "the row link is open");
                    rows.push((g.group, link));
                }
                Err(error) => {
                    tracing::warn!(group = %g.group, %error, "the view server cannot open a row link");
                    self.lost(true);
                    return;
                }
            }
        }
        if let Some(s) = &mut self.session {
            s.rows = rows;
        }
        self.hub.control(ControlEvent::Opened {
            session,
            generation,
            groups,
        });
    }

    /// Ends the compute session after a link closed, and opens a new one. With `wait`, it
    /// waits for [`RETRY`] first.
    fn lost(&mut self, wait: bool) {
        tracing::info!("the compute session of the view server ended");
        self.session = None;
        self.hub.session_lost();
        if wait {
            self.retry_at = Some(Instant::now() + RETRY);
        } else {
            self.open();
        }
    }

    /// Sends the outputs of the hub. A client whose queue is full loses its session.
    fn send(&mut self) {
        loop {
            let mut behind = Vec::new();
            for output in self.hub.take_outputs() {
                match output {
                    Output::Control(request) => {
                        if let Some(session) = &self.session {
                            // If the link is closed, `select` reports it, so the error needs
                            // no action.
                            let _ = session.control.send(request);
                        }
                    }
                    Output::Client(id, event) => {
                        if let Some(events) = self.clients.get(&id)
                            && let Err(TrySendError::Full(_)) = events.try_send(event)
                        {
                            behind.push(id);
                        }
                    }
                }
            }
            if behind.is_empty() {
                return;
            }
            for id in behind {
                // A drop of the sender closes the channel after the events that wait.
                if self.clients.remove(&id).is_some() {
                    tracing::warn!(
                        client = id,
                        "a client session closes, because the client reads too slowly"
                    );
                    self.hub.disconnect(id);
                }
            }
        }
    }
}
