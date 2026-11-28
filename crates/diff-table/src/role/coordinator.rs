//! The coordinator thread.

use std::collections::BTreeMap;
use std::io;
use std::thread::{self, JoinHandle};

use diff_table_coordinator::{Coordinator, Output};
use diff_table_link::channel::{ClusterServer, ControlServer};
use diff_table_link::{ControlRequest, FromGroup, GroupId, SessionId};
use flume::{Receiver, Selector};
use rustc_hash::FxHashMap;

/// A link that a view server or a worker group opened to the coordinator.
#[derive(Debug)]
pub(crate) enum Accept {
    /// A control link of a view server.
    Control(ControlServer),
    /// A cluster link of a worker group.
    Cluster(ClusterServer),
}

/// Starts the thread of `coordinator`. It takes new links from `accept`. It stops when
/// `accept` is closed and all its links are closed.
pub(crate) fn spawn(
    coordinator: Coordinator,
    accept: Receiver<Accept>,
) -> io::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name("coordinator".into())
        .spawn(move || Runtime::new(coordinator).run(&accept))
}

/// A control link, with its compute session after the open request.
struct Control {
    link: ControlServer,
    session: Option<SessionId>,
}

/// A cluster link, with its worker group after the join message.
struct Cluster {
    link: ClusterServer,
    group: Option<GroupId>,
}

/// One message from one link. `None` means that the link closed.
enum Event {
    Accept(Option<Accept>),
    Control(u64, Option<ControlRequest>),
    Cluster(u64, Option<FromGroup>),
}

struct Runtime {
    coordinator: Coordinator,
    accepting: bool,
    next_link: u64,
    controls: BTreeMap<u64, Control>,
    clusters: BTreeMap<u64, Cluster>,
    sessions: FxHashMap<SessionId, u64>,
    groups: FxHashMap<GroupId, u64>,
}

impl Runtime {
    fn new(coordinator: Coordinator) -> Self {
        Self {
            coordinator,
            accepting: true,
            next_link: 0,
            controls: BTreeMap::new(),
            clusters: BTreeMap::new(),
            sessions: FxHashMap::default(),
            groups: FxHashMap::default(),
        }
    }

    fn run(mut self, accept: &Receiver<Accept>) {
        while self.accepting || !self.controls.is_empty() || !self.clusters.is_empty() {
            let event = self.select(accept);
            self.apply(event);
            self.send();
        }
    }

    /// Waits for the next message on any link.
    fn select(&self, accept: &Receiver<Accept>) -> Event {
        let mut selector = Selector::new();
        if self.accepting {
            selector = selector.recv(accept, |m| Event::Accept(m.ok()));
        }
        for (&id, c) in &self.controls {
            selector = selector.recv(c.link.receiver(), move |m| Event::Control(id, m.ok()));
        }
        for (&id, c) in &self.clusters {
            selector = selector.recv(c.link.receiver(), move |m| Event::Cluster(id, m.ok()));
        }
        selector.wait()
    }

    fn apply(&mut self, event: Event) {
        match event {
            Event::Accept(None) => self.accepting = false,
            Event::Accept(Some(accept)) => {
                let id = self.next_link;
                self.next_link += 1;
                match accept {
                    Accept::Control(link) => {
                        self.controls.insert(
                            id,
                            Control {
                                link,
                                session: None,
                            },
                        );
                    }
                    Accept::Cluster(link) => {
                        self.clusters.insert(id, Cluster { link, group: None });
                    }
                }
            }
            Event::Control(id, None) => {
                if let Some(Control {
                    session: Some(session),
                    ..
                }) = self.controls.remove(&id)
                {
                    self.sessions.remove(&session);
                    self.coordinator.close(session);
                }
            }
            Event::Control(id, Some(request)) => self.control(id, request),
            Event::Cluster(id, None) => {
                if let Some(Cluster {
                    group: Some(group), ..
                }) = self.clusters.remove(&id)
                {
                    self.groups.remove(&group);
                    self.coordinator.leave(group);
                }
            }
            Event::Cluster(id, Some(message)) => self.cluster(id, message),
        }
    }

    fn control(&mut self, id: u64, request: ControlRequest) {
        let Some(control) = self.controls.get_mut(&id) else {
            return;
        };
        match (control.session, request) {
            (None, ControlRequest::Open { view_server }) => {
                let session = self.coordinator.open(view_server);
                control.session = Some(session);
                self.sessions.insert(session, id);
            }
            (None, _) => {
                tracing::warn!("a control link sent a request before its open request");
                self.controls.remove(&id);
            }
            (Some(session), ControlRequest::Open { .. }) => {
                tracing::warn!(%session, "a control link sent a second open request");
            }
            (Some(session), request) => self.coordinator.request(session, request),
        }
    }

    fn cluster(&mut self, id: u64, message: FromGroup) {
        let Some(cluster) = self.clusters.get_mut(&id) else {
            return;
        };
        match (cluster.group, message) {
            (None, FromGroup::Join(member)) => {
                let group = member.group;
                match self.coordinator.join(member) {
                    Ok(()) => {
                        cluster.group = Some(group);
                        self.groups.insert(group, id);
                    }
                    Err(error) => {
                        tracing::warn!(%group, %error, "the coordinator refused a worker group");
                        self.clusters.remove(&id);
                    }
                }
            }
            (None, _) => {
                tracing::warn!("a cluster link sent a message before its join message");
                self.clusters.remove(&id);
            }
            (Some(group), message) => self.coordinator.from_group(group, message),
        }
    }

    /// Sends the outputs of the coordinator on their links.
    fn send(&mut self) {
        for output in self.coordinator.take_outputs() {
            match output {
                Output::Session(session, event) => {
                    if let Some(c) = self
                        .sessions
                        .get(&session)
                        .and_then(|id| self.controls.get(id))
                    {
                        // If the link is closed, `select` reports it, so the error needs no
                        // action.
                        let _ = c.link.send(event);
                    }
                }
                Output::EndSession(session, reason) => {
                    tracing::info!(%session, %reason, "a compute session ends");
                    if let Some(id) = self.sessions.remove(&session) {
                        // The view server sees the closed link and opens a new session.
                        self.controls.remove(&id);
                    }
                }
                Output::Group(group, message) => {
                    if let Some(c) = self.groups.get(&group).and_then(|id| self.clusters.get(id)) {
                        let _ = c.link.send(message);
                    }
                }
            }
        }
    }
}
