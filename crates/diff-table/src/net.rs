//! The roles of a cluster on TCP, for a cluster of many processes.
//!
//! Each type here runs one role with the same code as [`LocalCluster`](crate::LocalCluster),
//! but its links go over TCP through [`diff_table_link::tcp`]:
//!
//! - [`CoordinatorServer`] runs the coordinator. It listens for the cluster links of worker
//!   groups and the control links of view servers on one address.
//! - [`WorkerGroup`] runs the timely workers of one worker group. It connects to the
//!   coordinator, and it listens for the row links of view servers. It also opens timely
//!   connections with the other worker groups. It connects to the groups before it, and it
//!   accepts the groups after it.
//! - [`ViewServer`] runs a view server. It connects to the coordinator, and to each worker
//!   group that the coordinator names.
//!
//! An application can run each role in a process of its own, or several roles in one process.
//! Every process of a cluster must run the same build, and each type takes the build as a
//! string, such as a version and a commit. The handshake of each link checks it.
//!
//! The application binds each listener, so it picks the interfaces and the ports. Each role
//! also takes the address where the other processes reach it, because a listener on
//! `0.0.0.0` does not know it.

use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use diff_table_compute::base::BaseNodes;
use diff_table_coordinator::{Coordinator, CoordinatorConfig};
use diff_table_data::Dictionaries;
use diff_table_link::channel::{ControlClient, RowClient};
use diff_table_link::frame::LinkKind;
use diff_table_link::{GroupId, OutboxConfig, RowHello, tcp};
use flume::Sender;

use crate::StartError;
use crate::role::coordinator::{self, Accept};
use crate::role::group::{self, GroupConfig, GroupError, GroupHandle};
use crate::role::listen::Listener;
use crate::role::view::{self, Clients, LocalClient, ViewHandle};
use crate::role::{Connect, ROW_LINK_CAPACITY};

/// The coordinator of a cluster, on TCP. See the [module docs](self).
#[derive(Debug)]
pub struct CoordinatorServer {
    listener: Option<Listener>,
    accept: Option<Sender<Accept>>,
    thread: Option<JoinHandle<()>>,
}

impl CoordinatorServer {
    /// Starts the coordinator with `config`, and accepts links on `listener`. The other
    /// processes must have the build `build`.
    ///
    /// # Errors
    ///
    /// Returns an error if the config is not valid, or if a thread does not start.
    pub fn start(
        listener: TcpListener,
        config: CoordinatorConfig,
        build: impl Into<String>,
    ) -> Result<Self, StartError> {
        let coordinator = Coordinator::new(config)?;
        let (accept, accepted) = flume::unbounded();
        let thread = coordinator::spawn(coordinator, accepted)?;
        let build = build.into();
        let links = accept.clone();
        let listener = Listener::spawn("coordinator-listener", listener, move |stream| {
            if let Err(e) = accept_coordinator(stream, &build, &links) {
                tracing::warn!(error = %e, "a link to the coordinator did not open");
            }
        })?;
        Ok(Self {
            listener: Some(listener),
            accept: Some(accept),
            thread: Some(thread),
        })
    }

    /// Returns the address that the coordinator listens on.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.listener
            .as_ref()
            .expect("the listener lives until the server stops")
            .local_addr()
    }

    /// Stops accepting links, and waits until the coordinator stops. The coordinator stops
    /// when every worker group and view server closes its link, so stop them first.
    ///
    /// # Panics
    ///
    /// Panics with the panic of the coordinator thread, if it panicked.
    pub fn stop(mut self) {
        self.close();
        if let Some(thread) = self.thread.take() {
            crate::local::join(thread);
        }
    }

    fn close(&mut self) {
        // The listener drops first, so it starts no new handshakes. A handshake that runs
        // still holds a sender until it ends, for at most the handshake timeout.
        self.listener = None;
        self.accept = None;
    }
}

/// Stops accepting links. The coordinator thread stops when its links close.
impl Drop for CoordinatorServer {
    fn drop(&mut self) {
        self.close();
    }
}

fn accept_coordinator(
    stream: TcpStream,
    build: &str,
    links: &Sender<Accept>,
) -> Result<(), tcp::TcpError> {
    let accepted = tcp::accept(stream, build)?;
    let link = match accepted.link() {
        LinkKind::Control => Accept::Control(accepted.into_link(None)?),
        LinkKind::Cluster => Accept::Cluster(accepted.into_link(None)?),
        LinkKind::Rows => {
            tracing::warn!("a row link reached the coordinator, which has none");
            return Ok(());
        }
    };
    // After a stop, the link closes here.
    let _ = links.send(link);
    Ok(())
}

/// The time that a view server can take to send the first message of a row link.
const ROW_HELLO_TIMEOUT: Duration = Duration::from_secs(10);

/// The settings of a [`WorkerGroup`].
#[derive(Debug)]
pub struct WorkerGroupConfig {
    /// The ID of the worker group, below the number of groups of the cluster.
    pub group: GroupId,
    /// The number of timely workers. Every worker group of a cluster has the same number.
    pub workers: usize,
    /// The address of the coordinator.
    pub coordinator: String,
    /// The listener for the row links of view servers.
    pub rows: TcpListener,
    /// The address where view servers reach `rows`.
    pub row_address: String,
    /// The listener for the timely connections of the other worker groups.
    pub timely: TcpListener,
    /// The address where the other worker groups reach `timely`.
    pub timely_address: String,
    /// The build of the process, which every process of the cluster shares.
    pub build: String,
    /// The limits of the outbox of each row link.
    pub outbox: OutboxConfig,
}

/// A worker group of a cluster, on TCP. See the [module docs](self).
#[derive(Debug)]
pub struct WorkerGroup {
    group: GroupHandle,
    listener: Option<Listener>,
    thread: Option<JoinHandle<Result<(), GroupError>>>,
}

impl WorkerGroup {
    /// Joins the cluster of the coordinator, and starts the worker group, which builds the
    /// base nodes `base` in each generation.
    ///
    /// # Errors
    ///
    /// Returns an error if the config has no workers, if the cluster link does not open, or if
    /// a thread or a listener does not start. The coordinator can still refuse the worker
    /// group after it starts, for example for a wrong number of workers. Then the group stops,
    /// and [`WorkerGroup::wait`] returns [`GroupError::Disconnected`].
    pub fn start(config: WorkerGroupConfig, base: BaseNodes) -> Result<Self, StartError> {
        if config.workers == 0 {
            return Err(GroupError::NoWorkers.into());
        }
        let cluster = tcp::connect(&config.coordinator, LinkKind::Cluster, &config.build, None)?;
        let (group, thread) = group::spawn(
            GroupConfig {
                group: config.group,
                workers: config.workers,
                row_address: config.row_address,
                timely: Some((config.timely, config.timely_address)),
                outbox: config.outbox,
            },
            base,
            cluster,
        )?;
        let build = config.build;
        let handle = group.clone();
        let listener = Listener::spawn("rows-listener", config.rows, move |stream| {
            if let Err(e) = accept_rows(stream, &build, &handle) {
                tracing::warn!(error = %e, "a row link did not open");
            }
        });
        let listener = match listener {
            Ok(listener) => listener,
            Err(e) => {
                group.stop();
                let _ = thread.join();
                return Err(e.into());
            }
        };
        Ok(Self {
            group,
            listener: Some(listener),
            thread: Some(thread),
        })
    }

    /// Returns the dictionaries of the worker group. A writer of source rows interns its
    /// strings in them, and the coordinator gives the IDs.
    #[must_use]
    pub fn dictionaries(&self) -> &Arc<Dictionaries> {
        self.group.dictionaries()
    }

    /// Returns a handle that stops the worker group from another thread, for example while one
    /// thread waits in [`WorkerGroup::wait`].
    #[must_use]
    pub fn stopper(&self) -> GroupStopper {
        GroupStopper(self.group.clone())
    }

    /// Stops the worker group and waits for it.
    ///
    /// # Errors
    ///
    /// Returns the error that stopped the worker group, such as the error of a source.
    ///
    /// # Panics
    ///
    /// Panics with the panic of the group thread, if it panicked.
    pub fn stop(mut self) -> Result<(), GroupError> {
        self.group.stop();
        self.wait_inner()
    }

    /// Waits until the worker group stops on its own, for example because the coordinator
    /// closed the cluster link.
    ///
    /// # Errors
    ///
    /// Returns the error that stopped the worker group.
    ///
    /// # Panics
    ///
    /// Panics with the panic of the group thread, if it panicked.
    pub fn wait(mut self) -> Result<(), GroupError> {
        self.wait_inner()
    }

    fn wait_inner(&mut self) -> Result<(), GroupError> {
        let thread = self
            .thread
            .take()
            .expect("only stop and wait take the thread");
        let result = crate::local::join(thread);
        self.listener = None;
        result
    }
}

/// Stops a [`WorkerGroup`] from another thread. See [`WorkerGroup::stopper`].
#[derive(Debug, Clone)]
pub struct GroupStopper(GroupHandle);

impl GroupStopper {
    /// Stops the worker group. [`WorkerGroup::wait`] then returns when its workers stop.
    pub fn stop(&self) {
        self.0.stop();
    }
}

/// Stops a worker group that was not stopped. Its threads stop on their own.
impl Drop for WorkerGroup {
    fn drop(&mut self) {
        if self.thread.is_some() {
            self.group.stop();
        }
    }
}

fn accept_rows(stream: TcpStream, build: &str, group: &GroupHandle) -> Result<(), tcp::TcpError> {
    let accepted = tcp::accept(stream, build)?;
    if accepted.link() != LinkKind::Rows {
        tracing::warn!(link = ?accepted.link(), "a link that is not a row link reached a worker group");
        return Ok(());
    }
    let link = accepted.into_link(Some(ROW_LINK_CAPACITY))?;
    // The first message of a view server names its session.
    let Ok(hello) = link.receiver().recv_timeout(ROW_HELLO_TIMEOUT) else {
        return Ok(());
    };
    // A stopped group drops the link, and the view server sees it close.
    group.attach(hello, link);
    Ok(())
}

/// The settings of a [`ViewServer`].
#[derive(Debug, Clone)]
pub struct ViewServerConfig {
    /// The name of the view server, which the coordinator shows in its logs.
    pub name: String,
    /// The address of the coordinator.
    pub coordinator: String,
    /// The build of the process, which every process of the cluster shares.
    pub build: String,
}

/// A view server of a cluster, on TCP. See the [module docs](self).
#[derive(Debug)]
pub struct ViewServer {
    view: ViewHandle,
    thread: Option<JoinHandle<()>>,
}

impl ViewServer {
    /// Starts the view server. It connects to the coordinator in the background, and it
    /// tries again while the coordinator does not answer.
    ///
    /// # Errors
    ///
    /// Returns an error if the thread does not start.
    pub fn start(config: ViewServerConfig) -> Result<Self, StartError> {
        let connect = TcpConnect {
            coordinator: config.coordinator,
            build: config.build,
        };
        let (view, thread) = view::spawn(config.name, connect)?;
        Ok(Self {
            view,
            thread: Some(thread),
        })
    }

    /// Opens a client session on the view server.
    #[must_use]
    pub fn connect(&self) -> LocalClient {
        self.view.clients().connect()
    }

    /// Returns a handle that opens client sessions, for example for a server of the client
    /// protocol.
    #[must_use]
    pub fn clients(&self) -> &Clients {
        self.view.clients()
    }

    /// Stops the view server and waits for it. Its client sessions close.
    ///
    /// # Panics
    ///
    /// Panics with the panic of the view server thread, if it panicked.
    pub fn stop(mut self) {
        self.view.stop();
        if let Some(thread) = self.thread.take() {
            crate::local::join(thread);
        }
    }
}

/// Stops a view server that was not stopped. Its thread stops on its own.
impl Drop for ViewServer {
    fn drop(&mut self) {
        if self.thread.is_some() {
            self.view.stop();
        }
    }
}

/// The links of a view server on TCP.
struct TcpConnect {
    coordinator: String,
    build: String,
}

impl Connect for TcpConnect {
    fn control(&self) -> io::Result<ControlClient> {
        tcp::connect(&self.coordinator, LinkKind::Control, &self.build, None).map_err(io_error)
    }

    fn rows(&self, address: &str, hello: RowHello) -> io::Result<RowClient> {
        let link: RowClient = tcp::connect(
            address,
            LinkKind::Rows,
            &self.build,
            Some(ROW_LINK_CAPACITY),
        )
        .map_err(io_error)?;
        link.send(hello)
            .map_err(|_| io::Error::new(io::ErrorKind::ConnectionAborted, "the row link closed"))?;
        Ok(link)
    }
}

fn io_error(e: tcp::TcpError) -> io::Error {
    match e {
        tcp::TcpError::Io(e) => e,
        other => io::Error::other(other),
    }
}
