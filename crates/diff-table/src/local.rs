//! All the roles of a cluster in one process.

use std::io;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use diff_table_compute::base::BaseNodes;
use diff_table_coordinator::{ConfigError, Coordinator, CoordinatorConfig};
use diff_table_data::Dictionaries;
use diff_table_link::channel::{self, ControlClient, RowClient};
use diff_table_link::{GroupId, OutboxConfig, RowHello};
use flume::Sender;

use crate::role::coordinator::{self, Accept};
use crate::role::group::{self, GroupConfig, GroupError, GroupHandle};
use crate::role::view::{self, Clients, LocalClient, ViewHandle};
use crate::role::{Connect, ROW_LINK_CAPACITY};

/// The row address of the worker group of a local cluster.
const ROW_ADDRESS: &str = "local";

/// The settings of a [`LocalCluster`].
#[derive(Debug, Clone)]
pub struct LocalConfig {
    /// The number of timely workers, at least one.
    pub workers: usize,
    /// The time between two ticks.
    pub tick: Duration,
    /// The limits of the outbox of each row link.
    pub outbox: OutboxConfig,
}

impl Default for LocalConfig {
    /// One worker, a tick every 100 milliseconds, and the default outbox.
    fn default() -> Self {
        Self {
            workers: 1,
            tick: Duration::from_millis(100),
            outbox: OutboxConfig::default(),
        }
    }
}

/// Why a [`LocalCluster`] or a role in [`net`](crate::net) did not start.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StartError {
    /// The base nodes do not make a valid cluster.
    #[error("the base nodes do not make a valid cluster")]
    Config(#[from] ConfigError),
    /// The worker group did not start.
    #[error("the worker group did not start")]
    Group(#[from] GroupError),
    /// A thread did not start.
    #[error("a thread did not start")]
    Spawn(#[from] io::Error),
    /// A link to another process did not open.
    #[error("a link to another process did not open")]
    Connect(#[from] diff_table_link::tcp::TcpError),
}

/// A cluster with all its roles in this process: a coordinator, one worker group, and one
/// view server, on in-process links.
///
/// Each role runs on its own thread, with the same code as in a cluster of many processes.
/// Clients connect to the view server with [`LocalCluster::connect`].
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
///
/// use diff_table::compute::base::BaseNodes;
/// use diff_table::compute::source::FeedSource;
/// use diff_table::data::{Column, DataType, Field, Schema};
/// use diff_table::view::{ClientEvent, ClientRequest};
/// use diff_table::{LocalCluster, LocalConfig};
///
/// let schema = Schema::new(vec![Column::new(Field::new("id", DataType::Int64, false))])?;
/// let mut base = BaseNodes::new();
/// base.add_source(Arc::new(FeedSource::new("orders", schema)))?;
/// let cluster = LocalCluster::start(LocalConfig::default(), base)?;
///
/// let client = cluster.connect();
/// // Wait until the view server has its compute session.
/// let mut events = client.events().iter();
/// events.find(|event| matches!(event, ClientEvent::Status { live: true }));
/// client.send(ClientRequest::List { request: 1 })?;
/// let catalog = events.find_map(|event| match event {
///     ClientEvent::Catalog { nodes, .. } => Some(nodes),
///     _ => None,
/// });
/// assert_eq!(catalog.expect("an answer")[0].name, "orders");
///
/// drop(client);
/// cluster.stop()?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub struct LocalCluster {
    view: ViewHandle,
    group: GroupHandle,
    threads: Option<Threads>,
}

#[derive(Debug)]
struct Threads {
    coordinator: JoinHandle<()>,
    group: JoinHandle<Result<(), GroupError>>,
    view: JoinHandle<()>,
}

impl LocalCluster {
    /// Starts a cluster whose worker group builds the base nodes `base`.
    ///
    /// # Errors
    ///
    /// Returns an error if the base nodes do not make a valid cluster, if the config has no
    /// workers, or if a thread does not start.
    pub fn start(config: LocalConfig, base: BaseNodes) -> Result<Self, StartError> {
        if config.workers == 0 {
            return Err(GroupError::NoWorkers.into());
        }
        let coordinator = Coordinator::new(CoordinatorConfig {
            groups: 1,
            tick: config.tick,
            base: base.schemas(),
        })?;
        let (accept, accepted) = flume::unbounded();
        let coordinator = coordinator::spawn(coordinator, accepted)?;
        let (group_end, coordinator_end) = channel::unbounded();
        // The coordinator thread holds the receiver until `accept` closes.
        let _ = accept.send(Accept::Cluster(coordinator_end));
        let (group, group_thread) = group::spawn(
            GroupConfig {
                group: GroupId::new(0),
                workers: config.workers,
                row_address: ROW_ADDRESS.into(),
                timely: None,
                outbox: config.outbox,
            },
            base,
            group_end,
        )?;
        let connect = LocalConnect {
            coordinator: accept,
            group: group.clone(),
        };
        let (view, view_thread) = match view::spawn("view-server".into(), connect) {
            Ok(view) => view,
            Err(e) => {
                // The coordinator stops when the group closes its cluster link.
                group.stop();
                let _ = group_thread.join();
                let _ = coordinator.join();
                return Err(e.into());
            }
        };
        Ok(Self {
            view,
            group,
            threads: Some(Threads {
                coordinator,
                group: group_thread,
                view: view_thread,
            }),
        })
    }

    /// Opens a client session on the view server.
    #[must_use]
    pub fn connect(&self) -> LocalClient {
        self.view.clients().connect()
    }

    /// Returns a handle that opens client sessions on the view server, for example for a
    /// server of the client protocol. [`LocalCluster::connect`] is the same as
    /// `cluster.clients().connect()`.
    #[must_use]
    pub fn clients(&self) -> &Clients {
        self.view.clients()
    }

    /// Returns the dictionaries of the worker group. A writer of source rows interns its
    /// strings in them, and the coordinator gives the IDs.
    #[must_use]
    pub fn dictionaries(&self) -> &Arc<Dictionaries> {
        self.group.dictionaries()
    }

    /// Stops every role and waits for its thread.
    ///
    /// # Errors
    ///
    /// Returns the error that stopped the worker group, such as the error of a source.
    ///
    /// # Panics
    ///
    /// Panics with the panic of a role thread, if one panicked.
    pub fn stop(mut self) -> Result<(), GroupError> {
        let threads = self.threads.take().expect("only stop takes the threads");
        self.view.stop();
        join(threads.view);
        self.group.stop();
        let result = join(threads.group);
        // The coordinator stops when its links close.
        join(threads.coordinator);
        result
    }
}

/// Stops the roles of a cluster that was not stopped. Their threads stop on their own.
impl Drop for LocalCluster {
    fn drop(&mut self) {
        if self.threads.is_some() {
            self.view.stop();
            self.group.stop();
        }
    }
}

pub(crate) fn join<T>(thread: JoinHandle<T>) -> T {
    thread
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

/// The links of a view server in one process. It knows one worker group.
struct LocalConnect {
    coordinator: Sender<Accept>,
    group: GroupHandle,
}

impl Connect for LocalConnect {
    fn control(&self) -> io::Result<ControlClient> {
        let (client, server) = channel::unbounded();
        self.coordinator
            .send(Accept::Control(server))
            .map_err(|_| {
                io::Error::new(io::ErrorKind::NotConnected, "the coordinator is stopped")
            })?;
        Ok(client)
    }

    fn rows(&self, address: &str, hello: RowHello) -> io::Result<RowClient> {
        if address != ROW_ADDRESS {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("no worker group has the address {address:?}"),
            ));
        }
        let (client, server) = channel::bounded(ROW_LINK_CAPACITY);
        if !self.group.attach(hello, server) {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "the worker group is stopped",
            ));
        }
        Ok(client)
    }
}
