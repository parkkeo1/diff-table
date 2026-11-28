//! A cluster for one run of a benchmark: a local cluster, or worker groups on loopback TCP, and
//! one client that waits for the records of a phase.

use std::net::TcpListener;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_ipc::reader::StreamReader;
use diff_table::compute::base::BaseNodes;
use diff_table::compute::source::FeedSource;
use diff_table::coordinator::CoordinatorConfig;
use diff_table::data::Dictionary;
use diff_table::link::{GroupId, OutboxConfig};
use diff_table::net::{
    CoordinatorServer, ViewServer, ViewServerConfig, WorkerGroup, WorkerGroupConfig,
};
use diff_table::plan::{Plan, col, source};
use diff_table::view::{Change, ClientEvent, ClientRequest, NodeId, Rows, ViewportId};
use diff_table::{LocalClient, LocalCluster, LocalConfig};

use crate::workload::CATEGORIES;

/// The build of every role of a cluster on TCP.
const BUILD: &str = "bench";

/// The longest time that a phase waits for its last record.
const TIMEOUT: Duration = Duration::from_secs(600);

/// The roles of the cluster.
#[derive(Debug)]
enum Roles {
    Local(LocalCluster),
    Tcp {
        coordinator: CoordinatorServer,
        groups: Vec<WorkerGroup>,
        view: ViewServer,
    },
}

/// A running cluster with one source, `wide`.
#[derive(Debug)]
pub struct Cluster {
    roles: Roles,
}

fn loopback() -> std::io::Result<(TcpListener, String)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?.to_string();
    Ok((listener, address))
}

impl Cluster {
    /// Starts a cluster on `source`. With one group, it is a local cluster. With more, each
    /// group runs `workers` workers, and the roles talk over loopback TCP.
    ///
    /// # Errors
    ///
    /// Returns an error if a role does not start.
    pub fn start(
        source: &Arc<FeedSource>,
        groups: usize,
        workers: usize,
        tick: Duration,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let mut base = BaseNodes::new();
        base.add_source(Arc::clone(source) as _)?;
        if groups <= 1 {
            let cluster = LocalCluster::start(
                LocalConfig {
                    workers,
                    tick,
                    ..LocalConfig::default()
                },
                base,
            )?;
            return Ok(Self {
                roles: Roles::Local(cluster),
            });
        }
        let (listener, address) = loopback()?;
        let config = CoordinatorConfig {
            groups,
            tick,
            base: base.schemas(),
        };
        let coordinator = CoordinatorServer::start(listener, config, BUILD)?;
        let mut started = Vec::with_capacity(groups);
        for group in 0..groups {
            let (rows, row_address) = loopback()?;
            let (timely, timely_address) = loopback()?;
            let config = WorkerGroupConfig {
                group: GroupId::new(u32::try_from(group)?),
                workers,
                coordinator: address.clone(),
                rows,
                row_address,
                timely,
                timely_address,
                build: BUILD.into(),
                outbox: OutboxConfig::default(),
            };
            started.push(WorkerGroup::start(config, base.clone())?);
        }
        let view = ViewServer::start(ViewServerConfig {
            name: "bench".into(),
            coordinator: address,
            build: BUILD.into(),
        })?;
        Ok(Self {
            roles: Roles::Tcp {
                coordinator,
                groups: started,
                view,
            },
        })
    }

    /// Returns the dictionary of the strings with few values.
    ///
    /// # Panics
    ///
    /// Panics if the source has no such dictionary.
    #[must_use]
    pub fn categories(&self) -> Arc<Dictionary> {
        let dictionaries = match &self.roles {
            Roles::Local(cluster) => cluster.dictionaries(),
            Roles::Tcp { groups, .. } => groups[0].dictionaries(),
        };
        dictionaries.get(CATEGORIES).expect("the wide table has it")
    }

    /// Opens a client session, and waits until it is live.
    ///
    /// # Panics
    ///
    /// Panics if no event comes in time.
    #[must_use]
    pub fn connect(&self) -> Client {
        let inner = match &self.roles {
            Roles::Local(cluster) => cluster.connect(),
            Roles::Tcp { view, .. } => view.connect(),
        };
        let client = Client {
            inner,
            next_request: 0,
            seq: None,
        };
        while !matches!(client.recv(), ClientEvent::Status { live: true }) {}
        client
    }

    /// Stops every role.
    ///
    /// # Errors
    ///
    /// Returns the error that stopped a worker group.
    pub fn stop(self) -> Result<(), Box<dyn std::error::Error>> {
        match self.roles {
            Roles::Local(cluster) => cluster.stop()?,
            Roles::Tcp {
                coordinator,
                groups,
                view,
            } => {
                view.stop();
                for group in groups {
                    group.stop()?;
                }
                coordinator.stop();
            }
        }
        Ok(())
    }
}

/// A client that defines views on `wide` and follows the largest `seq`.
#[derive(Debug)]
pub struct Client {
    inner: LocalClient,
    next_request: u64,
    /// The largest `seq` that the client has seen.
    seq: Option<f64>,
}

impl Client {
    fn recv(&self) -> ClientEvent {
        self.inner
            .events()
            .recv_timeout(TIMEOUT)
            .expect("an event comes in time")
    }

    /// Defines `plan` and opens viewport `viewport` on it.
    ///
    /// # Panics
    ///
    /// Panics if the plan is not valid, if the view server stopped, or if no answer comes in
    /// time.
    pub fn open(&mut self, viewport: u32, plan: Plan) {
        self.next_request += 1;
        let request = self.next_request;
        self.inner
            .send(ClientRequest::Define {
                request,
                plan,
                name: None,
            })
            .expect("the view server runs");
        let node: NodeId = loop {
            match self.recv() {
                ClientEvent::Defined {
                    request: r, node, ..
                } if r == request => break node,
                ClientEvent::Error {
                    request: Some(r),
                    message,
                    ..
                } if r == request => panic!("the plan failed: {message}"),
                _ => {}
            }
        };
        self.inner
            .send(ClientRequest::Open {
                viewport: ViewportId::new(viewport),
                node,
                params: Vec::new(),
            })
            .expect("the view server runs");
    }

    /// Opens viewport 0 on the largest `seq` of each category, which [`wait`](Self::wait)
    /// follows. The client keeps the largest of them.
    ///
    /// # Panics
    ///
    /// Panics if the plan does not define, or if no event comes in time.
    pub fn follow_seq(&mut self) {
        self.open(
            0,
            Plan::new(
                "last",
                source("wide")
                    .group_by([col("category")])
                    .agg([col("seq").max().alias("seq")]),
            ),
        );
    }

    /// Takes the events that came, and returns the largest `seq` so far.
    ///
    /// # Panics
    ///
    /// Panics if the node fails.
    pub fn poll(&mut self) -> Option<f64> {
        while let Ok(event) = self.inner.events().try_recv() {
            self.apply(&event);
        }
        self.seq
    }

    /// Waits until the client has seen `seq`.
    ///
    /// # Panics
    ///
    /// Panics if it does not see `seq` in time, or if a node fails.
    pub fn wait(&mut self, seq: f64) {
        let start = Instant::now();
        while self.seq.is_none_or(|s| s < seq) {
            assert!(start.elapsed() < TIMEOUT, "the records arrive in time");
            let event = self.recv();
            self.apply(&event);
        }
    }

    fn apply(&mut self, event: &ClientEvent) {
        match event {
            ClientEvent::Update { viewports, .. } => {
                for update in viewports.iter().filter(|u| u.viewport.get() == 0) {
                    let rows = match &update.change {
                        Change::Snapshot(rows) | Change::Diff { upsert: rows, .. } => rows,
                    };
                    if let Some(seq) = largest(rows) {
                        self.seq = Some(self.seq.map_or(seq, |s| s.max(seq)));
                    }
                }
            }
            ClientEvent::Failed { reason, .. } => panic!("a node failed: {reason}"),
            _ => {}
        }
    }
}

/// Returns the largest value of the column `seq`.
fn largest(rows: &Rows) -> Option<f64> {
    let parts = rows.parts().expect("the rows encode");
    parts
        .iter()
        .flat_map(|part| StreamReader::try_new(&part[..], None).expect("an Arrow stream"))
        .map(|batch| batch.expect("a record batch"))
        .filter_map(|batch| {
            let column = batch
                .column_by_name("seq")
                .expect("the view has seq")
                .as_primitive::<Float64Type>();
            column.iter().flatten().reduce(f64::max)
        })
        .reduce(f64::max)
}
