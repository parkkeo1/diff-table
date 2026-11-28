//! The test harness: a local cluster with a feed of orders, and a client that keeps the rows
//! of its viewports as text.

#![allow(dead_code, reason = "each test file uses a part of the harness")]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_ipc::reader::StreamReader;
use diff_table::compute::base::{BaseNodes, BuiltinDataflow};
use diff_table::compute::source::{Feed, FeedSource};
use diff_table::data::{Column, DataType, Dictionary, DictionaryId, Field, RowWriter, Schema};
use diff_table::link::{NodeSchema, Time};
use diff_table::plan::{Literal, Plan};
use diff_table::view::{Change, ClientEvent, ClientRequest, NodeId, Rows, ViewportId};
use diff_table::{LocalClient, LocalCluster, LocalConfig};

/// How long a test waits for an event before it fails.
const TIMEOUT: Duration = Duration::from_secs(20);

/// The dictionary of the regions of the orders.
pub const REGIONS: DictionaryId = DictionaryId::new(1);

/// The columns of the orders: `id`, `region`, and `size`.
pub fn orders_schema() -> Schema {
    Schema::new(vec![
        Column::new(Field::new("id", DataType::Int64, false)),
        Column::with_dictionary(Field::new("region", DataType::String, true), REGIONS),
        Column::new(Field::new("size", DataType::Int64, false)),
    ])
    .expect("valid columns")
}

/// An order: its region, if it has one, and its size.
pub type Order = (Option<&'static str>, i64);

/// A local cluster with one source, `orders`, and one client.
pub struct Harness {
    cluster: Option<LocalCluster>,
    feed: Feed,
    regions: Arc<Dictionary>,
    pub client: Client,
}

impl Harness {
    /// Starts a cluster of `workers` workers, and waits until its client is live.
    pub fn start(workers: usize) -> Self {
        Self::with_dataflows(workers, Vec::new())
    }

    /// Starts a cluster whose base nodes are the orders and then `dataflows`.
    pub fn with_dataflows(workers: usize, dataflows: Vec<Arc<dyn BuiltinDataflow>>) -> Self {
        let source = Arc::new(FeedSource::new("orders", orders_schema()));
        let feed = source.feed();
        let config = LocalConfig {
            workers,
            tick: Duration::from_millis(2),
        };
        let mut base = BaseNodes::new();
        base.add_source(source).expect("a new name");
        for dataflow in dataflows {
            base.add_dataflow(dataflow).expect("a valid dataflow");
        }
        let cluster = LocalCluster::start(config, base).expect("the cluster starts");
        let regions = cluster
            .dictionaries()
            .get(REGIONS)
            .expect("the source has it");
        let mut client = Client::new(cluster.connect());
        client.wait_live();
        Self {
            cluster: Some(cluster),
            feed,
            regions,
            client,
        }
    }

    /// Writes the order `id`, or deletes it.
    pub fn push(&self, id: i64, order: Option<Order>) {
        let key = id.to_be_bytes();
        let Some((region, size)) = order else {
            self.feed.push(&key, None);
            return;
        };
        let mut w = RowWriter::new(3);
        w.int(id);
        match region {
            Some(region) => w.dict(self.regions.intern(region.as_bytes()).expect("an ID")),
            None => w.null(),
        }
        w.int(size);
        self.feed.push(&key, Some(w.finish()));
    }

    /// Opens another client session, and waits until it is live.
    pub fn connect(&self) -> Client {
        let cluster = self.cluster.as_ref().expect("the cluster runs");
        let mut client = Client::new(cluster.connect());
        client.wait_live();
        client
    }

    /// Stops the cluster, and checks that it stopped without an error.
    pub fn stop(mut self) {
        let cluster = self.cluster.take().expect("the cluster runs");
        drop(self);
        cluster.stop().expect("the cluster stops without an error");
    }
}

/// The rows that a client shows in one viewport.
#[derive(Debug, Default)]
pub struct Viewport {
    /// Each key with its row, as the text of each column.
    pub rows: BTreeMap<Vec<u8>, Vec<String>>,
    /// The parameter values, for a node with parameters.
    pub params: Option<Vec<Literal>>,
    /// True after the first snapshot.
    pub snapshot: bool,
}

impl Viewport {
    /// Returns the rows in key order.
    pub fn rows(&self) -> Vec<Vec<String>> {
        self.rows.values().cloned().collect()
    }
}

/// A client that applies each update to its viewports.
pub struct Client {
    inner: LocalClient,
    next_request: u64,
    pub viewports: BTreeMap<ViewportId, Viewport>,
    /// The time of the last update.
    pub time: Time,
}

impl Client {
    pub fn new(inner: LocalClient) -> Self {
        Self {
            inner,
            next_request: 0,
            viewports: BTreeMap::new(),
            time: 0,
        }
    }

    /// Returns true if the view server closed the session.
    pub fn is_closed(&self) -> bool {
        self.inner.events().is_disconnected()
    }

    /// Returns the next event, after it applies an update to the viewports.
    ///
    /// # Panics
    ///
    /// Panics if no event comes in time, or if a node fails.
    pub fn recv(&mut self) -> ClientEvent {
        let event = self
            .inner
            .events()
            .recv_timeout(TIMEOUT)
            .expect("an event comes in time");
        match &event {
            ClientEvent::Update { time, viewports } => {
                assert!(*time >= self.time, "the time of updates does not go back");
                self.time = *time;
                for update in viewports {
                    let viewport = self.viewports.entry(update.viewport).or_default();
                    if let Some(params) = &update.params {
                        viewport.params = Some(params.clone());
                    }
                    match &update.change {
                        Change::Snapshot(rows) => {
                            viewport.rows.clear();
                            viewport.snapshot = true;
                            insert(&mut viewport.rows, rows);
                        }
                        Change::Diff { remove, upsert } => {
                            for key in remove.iter() {
                                assert!(
                                    viewport.rows.remove(key).is_some(),
                                    "a removed key exists"
                                );
                            }
                            insert(&mut viewport.rows, upsert);
                        }
                    }
                }
            }
            ClientEvent::Failed { node, reason } => panic!("node {node} failed: {reason}"),
            _ => {}
        }
        event
    }

    /// Waits until the view server is live.
    pub fn wait_live(&mut self) {
        while !matches!(self.recv(), ClientEvent::Status { live: true }) {}
    }

    fn request(&mut self) -> u64 {
        self.next_request += 1;
        self.next_request
    }

    /// Defines a node from `plan`, and returns it with its schema.
    pub fn define(&mut self, plan: Plan) -> (NodeId, NodeSchema) {
        let request = self.request();
        self.send(ClientRequest::Define {
            request,
            plan,
            name: None,
        });
        loop {
            match self.recv() {
                ClientEvent::Defined {
                    request: r,
                    node,
                    schema,
                    ..
                } if r == request => return (node, schema),
                ClientEvent::Error {
                    request: Some(r),
                    message,
                    ..
                } if r == request => panic!("the define request failed: {message}"),
                _ => {}
            }
        }
    }

    /// Opens the viewport `viewport` on `node`.
    pub fn open(&mut self, viewport: u32, node: NodeId, params: &[(&str, Literal)]) {
        let viewport = ViewportId::new(viewport);
        self.viewports.insert(viewport, Viewport::default());
        self.send(ClientRequest::Open {
            viewport,
            node,
            params: named(params),
        });
    }

    /// Changes parameter values of the viewport `viewport`.
    pub fn set(&mut self, viewport: u32, params: &[(&str, Literal)]) {
        self.send(ClientRequest::Set {
            viewport: ViewportId::new(viewport),
            params: named(params),
        });
    }

    pub fn send(&self, request: ClientRequest) {
        self.inner.send(request).expect("the view server runs");
    }

    /// Returns the viewport `viewport`.
    pub fn viewport(&self, viewport: u32) -> &Viewport {
        &self.viewports[&ViewportId::new(viewport)]
    }

    /// Applies events until `done` is true. It calls `each` after each update.
    ///
    /// # Panics
    ///
    /// Panics if `done` is not true in time.
    pub fn until(&mut self, mut done: impl FnMut(&Self) -> bool, mut each: impl FnMut(&Self)) {
        let deadline = Instant::now() + TIMEOUT;
        while !done(self) {
            assert!(
                Instant::now() < deadline,
                "the client did not get the rows in time"
            );
            if matches!(self.recv(), ClientEvent::Update { .. }) {
                each(self);
            }
        }
    }
}

fn named(params: &[(&str, Literal)]) -> Vec<(String, Literal)> {
    params
        .iter()
        .map(|(name, value)| ((*name).to_owned(), value.clone()))
        .collect()
}

/// Adds `rows` from their Arrow form, as the text of each column.
fn insert(out: &mut BTreeMap<Vec<u8>, Vec<String>>, rows: &Rows) {
    let options = FormatOptions::default().with_null("null");
    let parts = rows.parts().expect("the rows encode");
    for batch in parts
        .iter()
        .flat_map(|part| StreamReader::try_new(&part[..], None).expect("an Arrow stream"))
    {
        let batch = batch.expect("a record batch");
        let keys = batch.column(0).as_binary::<i32>();
        let columns: Vec<ArrayFormatter<'_>> = batch.columns()[1..]
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).expect("a formatter"))
            .collect();
        for i in 0..batch.num_rows() {
            let row = columns.iter().map(|c| c.value(i).to_string()).collect();
            out.insert(keys.value(i).to_vec(), row);
        }
    }
}
