//! A worker group of two workers, with a test thread in the roles of the coordinator and a
//! view server.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use diff_table_data::{
    Column, DataType, Dictionaries, Dictionary, DictionaryId, Field, Layout, RowWriter, Schema,
};
use diff_table_link::{
    Command, Dataflow, ExportId, ExportScope, Generation, NodeId, OutboxConfig, Report, RowHello,
    RowMessage, SessionId, channel,
};
use diff_table_plan::{Plan, col, lit, source};

use super::*;
use crate::source::{Feed, FeedSource};
use crate::{Numbered, RowSenderConfig};

const REGIONS: DictionaryId = DictionaryId::new(0);
const WAIT: Duration = Duration::from_secs(10);

fn schema() -> Schema {
    Schema::new(vec![
        Column::new(Field::new("id", DataType::Int64, false)),
        Column::with_dictionary(Field::new("region", DataType::String, true), REGIONS),
    ])
    .expect("distinct names")
}

/// The view server's copy of the rows of one node.
#[derive(Default)]
struct Rows {
    /// The text of each dictionary ID that came on the link.
    strings: BTreeMap<u32, String>,
    /// The changes that wait for progress.
    pending: Vec<(Vec<u8>, Vec<u8>, u64, i64)>,
    /// The count of each key and row before the progress.
    rows: BTreeMap<(Vec<u8>, Vec<u8>), i64>,
    upto: u64,
}

impl Rows {
    /// Applies messages from `link` until the rows at a progress are `want`.
    fn read_until(&mut self, link: &channel::RowClient, want: &[(i64, &str)]) {
        loop {
            match link
                .receiver()
                .recv_timeout(WAIT)
                .expect("the worker group sends")
            {
                RowMessage::Strings {
                    dictionary,
                    entries,
                } => {
                    assert_eq!(dictionary, REGIONS);
                    for (id, text) in entries {
                        let text = String::from_utf8(text.to_vec()).expect("UTF-8");
                        assert!(
                            self.strings.insert(id, text).is_none(),
                            "a string comes once"
                        );
                    }
                }
                RowMessage::Rows { batch, .. } => {
                    for (key, row, time, diff) in batch.iter() {
                        assert!(time >= self.upto, "a change comes before its progress");
                        self.pending.push((key.to_vec(), row.to_vec(), time, diff));
                    }
                }
                RowMessage::Progress { upto, .. } => {
                    assert!(upto > self.upto, "progress moves forward");
                    self.upto = upto;
                    let (done, wait) = std::mem::take(&mut self.pending)
                        .into_iter()
                        .partition(|c| c.2 < upto);
                    self.pending = wait;
                    for (key, row, _, diff) in done {
                        *self.rows.entry((key, row)).or_default() += diff;
                    }
                    self.rows.retain(|_, n| *n != 0);
                    if self.show() == want {
                        return;
                    }
                }
            }
        }
    }

    /// The rows as `(id, region)`.
    fn show(&self) -> Vec<(i64, &str)> {
        let layout = Layout::new(schema().encodings());
        self.rows
            .iter()
            .map(|((_, row), n)| {
                assert_eq!(*n, 1, "each row is in the node once");
                let id = layout.int(row, 0).expect("an id");
                let region = layout.dict(row, 1).expect("a region");
                (id, self.strings[&region].as_str())
            })
            .collect()
    }
}

/// Waits for `count` reports that `pick` accepts.
fn wait_for(
    reports: &flume::Receiver<Report>,
    count: usize,
    mut pick: impl FnMut(&Report) -> bool,
) {
    let mut got = 0;
    while got < count {
        let report = reports.recv_timeout(WAIT).expect("the workers report");
        if pick(&report) {
            got += 1;
        }
    }
}

/// A worker group of two workers with one feed source, `orders`, as node 0.
struct Group {
    dicts: Arc<Dictionaries>,
    feed: Feed,
    rows: Option<Arc<RowSender>>,
    commands: flume::Sender<Numbered>,
    reports: flume::Receiver<Report>,
    stop: Arc<StopSignal>,
    guards: Option<timely::communication::WorkerGuards<Result<(), SourceError>>>,
    next: u64,
}

impl Group {
    fn start() -> Self {
        let dicts = Arc::new(Dictionaries::new());
        dicts.get_or_insert_with(REGIONS, || Dictionary::new(REGIONS));
        let feed_source = Arc::new(FeedSource::new("orders", schema()));
        let feed = feed_source.feed();
        let rows = Arc::new(
            RowSender::spawn(
                RowSenderConfig {
                    generation: Generation::new(1),
                    workers: 0..2,
                    outbox: OutboxConfig::default(),
                },
                Arc::clone(&dicts),
            )
            .expect("the thread starts"),
        );
        let (commands, commands_rx) = flume::unbounded();
        let (reports_tx, reports) = flume::unbounded();
        let link = Mutex::new(Some(CommandLink {
            commands: commands_rx,
            reports: reports_tx,
        }));
        let stop = Arc::new(StopSignal::new());
        let (worker_stop, worker_rows, worker_dicts) =
            (Arc::clone(&stop), Arc::clone(&rows), Arc::clone(&dicts));
        let guards = timely::execute(timely::Config::process(2), move |worker| {
            let link = (worker.index() == 0).then(|| {
                link.lock()
                    .expect("no worker panics while it holds the lock")
                    .take()
                    .expect("only worker 0 takes the link")
            });
            let mut host = NodeHost::new(worker, link, Arc::clone(&worker_dicts), &worker_rows);
            host.add_source(worker, NodeId::new(0), &*feed_source);
            host.run(worker, &worker_stop, Duration::from_millis(2))
        })
        .expect("the workers start");
        Self {
            dicts,
            feed,
            rows: Some(rows),
            commands,
            reports,
            stop,
            guards: Some(guards),
            next: 0,
        }
    }

    /// Pushes the order `id` in `region`, or deletes it.
    fn push(&self, id: i64, region: Option<&str>) {
        let key = id.to_be_bytes();
        match region {
            Some(region) => {
                let regions = self.dicts.get(REGIONS).expect("the group adds it");
                let mut w = RowWriter::new(2);
                w.int(id);
                w.dict(regions.intern(region.as_bytes()).expect("local"));
                self.feed.push(&key, Some(w.finish()));
            }
            None => self.feed.push(&key, None),
        }
    }

    fn command(&mut self, command: Command) {
        self.commands
            .send((self.next, command))
            .expect("worker 0 runs");
        self.next += 1;
    }

    /// Builds the view node `node` from `root`, over the orders.
    fn build(&mut self, node: NodeId, root: diff_table_plan::Table) {
        self.command(Command::Build {
            node,
            plan: Arc::new(Plan::new("v", root)),
            inputs: vec![("orders".into(), NodeId::new(0))],
        });
        wait_for(
            &self.reports,
            2,
            |r| matches!(r, Report::NodeBuilt { node: n, result, .. } if *n == node && result.is_ok()),
        );
    }

    fn stop(mut self) {
        self.stop.stop();
        let guards = self.guards.take().expect("the group runs");
        for result in guards.join() {
            result.expect("no worker panics").expect("no source fails");
        }
        let rows = self.rows.take().expect("the group runs");
        Arc::try_unwrap(rows).expect("the workers are gone").join();
    }
}

/// Stops the workers if a test fails before it stops them.
impl Drop for Group {
    fn drop(&mut self) {
        self.stop.stop();
    }
}

#[test]
fn a_worker_group_builds_a_view_and_exports_its_rows_to_a_session() {
    let mut group = Group::start();
    let (view_server, worker_group) = channel::bounded::<RowHello, RowMessage>(8);
    let session = SessionId::new(1);
    group.rows.as_ref().expect("the group runs").attach(
        RowHello {
            session,
            generation: Generation::new(1),
        },
        worker_group,
    );
    group.push(1, Some("east"));
    group.push(2, Some("west"));
    group.push(3, Some("west"));
    let node = NodeId::new(1);
    group.build(
        node,
        source("orders")
            .filter(col("id").gt(lit(1)))
            .select([col("id"), col("region")]),
    );
    group.command(Command::Export {
        export: ExportId::new(1),
        node,
        session,
        scope: ExportScope::All,
    });
    wait_for(&group.reports, 2, |r| match r {
        Report::ExportBuilt { result, .. } => {
            assert_eq!(result, &Ok(()));
            true
        }
        _ => false,
    });

    let mut copy = Rows::default();
    copy.read_until(&view_server, &[(2, "west"), (3, "west")]);

    // The changes of later ticks come, with the strings of new IDs first.
    group.push(2, None);
    group.push(4, Some("north"));
    copy.read_until(&view_server, &[(3, "west"), (4, "north")]);

    group.command(Command::Drop(Dataflow::Export(ExportId::new(1))));
    group.stop();
}

#[test]
fn a_view_that_panics_on_a_row_fails_alone() {
    let mut group = Group::start();
    let (filter, select, same) = (NodeId::new(1), NodeId::new(2), NodeId::new(3));
    group.build(filter, source("orders").filter(col("id").gt(lit(1))));
    group.build(select, source("orders").select([col("region")]));
    // This view shares the arrangement of the source, and it reads no row.
    group.build(same, source("orders"));
    // A source kind with a bug sends a row that does not match its schema.
    group.feed.push(&9_i64.to_be_bytes(), Some(&[0xff, 0xff]));
    let mut failed = Vec::new();
    wait_for(&group.reports, 2, |r| match r {
        Report::Failed { node, reason, .. } => {
            assert!(!reason.is_empty());
            failed.push(*node);
            true
        }
        _ => false,
    });
    failed.sort();
    assert_eq!(failed, [filter, select]);
    // The workers go on with their ticks, and no other view fails.
    wait_for(&group.reports, 4, |r| {
        assert!(!matches!(r, Report::Failed { node, .. } if *node == same));
        matches!(r, Report::Done { .. })
    });
    group.stop();
}

#[test]
fn a_worker_refuses_a_view_that_reads_a_node_with_parameters() {
    let mut group = Group::start();
    let (bound, reader) = (NodeId::new(1), NodeId::new(2));
    let plan = Plan::new(
        "bound",
        source("orders").filter(col("id").gt(diff_table_plan::param("min"))),
    )
    .with_param(diff_table_plan::ParamDef::new(
        "min",
        diff_table_data::DataType::Int64,
        0,
    ));
    group.command(Command::Build {
        node: bound,
        plan: Arc::new(plan),
        inputs: vec![("orders".into(), NodeId::new(0))],
    });
    wait_for(
        &group.reports,
        2,
        |r| matches!(r, Report::NodeBuilt { node, result, .. } if *node == bound && result.is_ok()),
    );
    // The coordinator refuses this plan once it knows the schema of `bound`. A build that it
    // sends before then reaches the workers, and they refuse it.
    group.command(Command::Build {
        node: reader,
        plan: Arc::new(Plan::new("reader", source("bound"))),
        inputs: vec![("bound".into(), bound)],
    });
    wait_for(&group.reports, 2, |r| match r {
        Report::NodeBuilt { node, result, .. } if *node == reader => {
            let err = result.as_ref().expect_err("the workers refuse the plan");
            assert!(err.contains("bound"), "the error names the input: {err}");
            true
        }
        _ => false,
    });
    group.stop();
}
