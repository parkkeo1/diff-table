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
use crate::RowSenderConfig;
use crate::source::FeedSource;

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

/// Waits for a report from each of the two workers that `pick` accepts.
fn wait_for(reports: &flume::Receiver<Report>, mut pick: impl FnMut(&Report) -> bool) {
    let mut got = 0;
    while got < 2 {
        let report = reports.recv_timeout(WAIT).expect("the workers report");
        if pick(&report) {
            got += 1;
        }
    }
}

#[test]
fn a_worker_group_builds_a_view_and_exports_its_rows_to_a_session() {
    let dicts = Arc::new(Dictionaries::new());
    let regions = dicts.get_or_insert_with(REGIONS, || Dictionary::new(REGIONS));
    let feed_source = Arc::new(FeedSource::new("orders", schema()));
    let feed = feed_source.feed();
    let push = |id: i64, region: Option<&str>| {
        let key = id.to_be_bytes();
        match region {
            Some(region) => {
                let mut w = RowWriter::new(2);
                w.int(id);
                w.dict(regions.intern(region.as_bytes()).expect("local"));
                feed.push(&key, Some(w.finish()));
            }
            None => feed.push(&key, None),
        }
    };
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
    let (commands_tx, commands) = flume::unbounded();
    let (reports, reports_rx) = flume::unbounded();
    let link = Mutex::new(Some(ControlLink { commands, reports }));
    let stop = Arc::new(StopSignal::new());

    let worker_stop = Arc::clone(&stop);
    let worker_rows = Arc::clone(&rows);
    let worker_dicts = Arc::clone(&dicts);
    let worker_source = Arc::clone(&feed_source);
    let guards = timely::execute(timely::Config::process(2), move |worker| {
        let link = (worker.index() == 0).then(|| {
            link.lock()
                .expect("no worker panics while it holds the lock")
                .take()
                .expect("only worker 0 takes the link")
        });
        let mut host = NodeHost::new(worker, link, Arc::clone(&worker_dicts), &worker_rows);
        host.add_source(worker, NodeId::new(0), &*worker_source);
        host.run(worker, &worker_stop, Duration::from_millis(2))
    })
    .expect("the workers start");

    let (view_server, worker_group) = channel::bounded::<RowHello, RowMessage>(8);
    let session = SessionId::new(1);
    rows.attach(
        RowHello {
            session,
            generation: Generation::new(1),
        },
        worker_group,
    );
    push(1, Some("east"));
    push(2, Some("west"));
    push(3, Some("west"));

    let plan = Plan::new(
        "v",
        source("orders")
            .filter(col("id").gt(lit(1)))
            .select([col("id"), col("region")]),
    );
    let node = NodeId::new(1);
    commands_tx
        .send((
            0,
            Command::Build {
                node,
                plan: Arc::new(plan),
                inputs: vec![("orders".into(), NodeId::new(0))],
            },
        ))
        .expect("worker 0 runs");
    wait_for(
        &reports_rx,
        |r| matches!(r, Report::NodeBuilt { node: n, result, .. } if *n == node && result.is_ok()),
    );
    commands_tx
        .send((
            1,
            Command::Export {
                export: ExportId::new(1),
                node,
                session,
                scope: ExportScope::All,
            },
        ))
        .expect("worker 0 runs");
    wait_for(&reports_rx, |r| match r {
        Report::ExportBuilt { result, .. } => {
            assert_eq!(result, &Ok(()));
            true
        }
        _ => false,
    });

    let mut copy = Rows::default();
    copy.read_until(&view_server, &[(2, "west"), (3, "west")]);

    // The changes of later ticks come, with the strings of new IDs first.
    push(2, None);
    push(4, Some("north"));
    copy.read_until(&view_server, &[(3, "west"), (4, "north")]);

    commands_tx
        .send((2, Command::Drop(Dataflow::Export(ExportId::new(1)))))
        .expect("worker 0 runs");
    stop.stop();
    for result in guards.join() {
        result.expect("no worker panics").expect("no source fails");
    }
    Arc::try_unwrap(rows).expect("the workers are gone").join();
}
