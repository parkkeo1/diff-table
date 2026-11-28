use std::sync::Mutex;
use std::time::Duration;

use diff_table_data::{Column, DataType, Field};
use timely::dataflow::ProbeHandle;
use timely::dataflow::operators::Probe;

use super::*;
use crate::trace::contents;

fn schema() -> Schema {
    Schema::new(vec![Column::new(Field::new("v", DataType::String, false))]).expect("one column")
}

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("not zero")
}

/// Builds the part of `source` on this worker, and ticks it until `done` holds for its
/// counts. Returns the rows of its arrangement.
fn run_part(
    worker: &mut timely::worker::Worker,
    source: &FeedSource,
    mut done: impl FnMut(&SourceStats) -> bool,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let probe = ProbeHandle::new();
    let dictionaries = Arc::default();
    let context = BuildContext::new(worker.index(), worker.peers(), &dictionaries);
    let (mut part, mut trace) = worker.dataflow::<Time, _, _>(|scope| {
        let built = source.build(scope, &context);
        built.arranged.stream.probe_with(&probe);
        (built.source, built.arranged.trace)
    });
    let mut time = 0;
    while !done(&part.stats()) {
        part.poll().expect("a feed does not fail");
        part.commit(time);
        worker.step_while(|| probe.less_than(&(time + 1)));
        part.compact(time);
        time += 1;
    }
    let rows = contents(&mut trace)
        .into_iter()
        .map(|(k, r, _)| (k, r))
        .collect();
    part.close();
    rows
}

#[test]
fn the_records_of_a_key_reach_one_worker_in_order() {
    let source = Arc::new(FeedSource::with_config(
        "rows",
        schema(),
        FeedConfig::default().with_partitions(nz(5)),
    ));
    let feed = source.feed();
    let keys: Vec<Vec<u8>> = (0..100).map(|i| format!("k{i}").into_bytes()).collect();
    let mut records = Records::new();
    for k in &keys {
        records.push(k, Some(b"v1"));
    }
    for k in &keys {
        records.push(k, Some(b"v2"));
    }
    // Delete every 10th key, and then write a third version of every 20th key.
    for k in keys.iter().step_by(10) {
        records.push(k, None);
    }
    feed.append(&mut records);
    assert!(records.is_empty());
    for k in keys.iter().step_by(20) {
        feed.push(k, Some(b"v3"));
    }

    let rows = Arc::new(Mutex::new(Vec::new()));
    let (s, r) = (Arc::clone(&source), Arc::clone(&rows));
    timely::execute(timely::Config::process(2), move |worker| {
        let (index, peers) = (worker.index(), worker.peers());
        let mine = run_part(worker, &s, |stats| stats.caught_up);
        for (key, _) in &mine {
            assert_eq!(
                feed.partition_of(key) % peers,
                index,
                "the worker of the key"
            );
        }
        r.lock().expect("lock").extend(mine);
    })
    .expect("the workers run");

    let mut rows = rows.lock().expect("lock").clone();
    rows.sort();
    let mut want: Vec<(Vec<u8>, Vec<u8>)> = (0..100)
        .filter_map(|i| {
            let v: &[u8] = match i {
                i if i % 20 == 0 => b"v3",
                i if i % 10 == 0 => return None,
                _ => b"v2",
            };
            Some((format!("k{i}").into_bytes(), v.to_vec()))
        })
        .collect();
    want.sort();
    assert_eq!(rows, want);
}

#[test]
fn a_part_catches_up_on_the_records_from_before_it_started() {
    let source = FeedSource::new("rows", schema());
    let feed = source.feed();
    for i in 0..3u8 {
        feed.push(&[i], Some(&[i]));
    }
    timely::execute_directly(move |worker| {
        let rows = run_part(worker, &source, |stats| {
            assert!(
                stats.records > 0 || !stats.caught_up,
                "a part with records to read is not caught up at the start"
            );
            stats.caught_up
        });
        assert_eq!(rows.len(), 3);
        assert_eq!(feed.pushed(), 3);
    });
}

#[test]
fn a_full_partition_makes_push_wait_until_its_worker_reads() {
    let source = FeedSource::with_config(
        "rows",
        schema(),
        FeedConfig::default()
            .with_partitions(nz(1))
            .with_capacity(nz(2)),
    );
    let feed = source.feed();
    let pusher = {
        let feed = feed.clone();
        std::thread::spawn(move || {
            for i in 0..10u8 {
                feed.push(&[i], Some(&[i]));
            }
        })
    };
    // With no reader, the pusher stops at the capacity. A short sleep shows that it does not
    // go on, because there is no event to wait for when nothing happens.
    while feed.pending() < 2 {
        std::thread::yield_now();
    }
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!((feed.pending(), feed.pushed()), (2, 2));

    timely::execute_directly(move |worker| {
        let rows = run_part(worker, &source, |stats| stats.records == 10);
        assert_eq!(rows.len(), 10);
    });
    pusher.join().expect("the pusher ends");
}

#[test]
fn a_batch_larger_than_the_capacity_goes_into_an_empty_partition() {
    let source = FeedSource::with_config(
        "rows",
        schema(),
        FeedConfig::default()
            .with_partitions(nz(1))
            .with_capacity(nz(2)),
    );
    let feed = source.feed();
    let mut records = Records::new();
    for i in 0..5u8 {
        records.push(&[i], None);
    }
    feed.append(&mut records);
    assert_eq!(feed.pending(), 5);
}
