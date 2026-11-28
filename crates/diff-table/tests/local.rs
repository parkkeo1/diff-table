//! A client of a local cluster gets a snapshot, and then the changes of each tick.

mod support;

use std::thread;
use std::time::{Duration, Instant};

use diff_table::plan::{Plan, col, len, source};
use support::Harness;

fn text(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.iter().map(|s| (*s).to_owned()).collect())
        .collect()
}

#[test]
fn a_client_sees_a_snapshot_and_then_each_change() {
    let mut h = Harness::start(2);
    h.push(1, Some((Some("east"), 5)));
    h.push(2, Some((None, 7)));
    let (orders, _) = h.client.define(Plan::new("orders", source("orders")));
    let (by_region, schema) = h.client.define(Plan::new(
        "by_region",
        source("orders")
            .group_by([col("region")])
            .agg([len().alias("n"), col("size").sum().alias("total")]),
    ));
    assert!(!schema.bound);
    h.client.open(0, orders, &[]);
    h.client.open(1, by_region, &[]);
    let want = text(&[&["1", "east", "5"], &["2", "null", "7"]]);
    h.client.until(|c| c.viewport(0).rows() == want, |_| {});

    h.push(1, None);
    h.push(3, Some((Some("west"), 2)));
    let want = text(&[&["2", "null", "7"], &["3", "west", "2"]]);
    h.client.until(|c| c.viewport(0).rows() == want, |_| {});
    let mut groups = h.client.viewport(1).rows();
    groups.sort();
    assert_eq!(groups, text(&[&["null", "1", "7"], &["west", "1", "2"]]));
    h.stop();
}

#[test]
fn a_client_that_stops_reading_loses_its_session() {
    let mut h = Harness::start(1);
    let mut slow = h.connect();
    let (orders, _) = slow.define(Plan::new("orders", source("orders")));
    slow.open(0, orders, &[]);
    // Each tick with a new order sends the slow client one update, which it never reads.
    let start = Instant::now();
    let mut n = 0;
    while !slow.is_closed() {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the client keeps its session"
        );
        h.push(n, Some((None, 1)));
        n += 1;
        thread::sleep(Duration::from_millis(3));
    }

    // The other client keeps its session.
    let (orders, _) = h.client.define(Plan::new("orders", source("orders")));
    h.client.open(0, orders, &[]);
    let want = usize::try_from(n).expect("a small number");
    h.client
        .until(|c| c.viewport(0).rows().len() == want, |_| {});
    h.stop();
}
