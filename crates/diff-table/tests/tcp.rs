//! A cluster of two worker groups and a view server on loopback TCP.

mod support;

use diff_table::plan::{Plan, col, len, source};
use diff_table::view::ClientEvent;
use support::Harness;

fn text(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.iter().map(|s| (*s).to_owned()).collect())
        .collect()
}

#[test]
fn a_client_sees_the_rows_of_every_worker_group() {
    let mut h = Harness::tcp(2, 2);
    for id in 0..20 {
        h.push(
            id,
            Some((Some(if id % 2 == 0 { "east" } else { "west" }), id)),
        );
    }
    let (orders, _) = h.client.define(Plan::new("orders", source("orders")));
    let (by_region, _) = h.client.define(Plan::new(
        "by_region",
        source("orders")
            .group_by([col("region")])
            .agg([len().alias("n"), col("size").sum().alias("total")]),
    ));
    h.client.open(0, orders, &[]);
    h.client.open(1, by_region, &[]);
    h.client.until(|c| c.viewport(0).rows().len() == 20, |_| {});
    // The groups need the rows of both worker groups, so they cross the TCP links of timely.
    let want = text(&[&["east", "10", "90"], &["west", "10", "100"]]);
    h.client.until(
        |c| {
            let mut groups = c.viewport(1).rows();
            groups.sort();
            groups == want
        },
        |_| {},
    );
    h.stop();
}

#[test]
fn a_lost_worker_group_starts_a_new_generation() {
    let mut h = Harness::tcp(2, 1);
    for id in 0..10 {
        h.push(id, Some((None, id)));
    }
    let (orders, _) = h.client.define(Plan::new("orders", source("orders")));
    h.client.open(0, orders, &[]);
    h.client.until(|c| c.viewport(0).rows().len() == 10, |_| {});

    h.stop_group(1);
    while !matches!(h.client.recv(), ClientEvent::Status { live: false }) {}
    h.start_group(1);
    h.client.wait_live();

    // The view server defines its nodes again in the new generation, and the viewport gets a
    // new snapshot. A feed does not replay what its workers read, so the new generation has
    // only the orders that come after it starts.
    for id in 20..23 {
        h.push(id, Some((None, id)));
    }
    let want: Vec<Vec<String>> = (20..23)
        .map(|id| vec![id.to_string(), "null".to_owned(), id.to_string()])
        .collect();
    h.client.until(|c| c.viewport(0).rows() == want, |_| {});
    h.stop();
}
