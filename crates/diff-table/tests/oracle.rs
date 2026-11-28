//! The oracle test. A client opens viewports on four views of the orders, and random ticks of
//! upserts and deletes change the orders. It runs on a local cluster, and on a cluster of two
//! worker groups on TCP.
//!
//! - The viewport on the orders must reach the orders that the test wrote, after each tick.
//! - After every update, every other viewport must hold the rows that plain Rust computes
//!   from the viewport on the orders in the same update. So the viewports of one client
//!   always show the same tick.

mod support;

use std::collections::BTreeMap;

use diff_table::data::DataType;
use diff_table::plan::{Literal, ParamDef, Plan, col, len, lit, param, source};
use proptest::prelude::*;
use support::{Client, Harness, Order};

const REGIONS: [Option<&str>; 4] = [Some("east"), Some("west"), Some("north"), None];

/// An upsert of one of eight orders, or a delete one time in five.
fn op() -> impl Strategy<Value = (i64, Option<Order>)> {
    let order = (0..REGIONS.len(), 0..20i64).prop_map(|(r, size)| (REGIONS[r], size));
    (0..8i64, proptest::option::weighted(0.8, order))
}

/// The rows of the orders, as the client shows them: `id`, `region`, and `size`.
type Text = Vec<Vec<String>>;

fn order_rows(orders: &BTreeMap<i64, Order>) -> Text {
    orders
        .iter()
        .map(|(id, (region, size))| {
            vec![
                id.to_string(),
                region.unwrap_or("null").to_owned(),
                size.to_string(),
            ]
        })
        .collect()
}

fn size(row: &[String]) -> i64 {
    row[2].parse().expect("an integer")
}

/// Checks the viewports that have a snapshot against viewport 0, the orders.
fn check(c: &Client) {
    let orders = c.viewport(0);
    if !orders.snapshot {
        return;
    }
    let orders = orders.rows();

    let by_region = c.viewport(1);
    if by_region.snapshot {
        let mut groups: BTreeMap<&str, (i64, i64)> = BTreeMap::new();
        for row in &orders {
            let group = groups.entry(row[1].as_str()).or_default();
            group.0 += 1;
            group.1 += size(row);
        }
        let want: Text = groups
            .iter()
            .map(|(region, (n, total))| {
                vec![(*region).to_owned(), n.to_string(), total.to_string()]
            })
            .collect();
        let mut got = by_region.rows();
        got.sort();
        assert_eq!(got, want, "by_region at time {}", c.time);
    }

    let top = c.viewport(2);
    if top.snapshot {
        let mut want = orders.clone();
        // The largest sizes first, and the lowest IDs first for equal sizes.
        want.sort_by_key(|row| (-size(row), row[0].parse::<i64>().expect("an integer")));
        want.truncate(3);
        assert_eq!(top.rows(), want, "top at time {}", c.time);
    }

    let big = c.viewport(3);
    if big.snapshot {
        let Some([Literal::Int(min)]) = big.params.as_deref() else {
            panic!("the viewport on a node with parameters has their values");
        };
        let want: Text = orders.iter().filter(|r| size(r) >= *min).cloned().collect();
        assert_eq!(big.rows(), want, "big with min {min} at time {}", c.time);
    }
}

fn run(mut h: Harness, ticks: &[Vec<(i64, Option<Order>)>]) {
    let views = [
        Plan::new("orders", source("orders")),
        Plan::new(
            "by_region",
            source("orders")
                .group_by([col("region")])
                .agg([len().alias("n"), col("size").sum().alias("total")]),
        ),
        Plan::new(
            "top",
            source("orders")
                .sort([col("size"), col("id")], &[true, false])
                .head(lit(3)),
        ),
        Plan::new(
            "big",
            source("orders").filter(col("size").gt_eq(param("min"))),
        )
        .with_param(ParamDef::new("min", DataType::Int64, 0)),
    ];
    for (viewport, plan) in (0..).zip(views) {
        let (node, _) = h.client.define(plan);
        let params: &[(&str, Literal)] = if viewport == 3 {
            &[("min", Literal::Int(5))]
        } else {
            &[]
        };
        h.client.open(viewport, node, params);
    }
    h.client
        .until(|c| c.viewports.values().all(|v| v.snapshot), check);

    let mut orders = BTreeMap::new();
    let mut min = 5;
    for (i, tick) in ticks.iter().enumerate() {
        for &(id, order) in tick {
            h.push(id, order);
            match order {
                Some(order) => orders.insert(id, order),
                None => orders.remove(&id),
            };
        }
        // Halfway, the viewport with a parameter moves.
        if i == ticks.len() / 2 {
            min = 10;
            h.client.set(3, &[("min", Literal::Int(min))]);
        }
        let want = order_rows(&orders);
        h.client.until(
            |c| {
                c.viewport(0).rows() == want
                    && c.viewport(3).params.as_deref() == Some(&[Literal::Int(min)])
            },
            check,
        );
    }
    h.stop();
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    #[test]
    fn every_update_agrees_with_the_orders(
        ticks in proptest::collection::vec(proptest::collection::vec(op(), 0..8), 1..8),
    ) {
        run(Harness::start(2), &ticks);
    }
}

proptest! {
    // Each case starts a cluster of many processes, so this test runs fewer cases.
    #![proptest_config(ProptestConfig::with_cases(4))]

    #[test]
    fn every_update_agrees_with_the_orders_on_tcp(
        ticks in proptest::collection::vec(proptest::collection::vec(op(), 0..8), 1..8),
    ) {
        run(Harness::tcp(2, 2), &ticks);
    }
}
