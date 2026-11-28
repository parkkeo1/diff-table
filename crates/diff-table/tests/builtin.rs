//! A built-in dataflow is a node like any other: clients find it in the catalog, read it by
//! its name, and define views on it.

mod support;

use std::sync::Arc;

use diff_table::compute::base::{BuildContext, BuiltinDataflow, BuiltinInput};
use diff_table::compute::differential_dataflow::operators::arrange::Arranged;
use diff_table::compute::timely::dataflow::Scope;
use diff_table::compute::trace::{Row, RowTrace, Time, arrange_rows};
use diff_table::data::{Layout, Schema};
use diff_table::plan::{Plan, col, len, source};
use diff_table::view::{ClientEvent, ClientRequest};
use support::{Harness, orders_schema};

/// The orders of size 10 or more, written with differential operators.
struct BigOrders {
    inputs: Vec<String>,
    schema: Schema,
}

impl BuiltinDataflow for BigOrders {
    fn name(&self) -> &str {
        "big_orders"
    }

    fn inputs(&self) -> &[String] {
        &self.inputs
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn build<'scope>(
        &self,
        _scope: Scope<'scope, Time>,
        mut inputs: Vec<BuiltinInput<'scope>>,
        _context: &BuildContext<'_>,
    ) -> Arranged<'scope, RowTrace> {
        let orders = inputs.remove(0);
        let layout = Layout::new(orders.schema.encodings());
        let big = orders.arranged.flat_map_ref(move |key: &[u8], row: &Row| {
            let size = layout.int(row, 2).expect("every order has a size");
            (size >= 10).then(|| (key.to_vec(), Row::clone(row)))
        });
        arrange_rows(big, "BigOrders")
    }
}

fn text(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.iter().map(|s| (*s).to_owned()).collect())
        .collect()
}

#[test]
fn clients_read_a_built_in_dataflow_like_any_node() {
    let big = Arc::new(BigOrders {
        inputs: vec!["orders".into()],
        schema: orders_schema(),
    });
    let mut h = Harness::with_dataflows(2, vec![big]);
    h.push(1, Some((Some("east"), 5)));
    h.push(2, Some((Some("east"), 12)));
    h.push(3, Some((Some("west"), 30)));

    h.client.send(ClientRequest::List { request: 100 });
    let names = loop {
        if let ClientEvent::Catalog { nodes, .. } = h.client.recv() {
            break nodes.into_iter().map(|n| n.name).collect::<Vec<_>>();
        }
    };
    assert_eq!(names, ["big_orders", "orders"]);

    let (big, _) = h.client.define(Plan::new("big", source("big_orders")));
    let (by_region, _) = h.client.define(Plan::new(
        "big_by_region",
        source("big_orders")
            .group_by([col("region")])
            .agg([len().alias("n")]),
    ));
    h.client.open(0, big, &[]);
    h.client.open(1, by_region, &[]);
    let want = text(&[&["2", "east", "12"], &["3", "west", "30"]]);
    h.client.until(|c| c.viewport(0).rows() == want, |_| {});

    h.push(3, Some((Some("west"), 2)));
    h.push(4, Some((Some("east"), 10)));
    let want = text(&[&["2", "east", "12"], &["4", "east", "10"]]);
    h.client.until(
        |c| c.viewport(0).rows() == want && c.viewport(1).rows() == text(&[&["east", "2"]]),
        |_| {},
    );
    h.stop();
}
