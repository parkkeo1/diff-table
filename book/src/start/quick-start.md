# Quick Start

In this chapter, we'll build a small program that runs a cluster in one process, pushes a few orders into a table, and watches a live total for each symbol. Along the way, we'll meet feeds, plans, and viewports, which the rest of the book covers in more depth.

## Setup

diff-table isn't on crates.io yet, so we add it as a git dependency:

```toml
[dependencies]
diff-table = { git = "https://github.com/parkkeo1/diff-table" }
```

The default features have everything a cluster needs. The `server` and `client` features add the client protocol over HTTP, which [Clients](../guide/clients.md) covers.

Everything we use comes from the `diff_table` crate. Here are the imports for the whole program:

```rust
use std::collections::BTreeMap;
use std::sync::Arc;

use diff_table::compute::base::BaseNodes;
use diff_table::compute::source::FeedSource;
use diff_table::data::{Column, DataType, Field, Layout, RowWriter, Schema, Value};
use diff_table::plan::{Plan, col, source};
use diff_table::view::{Change, ClientEvent, ClientRequest, ViewportId};
use diff_table::{LocalCluster, LocalConfig};
```

## A Table

Data enters a cluster through source nodes, and the simplest kind is a _feed_, which our own code pushes rows into. Let's make one called `orders`, with a symbol and a size for each order:

```rust
# use std::sync::Arc;
# use diff_table::compute::base::BaseNodes;
# use diff_table::compute::source::FeedSource;
# use diff_table::data::{Column, DataType, Field, Schema};
# use diff_table::{LocalCluster, LocalConfig};
let schema = Schema::new(vec![
    Column::new(Field::new("symbol", DataType::String, false)),
    Column::new(Field::new("size", DataType::Float64, false)),
])?;
let orders = FeedSource::new("orders", schema);
let feed = orders.feed();

let mut base = BaseNodes::new();
base.add_source(Arc::new(orders))?;
let cluster = LocalCluster::start(LocalConfig::default(), base)?;
# drop(feed);
# cluster.stop()?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

We take `feed`, a handle that pushes rows from any thread, before the source moves into `BaseNodes`. Then we call `LocalCluster::start`, which runs every role of a cluster on its own thread in this process. With the default config, our cluster has one worker and ticks every 100 ms.

## Pushing Rows

Now we can push some orders. Each push takes a key and a row, both as bytes. Here, we use the order ID as the key, and `RowWriter` writes the row's values in column order: the symbol, then the size. If we push a row for a key that already has one, the new row replaces it, and pushing `None` deletes the key.

```rust
# use diff_table::compute::source::FeedSource;
# use diff_table::data::{Column, DataType, Field, RowWriter, Schema};
# let schema = Schema::new(vec![
#     Column::new(Field::new("symbol", DataType::String, false)),
#     Column::new(Field::new("size", DataType::Float64, false)),
# ])?;
# let feed = FeedSource::new("orders", schema).feed();
let mut row = RowWriter::new(2);
for (id, symbol, size) in [("o1", "AAPL", 100.0), ("o2", "AAPL", 50.0), ("o3", "MSFT", 20.0)] {
    row.clear();
    row.bytes(symbol.as_bytes());
    row.float(size);
    feed.push(id.as_bytes(), Some(row.finish()));
}
# Ok::<(), Box<dyn std::error::Error>>(())
```

> [!NOTE]
> A feed holds a limited number of rows. When it's full, `push` waits until the workers read more. See [Sources](../guide/sources.md).

## A View

Next, we need something to watch. A client describes the view it wants with a plan, built from functions in the style of Polars. Ours groups the orders by symbol and sums their sizes:

```rust
# use diff_table::plan::{Plan, col, source};
let plan = Plan::new(
    "totals",
    source("orders")
        .group_by([col("symbol")])
        .agg([col("size").sum().alias("total")]),
);
```

To ask for the view, we connect a client and send the plan in a `Define` request. The answer doesn't come back from `send`. It arrives later as a `Defined` event with the new node and its schema, so we read events until we find it. Then we open a _viewport_ on the node, which is what starts the rows flowing:

```rust
# use std::sync::Arc;
# use diff_table::compute::base::BaseNodes;
# use diff_table::compute::source::FeedSource;
# use diff_table::data::{Column, DataType, Field, Schema};
# use diff_table::plan::{Plan, col, source};
# use diff_table::view::{ClientEvent, ClientRequest, ViewportId};
# use diff_table::{LocalCluster, LocalConfig};
# let schema = Schema::new(vec![
#     Column::new(Field::new("symbol", DataType::String, false)),
#     Column::new(Field::new("size", DataType::Float64, false)),
# ])?;
# let mut base = BaseNodes::new();
# base.add_source(Arc::new(FeedSource::new("orders", schema)))?;
# let cluster = LocalCluster::start(LocalConfig::default(), base)?;
# let plan = Plan::new(
#     "totals",
#     source("orders").group_by([col("symbol")]).agg([col("size").sum().alias("total")]),
# );
let client = cluster.connect();
client.send(ClientRequest::Define { request: 1, plan, name: None })?;
let (node, schema) = client
    .events()
    .iter()
    .find_map(|event| match event {
        ClientEvent::Defined { node, schema, .. } => Some((node, schema)),
        _ => None,
    })
    .expect("an answer");

client.send(ClientRequest::Open { viewport: ViewportId::new(1), node, params: vec![] })?;
# drop(schema);
# drop(client);
# cluster.stop()?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Reading Updates

The viewport first gets a snapshot of all its rows, and then a diff for each tick that changes them, so our client keeps its own copy of the rows and applies each change to it. The view is keyed by its group key, which means each symbol has one row.

Let's put the steps together. The program below waits until both symbols have totals, then changes order `o3` and waits for the total of `MSFT` to follow:

```rust
# use std::collections::BTreeMap;
# use std::sync::Arc;
# use diff_table::compute::base::BaseNodes;
# use diff_table::compute::source::FeedSource;
# use diff_table::data::{Column, DataType, Field, Layout, RowWriter, Schema, Value};
# use diff_table::plan::{Plan, col, source};
# use diff_table::view::{Change, ClientEvent, ClientRequest, ViewportId};
# use diff_table::{LocalCluster, LocalConfig};
# let schema = Schema::new(vec![
#     Column::new(Field::new("symbol", DataType::String, false)),
#     Column::new(Field::new("size", DataType::Float64, false)),
# ])?;
# let orders = FeedSource::new("orders", schema);
# let feed = orders.feed();
# let mut base = BaseNodes::new();
# base.add_source(Arc::new(orders))?;
# let cluster = LocalCluster::start(LocalConfig::default(), base)?;
# let mut row = RowWriter::new(2);
# let mut push = |id: &str, symbol: &str, size: f64| {
#     row.clear();
#     row.bytes(symbol.as_bytes());
#     row.float(size);
#     feed.push(id.as_bytes(), Some(row.finish()));
# };
# push("o1", "AAPL", 100.0);
# push("o2", "AAPL", 50.0);
# push("o3", "MSFT", 20.0);
# let plan = Plan::new(
#     "totals",
#     source("orders")
#         .group_by([col("symbol")])
#         .agg([col("size").sum().alias("total")]),
# );
# let client = cluster.connect();
# client.send(ClientRequest::Define { request: 1, plan, name: None })?;
# let (node, schema) = client
#     .events()
#     .iter()
#     .find_map(|event| match event {
#         ClientEvent::Defined { node, schema, .. } => Some((node, schema)),
#         _ => None,
#     })
#     .expect("an answer");
# client.send(ClientRequest::Open { viewport: ViewportId::new(1), node, params: vec![] })?;
// The client's copy of the view: symbol -> total.
let mut totals: BTreeMap<Vec<u8>, (String, f64)> = BTreeMap::new();
let layout = Layout::new(schema.columns.encodings());
let mut wait_for = |want: &[(&str, f64)]| {
    for event in client.events().iter() {
        let ClientEvent::Update { viewports, .. } = event else { continue };
        for update in viewports {
            let upsert = match &update.change {
                Change::Snapshot(rows) => {
                    totals.clear();
                    rows
                }
                Change::Diff { remove, upsert } => {
                    for key in remove.iter() {
                        totals.remove(key);
                    }
                    upsert
                }
            };
            for (key, row) in upsert.iter() {
                let values = layout.decode(row);
                let (Some(Value::Bytes(symbol)), Some(Value::Float(total))) =
                    (&values[0], &values[1])
                else {
                    unreachable!("the schema is (symbol, total)");
                };
                let symbol = String::from_utf8_lossy(symbol).into_owned();
                totals.insert(key.to_vec(), (symbol, *total));
            }
        }
        let now: Vec<(&str, f64)> = totals.values().map(|(s, t)| (s.as_str(), *t)).collect();
        println!("{now:?}");
        if now == want {
            return;
        }
    }
};

wait_for(&[("AAPL", 150.0), ("MSFT", 20.0)]);
push("o3", "MSFT", 35.0);
wait_for(&[("AAPL", 150.0), ("MSFT", 35.0)]);
# drop(client);
# cluster.stop()?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

In `wait_for`, we read `Update` events and apply each viewport's change to `totals`. A `Change::Snapshot` replaces everything, while a `Change::Diff` removes some keys and then adds or replaces some rows. We decode each row with a `Layout` built from the view's schema, which gives us the symbol as bytes and the total as a float.

When it runs, the program prints the totals after each update:

```text
[("AAPL", 150.0), ("MSFT", 20.0)]
[("AAPL", 150.0), ("MSFT", 35.0)]
```

Depending on timing, you might also see an empty list or a partial one first, if the snapshot arrives before the workers have read every order.

Notice that our second change reaches the client as a diff that replaces only the row for `MSFT`. The row for `AAPL` didn't change, so the view server doesn't send it again.

## Next Steps

From here, you can go in a few directions:

- [The Demo](./demo.md) runs a bigger example: a simulated options market with a terminal dashboard.
- [Views](../guide/views.md) covers what a plan can do.
- [Clients](../guide/clients.md) covers clients in other languages, which use the same requests over HTTP.
