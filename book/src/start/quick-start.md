# Quick Start

In this chapter, we'll build a small program that runs a cluster in one process, pushes a few orders into a table, and watches a live total for each symbol. Along the way, we'll meet feeds, plans, and viewports, which the rest of the book covers in more depth.

## Setup

First, we add [diff-table from crates.io](https://crates.io/crates/diff-table) to `Cargo.toml`:

```toml
[dependencies]
diff-table = "0.1"
```

The default features have everything a cluster needs. The `server` and `client` features add the client protocol over HTTP, which [Clients](../guide/clients.md) covers.

## A Table

Data enters a cluster through source nodes, and the simplest kind is a _feed_, which our own code pushes rows into. Let's make one called `orders`, with a symbol and a size for each order, and start a cluster that reads it:

```rust
use std::sync::Arc;

use diff_table::compute::base::BaseNodes;
use diff_table::compute::source::FeedSource;
use diff_table::data::{Column, DataType, Field, Schema};
use diff_table::{LocalCluster, LocalConfig};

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

We take `feed`, a handle that pushes rows from any thread, before the source moves into `BaseNodes`. Then `LocalCluster::start` runs every role of a cluster on its own thread in this process. With the default config, our cluster has one worker and ticks every 100 ms.

## Pushing Rows

Each push takes a key and a row, both as bytes. We'll use the order ID as the key, and write the row with a `RowWriter`, which takes the values in column order. Since we'll push more than once, let's wrap that in a closure:

```rust
# use diff_table::compute::source::FeedSource;
# use diff_table::data::{Column, DataType, Field, Schema};
use diff_table::data::RowWriter;

# let schema = Schema::new(vec![
#     Column::new(Field::new("symbol", DataType::String, false)),
#     Column::new(Field::new("size", DataType::Float64, false)),
# ])?;
# let feed = FeedSource::new("orders", schema).feed();
let mut row = RowWriter::new(2);
let mut push = |id: &str, symbol: &str, size: f64| {
    row.clear();
    row.bytes(symbol.as_bytes());
    row.float(size);
    feed.push(id.as_bytes(), Some(row.finish()));
};

push("o1", "AAPL", 100.0);
push("o2", "AAPL", 50.0);
push("o3", "MSFT", 20.0);
# Ok::<(), Box<dyn std::error::Error>>(())
```

A push for a key that already has a row replaces it, and pushing `None` instead of a row deletes the key.

> [!NOTE]
> A feed holds a limited number of rows. When it's full, `push` waits until the workers read more. See [Sources](../guide/sources.md).

## A View

Next, we need something to watch. A client describes the view it wants with a plan, built from functions in the style of Polars. Ours groups the orders by symbol and sums their sizes:

```rust
use diff_table::plan::{Plan, col, source};

let plan = Plan::new(
    "totals",
    source("orders")
        .group_by([col("symbol")])
        .agg([col("size").sum().alias("total")]),
);
```

To ask for the view, we connect a client and send the plan in a `Define` request. The answer doesn't come back from `send`. It arrives later as a `Defined` event with the new node and its schema, so we read events until we find it. Then we open a _viewport_ on the node, which starts the rows flowing:

```rust
# use std::sync::Arc;
# use diff_table::compute::base::BaseNodes;
# use diff_table::compute::source::FeedSource;
# use diff_table::data::{Column, DataType, Field, Schema};
# use diff_table::plan::{Plan, col, source};
# use diff_table::{LocalCluster, LocalConfig};
use diff_table::view::{ClientEvent, ClientRequest, ViewportId};

# let schema = Schema::new(vec![
#     Column::new(Field::new("symbol", DataType::String, false)),
#     Column::new(Field::new("size", DataType::Float64, false)),
# ])?;
# let orders = FeedSource::new("orders", schema);
# let feed = orders.feed();
# let mut base = BaseNodes::new();
# base.add_source(Arc::new(orders))?;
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

The viewport first gets a snapshot of all its rows, and then a diff for each tick that changes them. So our client keeps its own copy of the rows, by key, and applies each change to it. Here's a function that does that:

```rust
use std::collections::BTreeMap;

use diff_table::data::Layout;
use diff_table::view::Change;

/// Our copy of the view: the key of each row, with its symbol and total.
type Totals = BTreeMap<Vec<u8>, (String, f64)>;

fn apply(totals: &mut Totals, layout: &Layout, change: &Change) {
    let upsert = match change {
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
        let symbol = String::from_utf8_lossy(layout.bytes(row, 0).unwrap()).into_owned();
        let total = layout.float(row, 1).unwrap();
        totals.insert(key.to_vec(), (symbol, total));
    }
}
```

A `Change::Snapshot` replaces every row, while a `Change::Diff` removes some keys and then adds or replaces some rows. The `Layout` reads the values out of each row: column 0 is the symbol, as bytes, and column 1 is the total.

Now we can read `Update` events and apply each one. Once both symbols have totals, we change order `o3`, and we stop when the total of `MSFT` follows:

```rust
# use std::collections::BTreeMap;
# use std::sync::Arc;
# use diff_table::compute::base::BaseNodes;
# use diff_table::compute::source::FeedSource;
# use diff_table::data::{Column, DataType, Field, Layout, RowWriter, Schema};
# use diff_table::plan::{Plan, col, source};
# use diff_table::view::{Change, ClientEvent, ClientRequest, ViewportId};
# use diff_table::{LocalCluster, LocalConfig};
# type Totals = BTreeMap<Vec<u8>, (String, f64)>;
# fn apply(totals: &mut Totals, layout: &Layout, change: &Change) {
#     let upsert = match change {
#         Change::Snapshot(rows) => {
#             totals.clear();
#             rows
#         }
#         Change::Diff { remove, upsert } => {
#             for key in remove.iter() {
#                 totals.remove(key);
#             }
#             upsert
#         }
#     };
#     for (key, row) in upsert.iter() {
#         let symbol = String::from_utf8_lossy(layout.bytes(row, 0).unwrap()).into_owned();
#         let total = layout.float(row, 1).unwrap();
#         totals.insert(key.to_vec(), (symbol, total));
#     }
# }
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
#     source("orders").group_by([col("symbol")]).agg([col("size").sum().alias("total")]),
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
let layout = Layout::new(schema.columns.encodings());
let mut totals = Totals::new();
let mut changed = false;

for event in client.events().iter() {
    let ClientEvent::Update { viewports, .. } = event else { continue };
    for update in &viewports {
        apply(&mut totals, &layout, &update.change);
    }
    println!("{:?}", totals.values().collect::<Vec<_>>());

    let msft = totals.values().find(|(symbol, _)| symbol == "MSFT");
    if msft.is_some_and(|(_, total)| *total == 35.0) {
        break;
    }
    if totals.len() == 2 && !changed {
        push("o3", "MSFT", 35.0);
        changed = true;
    }
}
# drop(client);
# cluster.stop()?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

When it runs, the program prints the totals after each update:

```text
[("AAPL", 150.0), ("MSFT", 20.0)]
[("AAPL", 150.0), ("MSFT", 35.0)]
```

Depending on timing, you might also see an empty or partial list first, if the snapshot arrives before the workers have read every order.

Notice that our second change reaches the client as a diff that replaces only the row for `MSFT`. The row for `AAPL` didn't change, so the view server doesn't send it again.

## Next Steps

From here, you can go in a few directions:

- [The Demo](./demo.md) runs a bigger example: a simulated options market with a terminal dashboard.
- [Views](../guide/views.md) covers what a plan can do.
- [Clients](../guide/clients.md) covers clients in other languages, which use the same requests over HTTP.
