# Sources

Data enters a cluster through _source nodes_. diff-table doesn't ship a connector for any particular system, because what you need to read and how you read it belong to your application. Instead, we have two options:

- Push rows into a **feed** from our own code, such as a consumer of a message queue.
- Write a **source kind**, which reads the data itself on each worker.

Either way, the rest of the graph sees the same thing: a table whose rows change by key. Let's look at feeds first.

## Feeds

The simplest source is a _feed_: a source node whose rows come from our own code, pushed through a handle that works from any thread. We saw the whole flow in the [Quick Start](../start/quick-start.md). In short:

```rust
use std::sync::Arc;

use diff_table::compute::base::BaseNodes;
use diff_table::compute::source::FeedSource;
use diff_table::data::{Column, DataType, Field, RowWriter, Schema};

let schema = Schema::new(vec![Column::new(Field::new("size", DataType::Float64, false))])?;
let source = FeedSource::new("orders", schema);
let feed = source.feed();
let mut base = BaseNodes::new();
base.add_source(Arc::new(source))?;

let mut row = RowWriter::new(1);
row.float(2.5);
feed.push(b"o1", Some(row.finish())); // add or replace the row for "o1"
feed.push(b"o2", None); // delete "o2"
# Ok::<(), Box<dyn std::error::Error>>(())
```

We take the feed's handle before giving the source to `BaseNodes`, since the source moves into the cluster and the handle stays with us. Each `push` takes a key and a row in the [row format](../reference/types.md#the-row-format), or `None` to delete the key. To push many records at once, we can collect them in `Records` and call `Feed::append`, which takes each partition's lock once instead of once per record.

Behind the handle, a feed spreads keys across partitions by a hash of the key, and each worker reads its share of the partitions. Each partition holds a limited number of records, and when one is full, a push waits until its worker reads. That way a producer that's faster than the cluster slows down, rather than filling memory. We can change both numbers with `FeedConfig`:

| Setting | Default | Meaning |
|---|---|---|
| `partitions` | 16 | Partitions of the feed. With one, a single worker reads everything. |
| `capacity` | 65,536 | Records one partition holds before a push waits. |

> [!WARNING]
> A push to a full partition waits until a worker reads it. If the cluster isn't running, that's forever.

A feed also doesn't keep records after a worker reads them, which means it can't replay them. When a cluster restarts its timely computation (see [Faults](./faults.md)), the new tables only get the records pushed after that.

## Strings

String columns with few distinct values, such as a symbol or a category, take less memory with `Column::with_dictionary`, because each row then holds a small integer ID instead of the text. Our code then turns each string into its ID with `Dictionary::intern`, taking the dictionary from `LocalCluster::dictionaries` (or `WorkerGroup::dictionaries`), and writes the ID with `RowWriter::dict`. The demo's market does this for its symbols and exchanges.

Strings with many distinct values, such as IDs or notes, should stay plain `Column::new` columns, which store the text in the row. See [The Data Model](../concepts/data-model.md) for why.

## Data Patterns

diff-table handles a few shapes of data well:

**Updates by key.** Each record carries the full latest row for its key, like an order that goes from open to filled. Every source works this way today. It's called an _upsert source_, because each record either inserts or updates the row for its key: the source remembers the latest row for each key and turns each record into diffs against it. The table's size depends on the number of live keys, not the number of messages.

**Snapshot grids.** A table with a fixed shape, like the current totals for each category. Usually this is a view, a `group_by` over a table of updates. It can also come straight from a source that sends one key per cell or row. Either way, clients get diffs for only the rows that changed.

**Append-only history.** Records that are only ever added, like the readings of a device. There's no source kind for this yet. Append-only sources, with a retention policy that limits how much history a table keeps, are planned. Until then, we can keep a bounded history with an upsert source, for example with one key per device and minute.

## Source Kinds

When a feed isn't enough, for example because we want each worker to read its own partitions of a message queue, we can write a _source kind_. It implements `SourceFactory`, which gives the node's name and schema and builds a _source part_ on each worker. The part implements `Source`. On each tick, a worker calls `poll` to take the records that are ready, `commit` to send their changes at the tick's time, and later `compact` to let the arrangement forget old history. Most source kinds keep their rows with an `Upserter`, which turns records into diffs.

Every source kind has to keep these rules, which we call the _source contract_:

1. A record either replaces the row for a key or deletes the key.
2. All the records for one key reach the same worker, in the order they were made. A partitioned source can do this with one worker per partition.
3. `poll` takes whatever is ready and returns. It never waits for more data, because a tick can't end until every worker finishes it.

The `diff_table::compute::source` module docs have the details and an example.

## Built-in Dataflows

Plans can't express everything. When we need an operator they don't have, or logic that should ship with the application, we can write a _built-in dataflow_ in Rust with the operators of timely and differential dataflow. It runs as a node, and plans read it like any other.

Here's one that keeps the orders whose first column is at least 10:

```rust
use diff_table::compute::base::{BuildContext, BuiltinDataflow, BuiltinInput};
use diff_table::compute::differential_dataflow::operators::arrange::Arranged;
use diff_table::compute::timely::dataflow::Scope;
use diff_table::compute::trace::{Row, RowTrace, Time, arrange_rows};
use diff_table::data::{Layout, Schema};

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
            let size = layout.int(row, 0).unwrap_or(0);
            (size >= 10).then(|| (key.to_vec(), Row::clone(row)))
        });
        arrange_rows(big, "BigOrders")
    }
}
```

`inputs` names the base nodes the dataflow reads, and `schema` describes its output. Each worker calls `build` once, passing the arrangements of the inputs in the same order. Inside `build`, we call `flat_map_ref` to read each row of `orders` in place and keep the ones whose size is at least 10, and then `arrange_rows` to arrange the result by key so other nodes can read it. To use the dataflow, we add it with `BaseNodes::add_dataflow`, after the base nodes it reads.

> [!WARNING]
> A built-in dataflow is part of your application, like a source kind. If it panics, it stops its whole worker group. A view from a plan fails alone instead (see [Faults](./faults.md)).

## Base Nodes

Sources and built-in dataflows together are the _base nodes_ of a cluster, and we list them in `BaseNodes`. Every worker group builds them when it starts, before the coordinator has sent any commands, which means no command can tell a worker group what they are. That's why, in a cluster of many processes, every worker group has to list the same base nodes in the same order, and the coordinator refuses one whose list doesn't match.

Base nodes are always in the catalog under their own names, and they're never removed.
