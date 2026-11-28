# Views

Views are the tables that diff-table computes from other tables and keeps up to date as their inputs change. We describe each view with a _plan_, and a client asks for it with a `Define` request. In this chapter, we'll look at what a plan can say, and at how one view can serve many viewers who each want something slightly different.

## Plans

In Rust, we build a plan with functions in the style of [Polars], such as `source`, `col`, `filter`, and `group_by`. Clients in other languages send the same plan as protobuf messages (see [The Client Protocol](../reference/protocol.md)).

Let's start with an example. This plan finds the symbols with the largest total order size, and lets each viewer pick the smallest order that counts and how many symbols to show:

```rust
use diff_table::data::DataType;
use diff_table::plan::{ParamDef, Plan, col, param, source};

let view = Plan::new(
    "top_symbols",
    source("orders")
        .filter(col("size").gt_eq(param("min_size")))
        .group_by([col("symbol")])
        .agg([col("size").sum().alias("total")])
        .sort([col("total")], &[true])
        .head(param("limit")),
)
.with_param(ParamDef::new("min_size", DataType::Float64, 0.0))
.with_param(ParamDef::new("limit", DataType::Int64, 10));
# assert_eq!(view.params.len(), 2);
```

Our plan reads `orders`, keeps the orders whose `size` is at least the viewer's `min_size`, and adds up the sizes for each `symbol`. Then it sorts the totals from largest to smallest and keeps the first `limit` rows. The two `with_param` calls declare the parameters, each with a type and a default, which we'll come back to in [Parameters](#parameters).

When the coordinator gets a plan, it checks the plan against the catalog before any worker builds it. Every input and column has to exist, and every expression has to have a valid type. If we misspell `size` as `sise`, the client gets this event instead of an answer:

```text
Error { request: Some(1), viewport: None, message: "group_by.aggs[0]: unknown column \"sise\"" }
```

The message starts with the path to the bad part of the plan, here the first aggregation of the `group_by`. A plan that passes the check is compiled into differential dataflow operators on every worker.

## Operations

Plans can use these operations:

- **Projection:** `select`, `with_columns`, `drop`, and `rename`.
- **Filters:** `filter` keeps the rows that match a predicate.
- **Aggregation:** `group_by` then `agg`, with `sum`, `mean`, `count`, `min`, `max`, `first`, and `last`.
- **Sorting and pages:** `sort` or `sort_by`, then `slice` or `head`.
- **Lookup joins:** `join`, described below.

Expressions cover arithmetic, comparisons, logic, null handling, conditions, casts, and the parts of dates and times. The names follow Polars.

## Keys

Every row of a view has a key, and the plan decides what it is. A filter or a projection keeps the key of its input, because each output row comes from exactly one input row. A grouped view is keyed by its group keys, and a page is keyed by its sort key. Clients need the key because a diff names the rows it removes by key alone.

## Nulls

The checker works out exactly which columns can be null, and the schema of a view marks each nullable column. Wherever a rule about nulls or numbers comes up, diff-table follows Polars:

- Integer arithmetic wraps on overflow, in both `Int32` and `Int64`.
- An integer division or remainder by zero gives null.
- A cast that can lose its value, such as a float to an integer, gives null when the value doesn't fit.
- NaN equals NaN, and it sorts after every other float. -0.0 equals 0.0.

## Joins

Plans can join two tables, but only in one way so far. In a _lookup join_, each row of the first table looks up at most one row of the second, by that table's key. Here's how we'd give each order the quote of its contract:

```rust
use diff_table::plan::{JoinHow, source};

// Each order meets the quote of its contract, if there is one.
let priced = source("orders").join(source("quotes"), "contract", JoinHow::Left);
```

Here, we join on the `contract` column, so each order takes its contract and finds the row of `quotes` with that key. Because `quotes` has at most one row per key, the output has exactly one row per order and keeps the key of `orders`. `JoinHow::Left` keeps the orders that find no quote, with nulls in the columns from `quotes`, while `JoinHow::Inner` drops them. General joins, where a row can match many rows, aren't supported yet.

## Parameters

Two people looking at the same view often want different things from it: one cares about orders of 50 or more, another wants to see the top 20 symbols instead of 10. Rather than defining a separate view for each person, we can leave those values open as _parameters_, as we did with `min_size` and `limit` above. Each parameter has a name, a type, and a default, and it can be null only if its default is null.

A client sets parameters when it opens a viewport, and changes them later with `Set`. Let's open a viewport on our view and then show more symbols:

```rust
# use diff_table::LocalClient;
# use diff_table::plan::Literal;
# use diff_table::view::{ClientRequest, NodeId, ViewportId};
# fn run(client: &LocalClient, viewport: ViewportId, node: NodeId) -> Result<(), diff_table::Stopped> {
client.send(ClientRequest::Open {
    viewport,
    node,
    params: vec![("min_size".into(), Literal::Float(50.0))],
})?;
// Later, show more symbols in the same viewport.
client.send(ClientRequest::Set { viewport, params: vec![("limit".into(), Literal::Int(20))] })?;
# Ok(())
# }
```

We open the viewport with `min_size` set to 50 and `limit` left at its default of 10. The `Set` then changes `limit` to 20 and leaves `min_size` alone.

Note that the viewport doesn't go blank while the new rows are computed: it keeps its old rows until the new ones are ready, and then gets only the difference between the two.

Each distinct set of values is a _binding_ of the node. All the bindings of a node run in one dataflow and read the same input rows, so a thousand viewers with different values don't cost a thousand copies of the view, and viewers who pick the same values share one binding.

## Pages

Sorted views are often too long to send whole, so a plan can show a range of rows instead, called a _page_. If we give `slice` parameters, each viewer can scroll on their own:

```rust
use diff_table::data::DataType;
use diff_table::plan::{ParamDef, Plan, col, param, source};

let newest = Plan::new(
    "newest_orders",
    source("orders").sort([col("time")], &[true]).slice(param("offset"), param("len")),
)
.with_param(ParamDef::new("offset", DataType::Int64, 0))
.with_param(ParamDef::new("len", DataType::Int64, 500));
# assert_eq!(newest.params.len(), 2);
```

With these defaults, each viewer starts at the 500 newest orders and can move `offset` to scroll. The key of each row in a page is its sort key followed by the row's own key, which keeps it unique even when two rows sort the same. Because rows are keyed by where they sort rather than by their position, a new order at the top of the page changes it by one addition and one removal, not by shifting every row down.

## Publishing

So far, each view we've defined belongs to the session that defined it, and nobody else can find it. To share one, we give it a name in the `Define` request:

```rust
# use diff_table::LocalClient;
# use diff_table::plan::Plan;
# use diff_table::view::ClientRequest;
# fn run(client: &LocalClient, plan: Plan) -> Result<(), diff_table::Stopped> {
client.send(ClientRequest::Define { request: 2, plan, name: Some("big_orders".into()) })?;
# Ok(())
# }
```

Our view now shows up in the _catalog_, which a client reads with a `List` request, and other plans can read it with `source("big_orders")`. That's how many views build on work that's done once. A published view keeps running even when no session uses it, since other plans can read it by name at any time.

To watch a source or a published view as it is, we define the plan `source("name")`. A plan that only reads a node by name is that node, so no new work starts.

## Sharing and Removal

Two plans that differ only in their view name, or in the names and defaults of their parameters, compute the same rows. The coordinator notices this and runs one node for both, which we call _plan reuse_.

In practice, plan reuse means two clients that build the same view by hand share it without knowing about each other.

When a client is done with a view, it sends `Release`. The coordinator removes the view once no session holds it, no other node reads it, and it has no published name.

[Polars]: https://pola.rs
