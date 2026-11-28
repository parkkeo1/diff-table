# Plans, Parameters, and Pages

So far we've talked about views as tables that diff-table keeps up to date, but we haven't said how you describe one. That's what plans are for. In this chapter, we'll look at plans, and then at two features that let one view serve many people who each want something slightly different: parameters and pages.

## Plans

A _plan_ describes a view. It names the nodes the view reads, lists the operations to apply to them, and declares any parameters. In Rust, you build a plan with functions in the style of Polars, such as `col`, `lit`, and `filter`. Clients in other languages build the same plan as protobuf messages.

Let's look at an example. This plan finds the regions with the largest total order size. Each viewer gets to choose the smallest order that counts and how many regions to show:

```rust
use diff_table::data::DataType;
use diff_table::plan::{ParamDef, Plan, col, param, source};

let view = Plan::new(
    "top_regions",
    source("orders")
        .filter(col("size").gt_eq(param("min_size")))
        .group_by([col("region")])
        .agg([col("size").sum().alias("total")])
        .sort([col("total")], &[true])
        .head(param("limit")),
)
.with_param(ParamDef::new("min_size", DataType::Float64, 0.0))
.with_param(ParamDef::new("limit", DataType::Int64, 10));
# assert_eq!(view.params.len(), 2);
```

When a plan arrives, the coordinator checks it against the catalog. It makes sure every input exists, every column exists, and every expression has a valid type. If all of that holds, the plan gets compiled into differential dataflow operators on every worker.

The checker also works out exactly which columns can be null. It knows every case where the workers produce a null, so the schema of a node is never a guess. Wherever the question comes up, the workers follow Polars:

- Integer arithmetic wraps on overflow, in both `Int32` and `Int64`.
- An integer division or remainder by zero gives null, so its column is nullable.
- A cast that can lose its value, such as a float to an integer, gives null when the value doesn't fit.
- NaN equals NaN, and it sorts after every other float. -0.0 equals 0.0.

Two plans can compute exactly the same rows and still have different names. To spot this, the coordinator gives each plan a _plan key_, which leaves out the name of the view, the names of its parameters, and their default values. Plans with equal keys share one node.

Plans can also join tables. A _lookup join_ matches each row of one table with at most one row of a second table: the row whose key equals the value of a column in the first table. The output has the same key and the same number of rows as the first table. A left join keeps the rows that don't find a match, with nulls in the second table's columns. General joins will come in a later version.

## Parameters and Bindings

Imagine a hundred people looking at the same view, each with their own filter value. You don't want a hundred separate views. Parameters let one view cover all of them.

A _parameter_ is a named value in a plan that each viewer chooses, such as a filter value or a page offset. Every parameter has a type and a default value, and a parameter can be null only if its default is null.

A _binding_ is one set of values for a node's parameters. The node computes its rows once for each binding, and all of its bindings run together in one dataflow. They also share the rows of the input. Each binding reads those rows from the shared arrangement instead of keeping its own copy. And if two viewers pick the same values, they share one binding.

## Pages

A _page_ is a range of rows from a sorted table, such as the newest 500 events. Each row in a page uses its sort key as its key, and the sort key ends with the row's own key, which keeps it unique. This has a nice effect: when a new row reaches the top of the page, the page changes by one addition and one removal. It doesn't have to send a whole new list of rows.

A page works in two stages. First, each worker keeps the top rows among the rows it holds. Then a single worker merges those into the page. Different views merge their pages on different workers, which spreads the work across the cluster.

```mermaid
flowchart LR
    W0["Worker 0<br/>its top rows"]
    W1["Worker 1<br/>its top rows"]
    W2["Worker 2<br/>its top rows"]
    M["One worker<br/>merges the page"]
    W0 --> M
    W1 --> M
    W2 --> M
```
