# Plans, parameters, and pages

This chapter explains how you describe a view, and how one view serves many viewers who each choose their own values.

## Plans

A **plan** describes a view. It names its input nodes, lists the operations to apply, and declares its parameters. In Rust, you build a plan with functions in the style of Polars, such as `col`, `lit`, and `filter`. Clients in other languages build the same plan as protobuf messages.

For example, this plan finds the regions with the largest total order size. Each viewer chooses the smallest order to count and the number of regions to show:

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

When a plan arrives, the coordinator checks it against the catalog. It checks that each input exists, that each column exists, and that each expression has a valid type. Then it compiles the plan into differential dataflow operators on every worker.

The checker knows every case where the workers make a null, so the schema of a node is exact. In these cases, the workers follow Polars:

- Integer arithmetic wraps on overflow, in `Int32` and in `Int64`.
- An integer division or remainder by zero gives null, so its column is nullable.
- A cast that can lose its value, such as a float to an integer, gives null when the value does not fit.
- NaN equals NaN, and it sorts after every other float. -0.0 equals 0.0.

Two plans can compute the same rows with different names. So the coordinator gives each plan a **plan key**. The key leaves out the name of the view, the names of its parameters, and their default values. Plans with equal keys share one node.

A **lookup join** matches each row of a table with at most one row of a second table. It finds the row whose key equals the value of a column in the first table. The output has the same key and the same number of rows as the first table. A left join keeps the rows that have no match, with nulls in the columns of the second table. General joins come in a later version.

## Parameters and bindings

A **parameter** is a named value in a plan that each viewer chooses, such as a filter value or a page offset. Each parameter has a type and a default value. A parameter can be null only if its default value is null.

A **binding** is one set of values for the parameters of a node. A node computes its rows once for each binding, and all its bindings run in one dataflow. All the bindings share the rows of the input. Each binding reads them from the shared arrangement, and it keeps no copy of them. Viewers who choose the same values share one binding.

## Pages

A **page** is a range of rows from a sorted table, such as the newest 500 events. Each row of a page uses its sort key as its key, and the sort key ends with the key of the row, so it is unique. So when a new row reaches the top of the page, the page changes by one addition and one removal. It does not send a new list of rows.

A page works in two stages. Each worker keeps the top rows of the rows that it holds. Then one worker merges those rows into the page. Different views merge their pages on different workers, so the work spreads across the cluster.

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
