# Features

This chapter lists what diff-table does. Later chapters explain each feature in more detail.

## Live views

A **view** is a table that diff-table computes from other tables. When an input table changes, diff-table updates the view by the change alone. It does not compute the whole view again. A client that watches a view first gets a **snapshot** of all its rows, and then a **diff** for each change.

## Transformations

You build a view from a plan, with operations in the style of Polars:

- **Projection:** choose columns, compute new columns from expressions, rename columns, and drop columns.
- **Filters:** keep the rows that match a predicate.
- **Aggregation:** group rows by keys, and compute sums, means, counts, minimums, maximums, and first and last values.
- **Sorting and pagination:** sort rows by one or more keys, and show a range of them, such as the newest 500 events.
- **Lookup joins:** match each row of a table with at most one row of a second table, by that table's key.

Expressions include arithmetic, comparisons, logic, null handling, conditions, casts, and parts of dates and times.

## A graph of shared nodes

Each source table and each view is a **node**, and the nodes form a graph. A view can read any other node, so diff-table does the work that many views need only once. You can add views and remove them while diff-table runs. When two plans are the same except for their names, diff-table runs one node for both.

You can publish a node under a name. Other users then find it in the **catalog** and build their own views on top of it.

## Parameters and pages

A plan can have **parameters**, such as a filter value or a page offset, that each viewer chooses. diff-table computes the rows for every set of values in one dataflow, and it shares the rows of the input between them. So a thousand viewers who page through the same view do not make a thousand copies of it.

## Subscriptions

A client opens a **session** with a view server, and it opens a **viewport** for each view that it shows. A viewport gets a snapshot, and then the diffs of each tick. Each tick reaches all the viewports of a session at once, so the views on one screen always agree.

## Sources

A **source node** brings data into the graph. You connect diff-table to your data in one of two ways:

- Push rows into a **feed** from your own code, for example from a consumer of a message queue.
- Implement a **source kind**, which tells diff-table how to read the data itself.

diff-table ships no connector for a particular system. Every source kind keeps the same contract, so the rest of the graph does not depend on where data comes from.

## Built-in Rust dataflows

An application can also define dataflows in Rust, with the operators of timely and differential dataflow. Each one runs as a node that client views can read. Use this for fixed logic that ships with your deployment.

## One process or many

diff-table runs in one process, or as a **cluster** of many processes. Both use the same API. In both cases, all the workers of a cluster form one timely computation, so a view can read and combine data from every worker.

A cluster has three roles. The **coordinator** manages the graph. **Worker groups** run the computation. **View servers** serve clients, and you can run more of them for more clients.

## Clients

Clients talk to view servers with [ConnectRPC], a protocol on top of HTTP that works with HTTP/1.1, HTTP/2, and web browsers. Any language can generate a client from the protocol's `.proto` files. diff-table includes a client library in Rust, and rows reach clients in the [Arrow] format.

## Observability

The libraries write logs through [`tracing`] and metrics through [`metrics`]. Your application chooses where they go, for example to OpenTelemetry.

[ConnectRPC]: https://connectrpc.com
[Arrow]: https://arrow.apache.org
[`tracing`]: https://docs.rs/tracing
[`metrics`]: https://docs.rs/metrics
