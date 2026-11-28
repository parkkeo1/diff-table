# Features

Before we get into how diff-table works, let's take a quick tour of what it can do. Each feature here gets a fuller treatment in a later chapter, so don't worry if a term is new. We'll come back to it.

## Live Views

A _view_ is a table that diff-table computes from other tables. When one of its input tables changes, diff-table updates the view by just that change instead of computing the whole view again. A client that watches a view first gets a snapshot of all its rows, and after that it gets a diff for each change.

## Transformations

You build a view from a plan, using operations in the style of Polars:

- **Projection:** choose columns, compute new ones from expressions, and rename or drop columns.
- **Filters:** keep the rows that match a predicate.
- **Aggregation:** group rows by keys, and compute sums, means, counts, minimums, maximums, and first and last values.
- **Sorting and pagination:** sort rows by one or more keys, and show a range of them, such as the newest 500 events.
- **Lookup joins:** match each row of one table with at most one row of another, by that table's key.

Expressions cover what you'd expect: arithmetic, comparisons, logic, null handling, conditions, casts, and the parts of dates and times.

## A Graph of Shared Nodes

Every source table and every view is a node, and together the nodes form a graph. Because a view can read any other node, work that many views need gets done only once. You can add and remove views while diff-table is running. And if two plans are the same except for their names, diff-table notices and runs a single node for both.

You can also publish a node under a name. Other people then find it in the catalog and build their own views on top of it.

## Parameters and Pages

A plan can have parameters, such as a filter value or a page offset, that each viewer picks for themselves. diff-table computes the rows for every set of values in one dataflow, and those sets share the rows of the input. That means a thousand people paging through the same view don't cost a thousand copies of it.

## Subscriptions

A client opens a session with a view server, and then opens a viewport for each view it wants to show. A viewport gets a snapshot first, then the diffs of each tick. Every tick reaches all the viewports of a session at the same moment, so the views on one screen always agree with each other.

## Sources

Source nodes are how data gets into the graph. You have two ways to connect diff-table to your data:

- Push rows into a feed from your own code, for example from a consumer of a message queue.
- Implement a source kind, which teaches diff-table how to read the data itself.

diff-table doesn't ship a connector for any particular system. Every source kind follows the same contract, so the rest of the graph never has to care where the data came from.

## Built-in Rust Dataflows

Sometimes plans aren't enough, or you have logic that never changes and should ship with your deployment. For that, an application can write dataflows in Rust, using the operators of timely and differential dataflow directly. Each one runs as a node, and client views can read it like any other.

## One Process or Many

You can run diff-table in a single process, or as a cluster of many processes, and the API is the same either way. In both cases, all the workers of a cluster form one timely computation, so a view can read and combine data from every worker.

A cluster has three roles. The coordinator manages the graph, worker groups run the computation, and view servers serve clients. If you have more clients, you can run more view servers.

## Clients

Clients talk to view servers over [ConnectRPC], a protocol on top of HTTP that works with HTTP/1.1, HTTP/2, and web browsers. Any language can generate a client from the protocol's `.proto` files, and diff-table comes with a client library in Rust. Rows reach clients in the [Arrow] format.

## Observability

The libraries write logs through [`tracing`] and metrics through [`metrics`]. Where those end up is your application's call, whether that's OpenTelemetry or something else.

[ConnectRPC]: https://connectrpc.com
[Arrow]: https://arrow.apache.org
[`tracing`]: https://docs.rs/tracing
[`metrics`]: https://docs.rs/metrics
