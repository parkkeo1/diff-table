# Introduction

diff-table is a Rust library for live, ticking tables. You define views over fast-changing data, with filters, joins, aggregations, and sorts, and diff-table keeps them up to date as the data changes. When a client starts watching a view, it gets all the rows once, then only the rows that changed.

The usual way to keep a view current is to compute it again, for example by polling an OLAP database with the same queries over and over. That repeats work, and it gets slower as the data grows. diff-table updates each view from the changes to its inputs instead, and clients watching the same view share one copy of it. It's meant for live dashboards and UIs, where many users watch the same data, or views derived from it.

Live views over trading data are a good example. In today's markets, datasets often change thousands or even millions of times a second as new events unfold and prices move. Users need to join, transform, and aggregate that data from many sources into real-time views, and to build on views that others have already made. The [demo](./start/demo.md) is a small version of this.

diff-table is built on [timely dataflow] and [differential dataflow]. Differential dataflow does the incremental part: when an input changes, it computes how each output changes, without computing the whole output again.

diff-table is a library, not a standalone application. You use it in your own Rust application, which provides the data sources, runs the cluster, and serves clients.

## Features

- **Incremental views.** Filters, projections, aggregations, sorts, pages, and lookup joins, defined with plans in the style of [Polars].
- **Live updates.** A client gets a snapshot of a view, then only the rows that change at each tick.
- **Parameters.** One view serves many viewers with different filters or page ranges, and they share its computation.
- **Shared work.** Views can read published views, and two clients that define the same plan share one view.
- **One process or many.** The same code runs a cluster in one process or across machines over TCP.
- **Client protocol.** ConnectRPC over HTTP, with rows in the Arrow format, for clients in any language. A Rust client is included.
- **Fault isolation.** A view that fails is removed on its own, and a slow client loses only its own session.

## Who This Book Is For

This book is for developers who build applications with diff-table. We assume you know Rust. You don't need to know timely or differential dataflow. Where we use their terms, such as *worker*, *arrangement*, and *frontier*, they mean the same thing they mean there.

## Inspiration

diff-table builds on ideas from:

- [timely dataflow] and [differential dataflow], plus Frank McSherry's [blog], including [Towards a Vectorized, Interpreted Differential Dataflow][vectorized].
- [Materialize], a real-time data platform for incrementally updated SQL views, also built on timely and differential dataflow.
- [DBSP], Feldera's core incremental view engine in Rust.
- [Incremental], Jane Street's OCaml library for incremental computation.
- Jamie Brandon's [An Opinionated Map of Incremental and Streaming Systems][map].

## Status

diff-table is still under development. This book describes the design that the code implements, and a few parts of that design don't have code yet. For what the first version can't do yet, see [Limits](./reference/limits.md). For what diff-table doesn't try to do, see the [FAQ](./faq.md).

## How This Book Is Organized

The book has five parts. You don't need to read them in order.

- **Getting Started** has a [Quick Start](./start/quick-start.md) that builds a live view in one program, and [The Demo](./start/demo.md).
- **Guide** covers the tasks of building an application: defining views, bringing data in, serving clients, running a cluster, and handling faults.
- **How It Works** explains the design underneath: diffs and ticks, nodes, roles, and sessions.
- **Reference** has the client protocol, the links between processes, types, scale targets, and limits.
- The [FAQ](./faq.md) and the [Glossary](./glossary.md) are at the end.

For every type and function, see the API reference on [docs.rs](https://docs.rs/diff-table).

[timely dataflow]: https://github.com/TimelyDataflow/timely-dataflow
[differential dataflow]: https://github.com/TimelyDataflow/differential-dataflow
[Polars]: https://pola.rs
[Incremental]: https://github.com/janestreet/incremental
[Materialize]: https://github.com/MaterializeInc/materialize
[DBSP]: https://github.com/feldera/feldera/tree/main/crates/dbsp
[map]: https://www.scattered-thoughts.net/writing/an-opinionated-map-of-incremental-and-streaming-systems/
[blog]: https://github.com/frankmcsherry/blog
[vectorized]: https://github.com/frankmcsherry/blog/blob/master/posts/2026-11-12.md
