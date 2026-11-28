# Introduction

diff-table is a Rust library for live, ticking tables. You define views over your data, and diff-table keeps each view up to date as the data changes. A client that watches a view gets all of its rows once, and from then on it gets only the rows that change.

It's meant for dashboards and user interfaces over data that changes quickly, where many people watch the same views at once. Recomputing each view from scratch on every change, such as by polling an OLAP database with the same queries over and over, wastes work and gets slower as the data grows. Instead, diff-table updates each view by exactly what changed, and every client that watches the same view shares that work.

Live views over trading data are a good example. In today's markets, datasets often change thousands or even millions of times a second as new events unfold and prices move. Users need to join, transform, and aggregate that data from many sources into real-time views, and to build on views that others have already made. The [demo](./start/demo.md) is a small version of this.

diff-table is built on [timely dataflow] and [differential dataflow], which do the hard incremental work: when an input changes, differential dataflow computes only the change to each output rather than the whole output again. diff-table adds the pieces an application needs around that core:

- Tables with typed columns, stored in a compact row format.
- Views that you build from plans in the style of [Polars], and that you can add and remove while the system runs.
- Roles that run the computation, coordinate it, and serve clients, in one process or in many.
- A client protocol that any language can use, and a client library in Rust.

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
