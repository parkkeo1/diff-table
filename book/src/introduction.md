# Introduction

diff-table is a library for building applications that serve live, ticking tables as incremental views.

Built on top of [timely] and [differential dataflow], it lets clients add views on the fly and watch them update live. Views are written as [Polars]-style plans with filters, aggregations, joins, and sorts. Views can build on other views, forming a graph that timely dataflow spreads across workers and processes. Viewers with different filters or page ranges share one view's computation, and each client receives a view as a snapshot, then a stream of diffs.

## Motivation

A common way to build data-dense UIs is to query the backend over and over to keep each view up to date, often through a REST API in front of an OLAP database. Each refresh runs the whole query again, even when only a few rows changed. So the same work repeats, it grows with the data, and a view is only as fresh as its last poll. With many users watching, the same queries run many times over.

_Incremental view maintenance_ is an alternative to the polling pattern. When an input changes, only the change to each view is computed, rather than the whole view again. Many systems are already built around this idea, such as [Materialize], [RisingWave], [Feldera], and [Arroyo].

Live views over trading data are a good use case for incremental computation. In today's markets, datasets often change thousands or even millions of times a second as new events unfold and prices move. Users need to join, transform, and aggregate that data from many sources into real-time views, and to build on views that others have already made.

diff-table is also built around incremental views, but as a library rather than a full database or service. It deliberately lacks [SQL support][against-sql]; views are instead defined with Polars-style plans. It aims to provide reusable building blocks for defining, running, and managing views as a dynamic graph of dataflows rather than a static, pre-defined pipeline.

## Who This Book Is For

This book is for developers who are interested in building applications with diff-table. We assume you know Rust. You don't need to know timely or differential dataflow. Where we use their terms, such as *worker*, *arrangement*, and *frontier*, they mean the same thing they mean there.

## Inspiration

diff-table builds on ideas from:

- [timely dataflow] and [differential dataflow], plus Frank McSherry's [blog], including [Towards a Vectorized, Interpreted Differential Dataflow][vectorized].
- [Materialize], a real-time data platform for incrementally updated SQL views, also built on timely and differential dataflow.
- [DBSP], Feldera's incremental view engine in Rust.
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

[timely]: https://github.com/TimelyDataflow/timely-dataflow
[timely dataflow]: https://github.com/TimelyDataflow/timely-dataflow
[differential dataflow]: https://github.com/TimelyDataflow/differential-dataflow
[Polars]: https://pola.rs
[Incremental]: https://github.com/janestreet/incremental
[Materialize]: https://github.com/MaterializeInc/materialize
[DBSP]: https://github.com/feldera/feldera/tree/main/crates/dbsp
[map]: https://www.scattered-thoughts.net/writing/an-opinionated-map-of-incremental-and-streaming-systems/
[blog]: https://github.com/frankmcsherry/blog
[vectorized]: https://github.com/frankmcsherry/blog/blob/master/posts/2026-11-12.md
[RisingWave]: https://github.com/risingwavelabs/risingwave
[Feldera]: https://github.com/feldera/feldera
[Arroyo]: https://github.com/ArroyoSystems/arroyo
[against-sql]: https://www.scattered-thoughts.net/writing/against-sql/
