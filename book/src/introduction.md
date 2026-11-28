# Introduction

diff-table is a Rust library for live, ticking tables. You define views over your data, and diff-table keeps each view up to date as the data changes. A client that watches a view gets all of its rows once, and from then on it gets only the rows that change.

It's meant for dashboards and user interfaces over data that changes quickly, where many people watch the same views at once. Recomputing each view from scratch on every change would waste work, and it would get slower as the data grows. Instead, diff-table updates each view by exactly what changed, and every client that watches the same view shares that work. Monitoring a trading desk is a good example. Orders, trades, and prices for an options market can change thousands of times a second, and the people watching want their positions, fills, and risk to keep up. The [demo](./start/demo.md) is a small version of this.

diff-table is built on [timely dataflow] and [differential dataflow], which do the hard incremental work: when an input changes, differential dataflow computes only the change to each output rather than the whole output again. diff-table adds the pieces an application needs around that core:

- Tables with typed columns, stored in a compact row format.
- Views that you build from plans in the style of [Polars], and that you can add and remove while the system runs.
- Roles that run the computation, coordinate it, and serve clients, in one process or in many.
- A client protocol that any language can use, and a client library in Rust.

## Who This Book Is For

This book is for developers who build applications with diff-table. We assume you know Rust. You don't need to know timely or differential dataflow. Where we use their terms, such as *worker*, *arrangement*, and *frontier*, they mean the same thing they mean there.

## Inspiration

diff-table draws on several projects and writings about incremental computation:

- [timely dataflow] and [differential dataflow], which diff-table is built on.
- [DBSP], an incremental view engine in Rust from the Feldera project, built separately from timely and differential dataflow.
- [Incremental], Jane Street's library for incremental computation in OCaml.
- Jamie Brandon's [An opinionated map of incremental and streaming systems][map], along with other posts on the same topic.

diff-table runs on timely and differential dataflow directly. The others are references and sources of ideas, and diff-table doesn't copy their designs or APIs.

## Status

diff-table is still under development. This book describes the design that the crates implement, and a few parts of that design don't have code yet. For what the first version can't do yet, see [Limits](./reference/limits.md). For what diff-table doesn't try to do, see the [FAQ](./faq.md).

## How This Book Is Organized

The book has five parts. You don't need to read them in order.

- **Getting Started** has a [Quick Start](./start/quick-start.md) that builds a live view in one program, and [The Demo](./start/demo.md).
- **Guide** covers the tasks of building an application: defining views, bringing data in, serving clients, running a cluster, and handling faults.
- **How It Works** explains the design underneath: diffs and ticks, nodes, roles, and sessions.
- **Reference** has the client protocol, the links between processes, types, scale targets, and limits.
- The [FAQ](./faq.md) and the [Glossary](./glossary.md) are at the end.

For every type and function, run `cargo doc --open` in the repository.

[timely dataflow]: https://github.com/TimelyDataflow/timely-dataflow
[differential dataflow]: https://github.com/TimelyDataflow/differential-dataflow
[Polars]: https://pola.rs
[Incremental]: https://github.com/janestreet/incremental
[DBSP]: https://github.com/feldera/feldera/tree/main/crates/dbsp
[map]: https://www.scattered-thoughts.net/writing/an-opinionated-map-of-incremental-and-streaming-systems/
