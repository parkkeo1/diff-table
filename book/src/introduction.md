# Introduction

diff-table is a Rust library for live, ticking tables. You define views over tables of data, and diff-table keeps each view up to date while the data changes. A client that watches a view gets all of its rows once, and after that it gets only the rows that change.

diff-table is built on [timely dataflow] and [differential dataflow]. Differential dataflow does the incremental work: when an input changes, it computes only the change to each output, not the whole output again. diff-table adds the parts that an application needs around that core:

- Tables with typed columns, in a compact row format.
- Views that you build from plans in the style of [Polars], and that you add and remove while the system runs.
- Roles that run the computation, coordinate it, and serve clients, in one process or in many.
- A client protocol that any language can use, and a client library in Rust.

diff-table is for dashboards and user interfaces over data that changes quickly, such as events, measurements, and the metrics that come from them. It computes each view once, keeps it current as its inputs change, and shares it with every client that watches it.

## Who this book is for

This book is for developers who build applications with diff-table. You should know Rust. You do not need to know timely dataflow or differential dataflow. The book uses their terms where they fit, and it links to their documentation.

## Inspiration

Jane Street's [Incremental] library and its uses in their systems inspire much of diff-table. Incremental computes values that depend on other values, and it updates only what an input change affects. We use Incremental as a reference for ideas, but we do not copy its design or its API.

## Status

diff-table is under development. This book describes the design that the crates implement, and some parts of the design do not have code yet. The [Known limits](./limits.md) chapter lists what the first version does not do, and [Non-goals](./non-goals.md) lists what diff-table does not try to do.

## The parts of this book

- The **Overview** chapters describe what diff-table does. They cover its features, its data model, the shapes of data that it handles, and the scale that we design it for.
- **Terms and concepts** defines the words that the rest of the book and the API use, such as node, view, tick, and viewport.
- **Design** explains the links between the roles, the client protocol, and the demo application.
- **Scope** lists the known limits of the first version and the non-goals.

The API reference is the rustdoc of each crate.

[timely dataflow]: https://github.com/TimelyDataflow/timely-dataflow
[differential dataflow]: https://github.com/TimelyDataflow/differential-dataflow
[Polars]: https://pola.rs
[Incremental]: https://github.com/janestreet/incremental
