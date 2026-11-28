# Introduction

Picture a dashboard that a few hundred people keep open all day. One panel shows totals for each group, another shows the newest few hundred rows, and a third ranks the rows that score highest on some measure. The data underneath changes thousands of times a second. You could recompute every panel from scratch each time something changes, but that wastes work, and it gets slower as the data grows. What you'd really like is for each panel to update by exactly what changed, and for every person who watches the same panel to share that work.

That's the problem diff-table solves. It's a Rust library for live, ticking tables. You define views over your data, and diff-table keeps each view up to date as the data changes. A client that watches a view gets all of its rows once, and from then on it gets only the rows that change.

diff-table is built on [timely dataflow] and [differential dataflow], which do the hard incremental work: when an input changes, differential dataflow computes only the change to each output rather than the whole output again. diff-table adds the pieces an application needs around that core:

- Tables with typed columns, stored in a compact row format.
- Views that you build from plans in the style of [Polars], and that you can add and remove while the system runs.
- Roles that run the computation, coordinate it, and serve clients, in one process or in many.
- A client protocol that any language can use, and a client library in Rust.

It's meant for dashboards and user interfaces over data that changes quickly. Each view is computed once, kept current as its inputs change, and shared with every client that watches it. Monitoring a trading desk is a good example. Orders, trades, and prices for an options market can change thousands of times a second, and the people watching want their positions, fills, and risk to keep up. The [demo](./demo.md) is a small version of this.

## Who This Book Is For

This book is for developers who build applications with diff-table. We assume you know Rust. You don't need to know timely or differential dataflow, though. We'll use their terms where they fit, and we'll link to their documentation when you want to go deeper.

## Inspiration

Much of diff-table's thinking comes from Jane Street's [Incremental] library and the way they use it in their systems. Incremental computes values that depend on other values, and when an input changes, it updates only what that change affects. We use it as a source of ideas, but we don't copy its design or its API.

## Status

diff-table is still under development. This book describes the design that the crates implement, and a few parts of that design don't have code yet. If you want to know what the first version can't do, read [Known Limits](./limits.md). For the things diff-table deliberately doesn't try to do, see [Non-Goals](./non-goals.md).

## How This Book Is Organized

The first part, the overview, tells you what diff-table does: its features, how it models data, the shapes of data it handles well, and the scale we're designing for. Then the terms-and-concepts part introduces the words the rest of the book and the API use, such as *node*, *view*, *tick*, and *viewport*. The design part goes under the hood. It covers how the roles talk to each other, what the client protocol looks like, and how the demo application fits the pieces together. Finally, the scope part lists the known limits of the first version and the non-goals.

For the details of each type and function, see the rustdoc of each crate. That's the API reference, and this book doesn't repeat it.

[timely dataflow]: https://github.com/TimelyDataflow/timely-dataflow
[differential dataflow]: https://github.com/TimelyDataflow/differential-dataflow
[Polars]: https://pola.rs
[Incremental]: https://github.com/janestreet/incremental
