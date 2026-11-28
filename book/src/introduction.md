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

The chapters build on each other, so the book reads best from front to back. If you're only trying to decide whether diff-table fits your problem, though, the overview may be all you need. It covers the features, how diff-table models data, which kinds of data it handles well, and how big we expect tables to get.

Once you start building something, read the concepts chapters next. They introduce words like *node*, *view*, *tick*, and *viewport*, and the API uses the same words, so the rustdoc will make more sense after them. The design chapters show how things work underneath. You can skip them at first and come back when you need to know why something behaves the way it does. And if you'd rather see diff-table run before you read about it, jump ahead to [The Demo](./demo.md).

This book doesn't list every type and function. For those, run `cargo doc --open` in the repository.

[timely dataflow]: https://github.com/TimelyDataflow/timely-dataflow
[differential dataflow]: https://github.com/TimelyDataflow/differential-dataflow
[Polars]: https://pola.rs
[Incremental]: https://github.com/janestreet/incremental
