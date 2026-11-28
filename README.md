# diff-table

[![crates.io](https://img.shields.io/crates/v/diff-table.svg)](https://crates.io/crates/diff-table)
[![docs.rs](https://img.shields.io/docsrs/diff-table)](https://docs.rs/diff-table)
[![CI](https://github.com/parkkeo1/diff-table/actions/workflows/ci.yml/badge.svg)](https://github.com/parkkeo1/diff-table/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/crates/l/diff-table.svg)](https://github.com/parkkeo1/diff-table/blob/main/LICENSE)

Live, ticking tables as incremental views, built on timely and differential dataflow in Rust.

diff-table is a library for defining views over fast-changing data, with filters, joins, aggregations, and sorts, and keeping them up to date as the data changes. When a client starts watching a view, it gets all the rows once, then only the rows that changed.

diff-table updates each view from the changes to its inputs rather than recomputing it, and clients watching the same view share one copy of it. It's meant for live dashboards and UIs, where many users watch the same data, or views derived from it.

diff-table isn't a standalone application. You use it in your own Rust application, which provides the data sources, runs the cluster, and serves clients.

## Features

- **Incremental views.** Filters, projections, aggregations, sorts, pages, and lookup joins, defined with plans in the style of Polars.
- **Live updates.** A client gets a snapshot of a view, then only the rows that change at each tick.
- **Parameters.** One view serves many viewers with different filters or page ranges, and they share its computation.
- **Shared work.** Views can read published views, and two clients that define the same plan share one view.
- **One process or many.** The same code runs a cluster in one process or across machines over TCP.
- **Client protocol.** ConnectRPC over HTTP, with rows in the Arrow format, for clients in any language. A Rust client is included.
- **Fault isolation.** A view that fails is removed on its own, and a slow client loses only its own session.

## Status

diff-table is in active development, so expect breaking changes between minor versions before 1.0. I'm still learning Rust, so it's built with a lot of AI help to start. I expect to rewrite parts and make improvements by hand more and more as I go.

## Getting Started

The demo runs a simulated options market with a dashboard in your terminal. Press `q` to quit.

```sh
cargo run --release -p diff-table-demo --bin diff-table-demo
```

To use diff-table in a project, add it to your `Cargo.toml` and follow the [Quick Start][quick-start]:

```toml
[dependencies]
diff-table = "0.1"
```

The default `cluster` feature runs a cluster. The `server` and `client` features add the client protocol over HTTP, and `client` alone builds without the cluster.

## Documentation

The [book] covers how to use diff-table and how it works. To build it locally, run `cargo install mdbook mdbook-mermaid`, then `mdbook serve book --open`. The API reference is on [docs.rs](https://docs.rs/diff-table).

## Development

You'll need Rust 1.88 or newer. CI runs these checks, and `cargo test` also runs the book's code samples:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

The Rust code of the client protocol is generated from the `.proto` files and committed. After you change a `.proto` file, run `cargo run -p diff-table-codegen` to generate it again. That needs the [Buf CLI] on your `PATH`.

## License

[MIT](https://github.com/parkkeo1/diff-table/blob/main/LICENSE)

[book]: https://parkkeo1.github.io/diff-table/
[quick-start]: https://parkkeo1.github.io/diff-table/start/quick-start.html
[Buf CLI]: https://buf.build/docs/cli/
