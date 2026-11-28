# diff-table

[![crates.io](https://img.shields.io/crates/v/diff-table.svg)](https://crates.io/crates/diff-table)
[![docs.rs](https://img.shields.io/docsrs/diff-table)](https://docs.rs/diff-table)
[![CI](https://github.com/parkkeo1/diff-table/actions/workflows/ci.yml/badge.svg)](https://github.com/parkkeo1/diff-table/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/crates/l/diff-table.svg)](https://github.com/parkkeo1/diff-table/blob/main/LICENSE)

diff-table is a library for building applications that serve live, ticking tables as incremental views.

Built on top of [timely] and [differential dataflow], it lets clients add views on the fly and watch them update live. Views are written as [Polars]-style plans with filters, aggregations, joins, and sorts. Views can build on other views, forming a graph that timely dataflow spreads across workers and processes. Viewers with different filters or page ranges share one view's computation, and each client receives a view as a snapshot, then a stream of diffs.

## Status

diff-table is in active development, so expect breaking changes between minor versions before 1.0.

This is mostly a learning/research-style project as I get more familiar with Rust and streaming engines, so it's been built with a lot of AI help so far. I expect to write features and make improvements by hand more and more as I progress!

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
[timely]: https://github.com/TimelyDataflow/timely-dataflow
[differential dataflow]: https://github.com/TimelyDataflow/differential-dataflow
[Polars]: https://pola.rs
[quick-start]: https://parkkeo1.github.io/diff-table/start/quick-start.html
[Buf CLI]: https://buf.build/docs/cli/
