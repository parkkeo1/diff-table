# diff-table

[![crates.io](https://img.shields.io/crates/v/diff-table.svg)](https://crates.io/crates/diff-table)
[![docs.rs](https://img.shields.io/docsrs/diff-table)](https://docs.rs/diff-table)
[![CI](https://github.com/parkkeo1/diff-table/actions/workflows/ci.yml/badge.svg)](https://github.com/parkkeo1/diff-table/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/crates/l/diff-table.svg)](https://github.com/parkkeo1/diff-table/blob/main/LICENSE)

Live, ticking tables as incremental views, built on timely and differential dataflow in Rust.

diff-table lets you define views over fast-changing data, with filters, joins, aggregations, and sorts, and keeps them up to date as the data changes. A client that watches a view gets a snapshot of its rows first, and then only the rows that change.

Each view is updated by just what changed, and all the clients watching it share that work. That makes diff-table a good fit for dashboards and UIs where many people watch the same live data.

## Status

diff-table is in active development, so expect breaking changes between minor versions before 1.0. I also build it with a lot of help from AI coding tools, and I'm still learning Rust. So please read the code with that in mind, and open an issue if you see something that isn't idiomatic or doesn't look right.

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
