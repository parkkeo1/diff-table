# diff-table

Live, ticking tables as incremental views, built on timely and differential dataflow in Rust.

diff-table lets you define views over fast-changing data, with filters, joins, aggregations, and sorts, and keeps them up to date as the data changes. A client that watches a view gets a snapshot of its rows first, and then only the rows that change.

Each view is updated by just what changed, and all the clients watching it share that work. That makes diff-table a good fit for dashboards and UIs where many people watch the same live data.

diff-table is still under development, and it isn't on crates.io yet.

## Getting Started

The demo runs a simulated options market with a dashboard in your terminal. Press `q` to quit.

```sh
cargo run --release -p diff-table-demo --bin diff-table-demo
```

To use diff-table in a project, add it as a git dependency and follow the [Quick Start][quick-start]:

```toml
[dependencies]
diff-table = { git = "https://github.com/parkkeo1/diff-table" }
```

The default `cluster` feature runs a cluster. The `server` and `client` features add the client protocol over HTTP, and `client` alone builds without the cluster.

## Documentation

The [book] covers how to use diff-table and how it works. To build it locally, run `cargo install mdbook mdbook-mermaid`, then `mdbook serve book --open`. For the API, run `cargo doc --open`.

## Development

You'll need Rust 1.88 or newer. CI runs these checks, and `cargo test` also runs the book's code samples:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

The Rust code of the client protocol is generated from the `.proto` files and committed. After you change a `.proto` file, run `cargo run -p diff-table-codegen` to generate it again. That needs the [Buf CLI] on your `PATH`.

## License

diff-table is licensed under either of the [Apache License, Version 2.0][apache] or the [MIT license][mit], at your option.

Unless you explicitly state otherwise, any contribution that you intentionally submit for inclusion in diff-table, as defined in the Apache-2.0 license, is dual licensed as above, without any additional terms or conditions.

[book]: https://parkkeo1.github.io/diff-table/
[quick-start]: https://parkkeo1.github.io/diff-table/start/quick-start.html
[Buf CLI]: https://buf.build/docs/cli/
[apache]: https://github.com/parkkeo1/diff-table/blob/main/LICENSE-APACHE
[mit]: https://github.com/parkkeo1/diff-table/blob/main/LICENSE-MIT
