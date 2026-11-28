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

To use diff-table in a project, add it as a git dependency and follow the [Quick Start](book/src/start/quick-start.md):

```toml
[dependencies]
diff-table = { git = "https://github.com/parkkeo1/diff-table" }
```

## Documentation

The [book](book/src/introduction.md) covers how to use diff-table and how it works. To read it in a browser, run `cargo install mdbook mdbook-mermaid`, then `mdbook serve book --open`. For the API, run `cargo doc --open`.

## Development

You'll need Rust 1.88 or newer, and the [Buf CLI] on your `PATH` for the `diff-table-api` crate. CI runs these checks, and `cargo test` also runs the book's code samples:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

## License

[MIT](LICENSE)

[Buf CLI]: https://buf.build/docs/cli/
