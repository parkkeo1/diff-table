# Changelog

All notable changes to diff-table are in this file. The format follows [Keep a Changelog], and
diff-table follows [Semantic Versioning]. Before 1.0, a change that breaks the API raises the
minor version.

## 0.1.1 - 2026-11-28

### Changed

- The crates.io keywords are now `dataflow`, `differential`, `incremental`, `ivm`, and
  `streaming`, and the crate lists no categories. The code is the same as in 0.1.0.

## 0.1.0 - 2026-11-28

The first release.

### Added

- Live views over tables that change, built on timely and differential dataflow. A client
  gets a snapshot of each view, and then only the rows that change.
- Plans in the style of Polars: filters, projections, joins, aggregations, sorts, pages, and
  parameters. Views share nodes when their plans compute the same rows.
- Feeds, upsert sources, and built-in dataflows written in Rust.
- Clusters in one process (`LocalCluster`) or in many processes over TCP (`net`).
- The client protocol over ConnectRPC, with an axum router (`server` feature) and a Rust
  client (`client` feature).
- Faults of one view stay in that view, and metrics give the time and records of each node.

[Keep a Changelog]: https://keepachangelog.com/en/1.1.0/
[Semantic Versioning]: https://semver.org/spec/v2.0.0.html
