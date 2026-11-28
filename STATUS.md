# Status

diff-table is the production form of the research prototype in `~/code/diff-data`. Steps 0–15 are done: every crate is ported, the apps and benchmarks run, and three audit passes are fixed. The book in `book/` describes the design, so this file keeps only what the book and the code don't.

## Goals

- A library first: library crates own no runtime, config files, signals, or connectors. One code path for one process and many, so a single process is a cluster of one.

## Docs

- The book follows Cargo's layout: Getting Started, Guide, How It Works, Reference, FAQ, Glossary. Build it with `mdbook build book` (needs `cargo install mdbook-mermaid`).
- The `diff-table-book` crate includes every page as a doc comment, so `cargo test` compiles and runs the 17 samples. Its dev-dependencies include the server and client crates.
- The root README is short and links to the book rather than repeat it. All prose follows the Rust Book's voice, and the style notes live in private memory, not in the repo.
- mdbook-mermaid targets mdbook 0.5.0 and we run 0.5.4. It warns, but the build works. Subgraph edges leave empty space in two diagrams (cosmetic).

## Decisions Not Obvious From the Code

- Every crate has `publish = false`. `differential-dataflow` is pinned to `=0.26.1`. MSRV is 1.88.
- CI is one GitHub Actions job in the free tier: fmt, clippy, tests with `--locked`, and an MSRV check.
- `diff-table-api` builds with `connectrpc_build` and `.use_buf()`, so the Buf CLI must be on `PATH`.
- A define waits for the compute session. Only a new name for an existing node fails without one.

## Open Questions

- A durable cache of source state (for example Parquet on S3), so a new generation restores rather than replays. It conflicts with the non-goal of durable storage, so it needs a decision first.
- The JSON codec of connectrpc is off. Browser clients that want JSON need it.
- Dates are `i64` days, but Polars uses `i32`. Bounding them to `i32` at the edges could make Date to Datetime[ms] casts non-nullable again.

## Measured Costs

- Step 14 (M-series laptop, 500 columns, 100 ms ticks): 1M rows load at 605k rows/s and update at 137k rows/s, which is 68M cells/s against a 25M target. Peak RSS is 8.5 GB for about 3.3 GB of rows. Two groups over TCP match one process. Push to client at 20k records/s: p50 56 ms, p99 107 ms.
- Memory during updates is about 2.6× the rows, because old row versions live until the spine merges. Look at compaction before a larger-than-RAM target.
- Recorded but not measured one by one: a store's copy and `Arc` clone of each row, the left join's pad rows, trace slow-path clones, the copy of each batch into its frame, a computed node's allocation per output row, and the second arrangement of a join's right table.
- Not yet built: quotas, admission control, auth, isolation of slow views, typed date and time literals, and append-only sources with retention.

## Next Steps

1. Decide the open questions, starting with the durable source cache.
2. Profile memory during updates, and try compaction or merge effort.
3. Add append-only sources with a retention policy, and general joins.
