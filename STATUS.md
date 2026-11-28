# Status

diff-table is the production form of the research prototype in `~/code/diff-data`. Steps 0–15 are done. We ported every crate, the apps and benchmarks run, and we fixed the findings of three audit passes. The book in `book/` holds the design, with Mermaid diagrams.

## Goals

- **A library first.** Each crate has one concern. A library crate owns no runtime, config files, signals, or concrete connector. Applications own them.
- **One code path for one process and many.** All the workers of a cluster form one timely computation. A single process is a cluster of one.
- **Three roles.** The **coordinator** manages the graph and never sees a row. **Worker groups** run timely workers and send rows straight to view servers. **View servers** serve clients.
- **Not tied to a connector.** The docs and logic do not depend on any one source kind.

## Decisions

- **Links** are pairs of typed flume channels. Between processes, a transport on std threads connects them to TCP with length-prefixed frames, a build-checking handshake, keepalive, and a 10 s connect timeout. Control messages use postcard, and rows use the flat batch.
- **Many processes.** `diff_table::net` has `CoordinatorServer`, `WorkerGroup`, and `ViewServer`. Worker groups open the timely connections themselves. A lost peer or a failed mesh ends the generation, not the group. `WorkerGroup::stopper` stops a group from a signal handler.
- **The client protocol is ConnectRPC** in axum. `diff-table-api` builds with `connectrpc_build` and `.use_buf()`, so the Buf CLI must be on `PATH`. Rows travel as Arrow IPC in parts of at most 3 MiB, and the first 4,096 rows estimate the part size.
- **Plans** are a Rust IR, mirrored one to one in protobuf. The checker agrees with the engine on every null. The cases are integer division by zero, lossy casts (float to int, Int64 to Int32, Date to Datetime), and null parameter defaults. Integers wrap, and NaN sorts last and equals NaN, as in Polars. A rename applies its mapping at once.
- **The Rust client** uses the newtypes `SessionId`, `RequestId`, `NodeId`, and `ViewportId`. `connect_with` takes an `HttpClient`, for example one with TLS.
- **A session sees each tick at once.** A view server has one time for all its stores. It flushes only when the least time of a subscription moves.
- **The coordinator is the dictionary authority**, and it keeps its dictionaries across generations.
- **Slow clients** have a queue of 1,024 events, and a full queue ends the session with `unavailable`.
- **Failures.** A view that panics fails alone. A broken row link ends the compute session. A lost worker group ends the generation. Each worker measures the time and records of each view.
- **Versions.** Every crate has `publish = false`. We pin `differential-dataflow = "=0.26.1"`. The MSRV is 1.88.
- **CI** is one GitHub Actions job in the free tier: fmt, clippy, tests with `--locked`, and an MSRV check.
- **The book** uses mdbook-mermaid (`cargo install mdbook-mermaid`). Build it with `mdbook build book`, or browse it with `mdbook serve book`. The book follows Cargo's layout: Getting Started (a Quick Start that runs a live view), Guide, How It Works, Reference, FAQ, and Glossary. The `diff-table-book` crate includes every page as a doc comment, so `cargo test` compiles and runs the Rust samples. Its dev-dependencies include the server and client crates for the HTTP samples.

## Open questions

- **A durable cache of source state**, for example Parquet on S3, so a new generation restores a source and does not replay it. This conflicts with the non-goal of durable storage, so it needs a decision first.
- **The JSON codec of connectrpc is off.** Browser clients that want JSON need the codec.
- **Date range.** A date is an `i64` of days, but Polars uses `i32`. If we bound dates to `i32` at the edges, Date to Datetime[ms] casts could be non-nullable again.

## New issues from this session

- **Fixed: a define before the compute session failed.** CI caught it in the demo test, and the dashboard had the same race. Now a define waits for the session, and so does a define in flight when a session ends. Only a new name for an existing node still needs a session.
- **The mdbook-mermaid build warns** that the plugin targets mdbook 0.5.0, and we run 0.5.4. The build works.
- **Subgraph edges in Mermaid** leave empty space under the subgraph in two diagrams (roles and demo). It is cosmetic.

## Open limits and costs

- **Measured (step 14, M-series laptop, 500 columns, 100 ms ticks):** 1M rows load at 605k rows/s and update at 137k rows/s. That is 68M cells/s, and the target is 25M. Peak RSS is 8.5 GB for about 3.3 GB of rows. Two groups over TCP match one process. Push to client at 20k records/s: p50 56 ms, p99 107 ms.
- **Memory during updates is about 2.6× the rows**, because old row versions live until the spine merges. Look at compaction before a larger-than-RAM target.
- **Recorded costs, not measured one by one:**
  - a store's copy of each row, and its `Arc` clone for each row
  - the left join's pad rows, and the trace slow-path clones
  - the copy of each batch into its frame
  - a computed node's allocation for each output row
  - the second arrangement of a join's right table
- **A feed cannot replay.** A new generation sees only the records that come after it starts.
- **Not yet:** quotas, admission control, auth, isolation of slow views, typed literals for dates and times, and the retention policy of append-only sources.

## Crates

| Crate | Contents |
|---|---|
| `diff-table-data` | Schema types, the row format, dictionaries |
| `diff-table-plan` | The plan IR, the type checker, parameters, pruning |
| `diff-table-link` | Link messages, flat batches, frames, the outbox, the TCP transport |
| `diff-table-compute` | Sources, the feed, the compiler, the node host, the row sender |
| `diff-table-coordinator` | The coordinator state machine |
| `diff-table-view` | The hub, bindings, stores, Arrow encoding |
| `diff-table-api` / `-server` / `-client` | The `.proto` files, the axum router, the Rust client |
| `diff-table` | The facade, and the assembly of roles into processes |

## Next steps

1. Decide the open questions above, starting with the durable source cache.
2. Profile memory during updates, and try compaction or merge effort.
3. Add append-only sources with a retention policy, and general joins.
