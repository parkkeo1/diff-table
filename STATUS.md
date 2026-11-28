# Status

diff-table is the production form of the research prototype in `~/code/diff-data`. We review each part before we port it, and we design the crates again where the prototype's boundaries are not clean. The book in `book/` holds the design.

## Goals

- **A library first.** Each crate has one concern and a clear API. A library crate owns no runtime, config files, signals, or concrete connector. Applications own them.
- **One API for one process and many.** In both setups, all the workers of a cluster form one timely computation, and the roles use the same code path.
- **Three roles.** One **coordinator** for each cluster manages the graph and the sessions, and it never sees a row. **Worker groups** run timely workers and send rows straight to view servers. **View servers** serve clients.
- **Not tied to a connector.** We ship no Kafka connector, and the docs and logic do not depend on any one source kind.
- **The prototype's requirements stay:** its data patterns, transforms, scale, and data assumptions. The book states them as features.

## Decisions

- **Internal links** are pairs of typed flume channels. Between processes, a transport on std threads connects them to TCP, with length-prefixed frames and a handshake that checks the build and names the kind of link. Control messages use postcard, and rows use our own flat batch. All processes of a cluster run the same build.
- **Many processes.** `diff_table::net` has `CoordinatorServer`, `WorkerGroup`, and `ViewServer`. Worker groups open the timely connections themselves (a header names the generation and the place) and give timely the sockets, because timely's own setup binds again for each computation and waits forever. A lost peer ends the generation, and the coordinator starts a new one.
- **The client protocol is ConnectRPC**, with the `connectrpc` crate mounted in axum. It applies only between clients and view servers. The build script of `diff-table-api` uses `connectrpc_build` with `.use_buf()`, so the Buf CLI must be on `PATH`, and CI installs it. We use no `buf generate` and no local protoc plugins. `bytes` fields are `bytes::Bytes`, so parts go to many clients with no copy.
- **Plans have an internal form and a public form, and neither is JSON.** Internal links send the Rust IR with postcard. The protobuf plans in `diff-table-api` mirror the IR one to one, and a proptest round-trips random plans through protobuf bytes. The IR stays the source of truth: proto fields can be absent and enums open, so the server converts once at the edge. The Rust client builds plans with the IR builders. We do not use Substrait, because it cannot express parameters, bindings, or pages.
- **Client API shape.** A session is one server-streaming call of events: snapshots, diffs, status, and errors. Viewports change through unary calls. Rows travel as Arrow IPC in `bytes` fields. The first event gives the address of the view server, so a load balancer needs no sticky routing.
- **A session sees each tick at once.** A view server has one time for all its stores, and it applies tick *t* when every ready subscription passes *t*. So stores need no history. Sessions can wait for each other, but only for the few milliseconds between the progress messages of one tick.
- **The coordinator is the dictionary authority**, and it keeps its dictionaries across generations. We use no key-value store, because the problem is agreement, not storage.
- **Rows encode to Arrow once, on first use, on the thread that sends them.** The viewports that share a change share its bytes. The encoder reads values in place with `read_list` and `read_map`, so it builds no value for each row. Rows and removed keys go in parts of at most 3 MiB (`PART_BYTES`), measured on the encoded bytes.
- **Slow clients.** Each client session has a queue of 1,024 events (`CLIENT_QUEUE`). A client whose queue fills loses its session, and the server ends its stream with `unavailable`.
- **The hub has one way to get a node:** a define. A plan that only reads a node by its name is that node. A new compute session defines every node again, and a node whose schema changed fails.
- **Cluster IDs.** A view server picks its own binding IDs and export IDs below 2^32. The coordinator puts the session in the high 32 bits. Row messages carry the export ID, so a view server drops the rows of an old subscription.
- **Failures.** A broken row link ends the compute session, and the view server opens a new one with new snapshots. A lost worker group ends the generation. A worker group holds a row link that arrives before its generation starts, because the coordinator tells the groups and the view servers at the same time.
- **Not yet:** quotas, admission control, auth, and isolation of slow views. The book lists them as known limits.
- **Observability.** Libraries use `tracing` and `metrics`. Applications install the subscriber and the exporters.
- **Versions.** Every crate has `publish = false` until the implementation is complete. We pin `differential-dataflow = "=0.26.1"`, because our trace layout uses its internal traits.
- **CI** is one GitHub Actions job inside the free tier: fmt, clippy, and tests, with a cache, a timeout, and cancelled older runs.
- **Tests** for many processes run every role in one test process, on loopback TCP.
- **Apps.** `apps/demo` (`diff-table-demo`, not published) holds the market, the views, and the ratatui dashboard. Its binary `diff-table-demo` runs every role in one process. Its binary `diff-table` has the subcommands `coordinator`, `worker`, `view-server`, and `dashboard`. The dashboard always uses the Rust client over the protocol, so there is one code path.
- **The market is a source kind, not a feed.** Each worker makes its own orders (the key names the worker) and prices the grid contracts that hash to it. Prices are a seeded mean-reverting walk over wall-clock seconds, so all processes agree. A feed per process would block in a cluster of many groups, because no local worker reads the other groups' partitions. Greeks cover a fixed grid (10 underlyings × expiries × 31 strikes × 2), not only live contracts as in the prototype.
- **Rows on workers.** Keys sit in one flat buffer, and each row is an `Arc<[u8]>` that trace batches share. A flat buffer for rows needed 2.7 times the peak memory, and `Rc` rows were no faster (upsert bench, step 6).

## Open limits

- **Measured (step 14, M-series laptop, 8 cores, 16 GB, 500 columns, 100 ms ticks):** 300k rows load and update in about three ticks with any view (≥ 0.9M rows/s, so tick-bound). 1M rows: load 605k rows/s, updates 137k rows/s (68M cells/s, target 25M) but peak RSS 8.5 GB for ~3.3 GB of rows, so the update numbers include memory pressure. Two groups over TCP match one process. Steady 20k records/s with a grouped view: push to client p50 56 ms, p99 107 ms. Links: 2.8M rows/s to build flat batches, 2.2M rows/s (7.3 GB/s) over a loopback row link.
- **Memory during updates is about 2.6× the rows.** Old row versions live until the spine merges. Look at compaction and merge effort before a larger-than-RAM target.
- **Not measured one by one** (the target is met, so they wait for a profile that shows them): a store's copy of each row, the copy of each batch into its frame, a computed node's allocation for each output row (`Rows` is a `VecCollection`), the second arrangement of a join's right table, the row sender's read of dictionary columns, and a flume selector for each message on a role thread.
- **A feed cannot replay.** A new generation sees only the records that come after it starts. Sources that replay (Kafka from an offset) do not have this limit.
- **Later:** typed literals for dates and times, and the retention policy of append-only sources.
- **Step 15 questions:** the Rust client uses plain `u64` and `u32` IDs, not newtypes. The JSON codec of connectrpc is off.
- **Open question:** a durable cache of source state, for example Parquet on S3, so that a new generation restores a source and does not replay it from the start. The book lists durable storage as a non-goal, so this needs a decision first.

## Crates

| Crate | Contents | Heavy dependencies |
|---|---|---|
| `diff-table-data` | Schema types, the row format, dictionaries | none |
| `diff-table-plan` | The plan IR, the type checker, parameters, pruning | none |
| `diff-table-link` | Messages of the three links, flat batches, frames, the outbox, and the TCP transport | serde, postcard |
| `diff-table-compute` | Sources, the feed, the compiler, the node host, the row sender | timely, differential |
| `diff-table-coordinator` | The coordinator state machine | none |
| `diff-table-view` | The hub, bindings, stores, Arrow encoding | arrow |
| `diff-table-api` | The `.proto` files and the generated Connect code | connectrpc |
| `diff-table-server` | The client API of a view server, as an axum router | axum |
| `diff-table-client` | The Rust client | connectrpc |
| `diff-table` | The facade, and the assembly of roles into processes | |

## Plan

Do the steps in order. Each step ports its tests and updates the book. Run the checks in CLAUDE.md before each commit.

- [x] 0–10. The workspace, CI, the book, `diff-table-data`, `diff-table-plan`, `diff-table-link`, `diff-table-compute`, `diff-table-coordinator`, `diff-table-view`, `LocalCluster` with the oracle test, and built-in dataflows.
- [x] 11. **The client protocol.** The `.proto` files in `diff-table-api` with the plan round-trip test, the axum router in `diff-table-server`, and `diff-table-client`.
- [x] 12. **Many processes.** The TCP transport, `diff_table::net`, the timely mesh, and the tests on loopback TCP (the oracle runs there too). Fixed two old races that the TCP tests found: an early row link, and a viewport that moves in a tick that changed its old rows.
- [x] 13. **The apps.** The market source kinds, the views, the dashboard, both binaries, an end-to-end test of the views, and a book chapter. Checked by hand: four processes on loopback, and the headless demo. The dashboard's drawing has no test.
- [x] 14. **Benchmarks.** `apps/bench` with the `ingest` and `links` suites, a release profile (thin LTO, one codegen unit, unwinding panics), and an MSRV check in CI. The prototype's Kafka and WebSocket suites do not apply.
- [ ] 15. **Final audit.** Fresh subagents audit all code and tests against rust-skills, the API Guidelines, and our rules, and all prose against the writing rules of this project and of the user. The main agent checks each finding for false positives, and then we fix and audit again.
