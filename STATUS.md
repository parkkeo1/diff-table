# Status

diff-table is the production form of the research prototype in `~/code/diff-data`. We do not move code across blindly. We review each part, and we design the crates again where the prototype's boundaries are not clean. This file holds our goals, the ways we differ from the prototype, our decisions, and the order of the work.

## Goals

- **A library first.** diff-table is a set of reusable building blocks that compose well and are easy to learn. Each crate has one concern and a clear API boundary. A library crate owns no runtime, config files, signals, or concrete connector. Applications own them.
- **Single process and multi-process, with one API.** A single process runs all the roles. A multi-process setup runs them in separate processes. In both setups, all the workers of a cluster form one timely computation.
- **Three roles.** The **coordinator** manages the graph and the sessions. There is one for each cluster, so it is a single point of failure, and that is acceptable for now. A **worker group** runs timely workers. A **view server** serves clients, and we run more of them for more clients.
- **Not tied to a connector.** We ship no Kafka connector and no Avro decoder. The concepts, docs, and logic do not depend on any one source kind.
- **Fast links between our processes.** They are Rust-native, with low latency and high throughput. Each link has one interface, and only its implementation changes between one process and many.
- **A language-agnostic client protocol.** The first client is in Rust. Other clients, for example Python and web, come later on the same protocol.
- **Same requirements as the prototype.** The data patterns, transforms, scale, and data assumptions of `diff-data/docs/PROJECT.md` stay. We write them again as clear feature docs, not as a research plan.
- **References:** Jane Street's [Incremental](https://github.com/janestreet/incremental) is a reference, but not a submodule. This repo has no ADRs.

## How we differ from the prototype

1. **The coordinator does control work, and it does not depend on timely.** In the prototype, every export's rows go from all workers to worker 0 through the control dataflow, then over the link to the coordinator. The coordinator merges them into events, adds dictionary strings, and buffers them in each session's outbox. Here, the coordinator never sees a row. It owns the catalog, plan checks, plan reuse, reference counts, sessions, binding IDs, the order of commands, failures, measures, generations, and the list of worker groups. It also stays the dictionary authority, as in the prototype (see Decisions).
2. **Rows go straight from workers to view servers.** Each worker group sends its share of each subscription to each view server that subscribes. It sends the rows, the dictionary strings they use, and its progress. A view server applies a tick when every worker group of the generation reports progress past it. The outbox moves to the worker group's connection to each view server, and it never blocks a timely worker.
3. **The core state machines do no I/O.** The coordinator and the view server's hub hold state and decide, and transports and runtimes wrap them. The prototype did this for the hub only.
4. **Each protocol is in one place.** The prototype spreads its message types over `engine::link`, `view::compute`, the protobuf in `wire`, and conversion code in the services. Here, each boundary has one set of types.
5. **One set of schema types.** The prototype has both `plan::DType` and `row::ColumnType`. Here, one base crate owns them.
6. **The memory source becomes a general feed.** An application pushes rows into a **feed**, for example from its own Kafka consumer. So an application can ingest data without writing a source kind.
7. **The client protocol is language-agnostic, not a custom WebSocket protocol made for Python.** It is ConnectRPC, so any language can generate a client from its `.proto` files.
8. **The links between our own processes are Rust-native.** They use no gRPC, no protobuf, and no ConnectRPC, only our own Rust message types (see Decisions).
9. **The docs are an mdBook**, not planning documents and ADRs.
10. **The demos use a Rust client and a ratatui TUI**, not a Python dashboard.

## Scope of the first version

- **Sources:** upsert sources and the feed. Append-only sources come later, with a retention policy that we decide then.
- **Joins:** we port the prototype's lookup join, which matches each row with at most one row of a second table. General joins come later, and they replace it.
- **Built-in Rust dataflows:** an application can define dataflows in Rust with normal timely and differential operators. Each one is published as a node that client views can read. The trait lives in `diff-table-compute`, and we build it after the single-process assembly.
- **Lists and maps:** we store them and show them, with few operations. We add operations later. Timely and differential put no limit on the data types, so the work is in our row format, our expression evaluator, and our Arrow encoding.
- **Plan language:** builders in the style of Polars, as in the prototype. Clients in other languages, such as Python, come later, and they build the same protobuf plans.
- **Time:** each cluster sets its tick interval, for example 100 ms to 500 ms.

## Decisions

- **Internal links.** A link is a pair of typed flume channels, with Rust enums as messages. It is not a trait. In one process, nothing encodes the messages. Between processes, a transport connects the channels of each end to a tokio TCP connection, with length-prefixed frames and a version handshake. So the roles have one code path. Every process of a cluster runs the same build. The book chapter "Links between the roles" has the design.
- **The three links:** the **control link** (view server and coordinator), the **cluster link** (worker group and coordinator), and the **row link** (worker group and view server). The view server opens its row links, to the row addresses that the coordinator gives it when its compute session opens.
- **Commands go to one worker group.** The coordinator sends numbered commands only to the worker group of timely worker 0. A control dataflow copies them to every worker in order and brings the reports back, as in the prototype.
- **Serialization of control messages: postcard.** It is serde-based, actively maintained, and widely used. bincode is unmaintained since its 3.0.0 release in December 2025, and timely still uses bincode 1.3 internally. Control messages are few, so the format is not on the hot path.
- **Serialization of rows: our own flat batch.** A batch holds the times, the diffs, the offsets, and one buffer of key and row bytes. Our rows are already bytes, so encoding is a copy, and decoding takes slices of one `Bytes` buffer, with no allocation for each row. rkyv is the alternative if benchmarks show a need.
- **Client protocol: ConnectRPC.** It applies only to the protocol between clients and view servers, never to the links between our own processes. We use the official `connectrpc` crate (connectrpc/connect-rust). It is Tower-based, it mounts in axum, and it passes the full Connect conformance suite. It also serves gRPC and gRPC-Web clients from the same handlers.
- **Code generation for the client protocol.** We follow [Generating code at build time](https://connectrpc.com/docs/rust/getting-started/#generating-code-at-build-time). We add the build dependency with `cargo add --build connectrpc-build`, and `build.rs` calls `.use_buf()`, which runs `buf build` for the descriptors. So the Buf CLI must be on `PATH`. We use no `buf generate` and no local protoc plugins.

  ```rust
  // build.rs
  fn main() {
      connectrpc_build::Config::new()
          .files(&["diff_table/v1/view.proto"])
          .use_buf()
          .include_file("_connectrpc.rs")
          .compile()
          .unwrap();
  }
  ```

  The library code includes the generated code with `pub mod proto { connectrpc::include_generated!(); }`.
- **Plans have one internal form and one public form, and neither is JSON.** The Rust IR in `diff-table-plan` is the source of truth for the type checker, plan reuse, and the compiler. Internal links send the IR itself with serde and postcard, with no extra model. The client protocol has its own protobuf messages for plans in `diff-table-api`, and the view server converts them to the IR once, at the edge. So the IR can change without a break for clients.
  - In the prototype, the IR's serde shape was the public JSON format, with untagged literals for Python. A non-self-describing format cannot read that, so the internal link wrapped each plan as JSON inside bincode. We do not do this.
  - The plan protobuf mirrors the IR one to one, with a `oneof` for each Rust enum. Exhaustive matches in both directions and a round-trip property test (IR to proto to IR) keep the two forms the same. `buf breaking` checks compatibility before a release.
  - The IR uses no serde features that only self-describing formats read, such as `untagged`, `flatten`, or `serde_json::Value`. Bindings carry typed literals, not JSON bytes.
  - The Rust client depends on `diff-table-plan`, so Rust users build plans with the IR's typed builders, and the client converts them to protobuf. Other languages build the generated messages. We do not use Substrait, because it cannot express parameters, bindings, or pages.
- **Shape of the client API.** A session is one server-streaming call that carries events: snapshots, diffs, progress, status, and errors. Viewports change through unary calls on the session. Browsers and HTTP/1.1 support these two call types, but not client or bidirectional streaming. Rows travel as Arrow IPC in `bytes` fields.
- **The row path.** Each pair of a view server and a worker group has one connection, and all the subscriptions between them share it. A subscription starts with a request to the coordinator, which tells the worker groups to send its rows to that view server.
- **A session sees each tick at once.** A view server holds tick *t* until every node that a session shows has progress past *t*. Then it sends the session all the diffs of that tick as one update. So the viewports of one client always agree. Only viewports whose snapshot is ready take part, a failed node leaves the group, and one session never waits for another.
- **Many view servers.** Each view server is its own HTTP server, with its own host and port. The first message on a session stream gives the client the address of its view server, and the client sends the session's unary calls there. A load balancer only spreads new sessions, and it needs no sticky routing.
- **The coordinator is the dictionary authority.** Each process keeps the strings that it has seen, and the same string has the same dense `u32` ID in every process. When a worker group meets a string or an ID that it has not seen, it asks the coordinator, and keeps the answer. This happens mostly while a table loads, because only strings with few values use dictionaries. It is the one job of the coordinator that is near the data. Later, we can move the authority to its own process, which scales on its own. The link trait keeps that change small. We use no key-value store, because the problem is agreement across the cluster, not storage, and we keep no durable state.
- **Channels: flume.** In-process links use flume, which works from timely's threads and from tokio tasks.
- **Failures on the row path.** When a row connection breaks, the view server treats it as a lost session. It connects again, subscribes again, and gets a new snapshot. Each connection has an outbox, as in the prototype. The outbox merges the rows that wait, and it ends the connection when it grows past a limit.
- **Backpressure on sources.** A feed is bounded. When it is full, a push waits, so the application slows its upstream source, such as a Kafka consumer, and memory does not grow. A metric shows the backlog.
- **Faults and costs, as in the prototype.** A view that panics fails alone, and the coordinator drops it and the nodes that read it. Each worker reports the time and the records of each view, and the coordinator adds them up.
- **Slow views are a known limit of the first version.** A tick waits for every view, so a slow view slows the other views on the same workers. Fault containment, cost measures, and separate clusters for heavy views reduce the effect. We design real isolation later.
- **Generations, as in the prototype.** When a worker group leaves, the coordinator ends the timely computation and starts a new one, which gets its rows again from the sources. View servers connect again and get new snapshots. Tolerance of lost workers comes later (see the book's section on limits).
- **No quotas or admission control yet.** The book records this as a known gap.
- **Terms.** We keep the prototype's terms: node, source node, view node, binding, viewport, export, tick, generation, worker group, and coordinator. The book defines each one clearly, in the style of the Rust Book and the Rust API Guidelines.
- **No security for now.** Internal links use plain TCP. The client API has no auth. Applications get the middleware of axum and tower, and we add nothing more.
- **Observability.** Libraries emit logs through `tracing` and metrics through `metrics`. Applications install the subscriber and the exporters, for example OpenTelemetry.
- **Versions.** We follow semver, but we do not publish to crates.io until the implementation is complete. Every crate has `publish = false` until then.
- **CI: GitHub Actions, only inside the free tier.** One Linux job runs fmt, clippy, and tests, with a cache, a timeout, and runs cancelled by newer pushes. The free tier of a personal account gives $12 of compute each month for private repos, which is about 2,000 minutes of a 2-core Linux runner. Public repos run free. GitHub blocks jobs when the free compute is spent, if the account has no payment method. With a payment method, a budget of $0 with "Stop usage when budget limit is reached" does the same.
- **Multi-process tests.** Tests start a coordinator, many worker groups, and view servers in one test process, on loopback TCP. So `cargo test` covers the multi-process path.
- **Row format.** We keep the prototype's row format, and we review it when we port it. Differential's `columnar` module is still experimental, so we do not build on it yet.
- **Docs: an mdBook in `book/`.** The book holds the guide and the concepts, and rustdoc holds the API reference. A small crate includes each chapter as a doc comment, so `cargo test` compiles every code sample, as timely and differential do.
- **Binaries in `apps/`:** `diff-table-demo` runs every role in one process with the TUI. One `diff-table` binary has the subcommands `coordinator`, `worker`, and `view-server` for the multi-process setup, and a TUI binary connects to any view server.
- **Demo data:** a generator of options `orders` and `greeks`, as in the prototype's demo, with a live lookup join of the two. It is also the reference example of a source kind.

## Notes from the work

These are decisions and findings from the steps so far. Later steps must apply them.

- **Step 3, schema types.** A `Column` holds a `Field` (name, logical `DataType`, nullable) and its `Encoding`. This replaces the two lists of the prototype. `Encoding::of` gives the default encoding of a type, and `Encoding::with_dictionary` puts every text position of a column in one dictionary.
- **Step 3, dictionaries.** A `DictionaryId` names each dictionary in the cluster, in place of the column number in the dictionaries of one source. So any column of any node, such as both sides of a join, can use any dictionary. The coordinator gives these IDs. Calls to a `DictionaryAuthority` return a `Result`, not a panic, and the texts are `Arc<[u8]>`, shared by the map and the list of IDs. `Dictionary::learn` records a pair that arrives with rows, for view servers.
- **Step 3, enums.** A row stores an `Enum` as the index of its symbol, with the `Int` encoding, so enums sort in the order of their symbols. The prototype stored them as text. The compiler port (step 6) must follow this.
- **Step 3, lists and maps.** `Encoding::List` and `Encoding::Map` nest to any depth, with a null bitmap for the elements. They replace `FloatList` and `DictFloatMap`.
- **Audit against rust-skills.** serde is a normal dependency of the data crate, not a feature, because every role sends these types over links (an exception to `api-serde-optional`). Only the error enums are `#[non_exhaustive]`. The core enums stay exhaustive, so a new variant fails the build in each crate that must handle it (`pat-exhaustive-enum`). A check against `rust-smart-pointers` found no changes to make. `Box` appears only where the type is recursive (`Encoding`, `DataType`) or owns a trait object (the source of an authority error). `Arc<[u8]>` shares each dictionary text between the map and the ID list, and nothing changes it. A dictionary is shared by threads and changes, so it uses an `RwLock`, because reads far outnumber writes. Nothing uses `Rc` or `RefCell`.
- **Step 4, plans.** The plan crate uses the `DataType` and `Field` of the data crate, so the project has one set of types. It has no JSON. `Literal` is a tagged enum, and postcard encodes plans, binding values, and plan keys.
- **Step 4, binding values.** `BindingValues` holds the encoded values of one binding. Equal values have equal bytes: an integer for a float parameter becomes a float, -0.0 becomes 0.0, and each NaN becomes one NaN. A value for an `Int32` parameter must fit in 32 bits.
- **Step 4, plan keys.** `Plan::key` replaces each parameter name with its position, leaves out the name and the defaults, and encodes the result with postcard. The prototype did this by editing JSON values.
- **Step 4, errors.** Each type error is its own variant of `ErrorKind`, with the types in fields, in place of one variant with a message. The checker makes the place string of an error only when the error happens.
- **Step 4, removed.** The golden JSON files shared with the Python client are gone, because the public form of a plan is protobuf (step 11). The round-trip test of step 11 takes their place. The `BindingUpdate` alias moves to the compute crate, because its shape belongs to differential.
- **Open for step 6: enum parameters.** A parameter value for an enum is a string, but a row stores an enum as the index of its symbol. The compiler must map the string to its index once for each binding.
- **Later: typed temporal literals.** A literal for a date or a time is an integer in the units of its type, as in the prototype. Typed literals for dates and times can come with the client libraries.
- **Step 5, strings on the row link.** A worker group sends the text of each dictionary ID before the first row that uses it, and it records the IDs that it sent on each row link. To find the IDs in a batch, the outbox reads the dictionary columns of each row. Step 14 measures this cost.
- **Step 5, progress.** A worker group sends progress for a node when all its workers pass a time. A view server applies a tick when every worker group passes it.
- **Step 5, the link crate.** `diff-table-link` has the messages of the three links, the IDs, `FlatBatch` and its builder, the frames and the handshake with no I/O, the outbox, and in-process links as pairs of flume channels. The TCP transport comes in step 12, and it only connects these pieces to sockets.
- **Step 5, the outbox merge.** The outbox does no work while the view server keeps up. When the batches of a node grow past a limit, it merges them in one sort. Changes before the waiting progress of the node take one time below it, and later changes keep their times. So a merge never moves a change across a progress that the view server has not seen. A property test checks that a view server sees the true rows at each progress, and a test with a broken rule makes it fail.
- **Open for step 6: the row sender.** The worker group needs a sender between its workers and each outbox. It tracks the strings that it sent on each row link, and it sends the progress of a node when all its workers pass a time.
- **Open for step 7: binding IDs.** A view server gives its own binding IDs, but the commands to workers need IDs that are unique in the cluster. The coordinator maps each pair of a session and a binding to a cluster ID, and an export with the scope `Bindings` keeps only the bindings of its session.
- **Open for step 12: one copy for each batch.** The TCP transport copies each batch into its frame. Vectored writes can remove this copy if benchmarks show the need.
- **Open for steps 9 and 12: opening row links.** A view server opens its row links by the addresses in `Opened`. In one process, it needs a registry that maps each address to the worker group's end. Over TCP, it connects to the address.
- **Finding: dictionary lookups on the hot path.** `Dictionary::intern` takes a read lock on each call, and a read lock writes to shared memory. When many workers intern each source row, they contend on that lock. Step 6 must give each worker a local cache of IDs in front of the shared dictionary, so the lock is taken only for strings that are new to that worker. Step 14 measures it.
- **Hot paths.** Code that runs once for each row must not allocate, clone an `Arc`, take a lock, or make a `dyn` call. The state of an operator belongs to one worker thread, so it needs no `Arc` and no lock. The `rust-smart-pointers` skill lists the costs.
- **Step 3, row writer.** `RowWriter` keeps one buffer, lends each row as `&[u8]`, and reuses the buffer after `clear`. The prototype allocated a `Vec` for each row and then shrank it, which could copy the row.
- **Step 6, where rows live.** A trace batch keeps its keys in one flat buffer (`ByteStrings`), and each row is an `Arc<[u8]>` that the batches share. A source writes its changes into `Updates`, and our own `RowBatcher` builds batches from them, so the only allocation for each record is its new row. We measured three layouts with `cargo bench -p diff-table-compute --bench upsert`, using 500k keys, rows of 800 bytes, 1M updates, and ticks of 100k records, on one worker of an M-series Mac. Rows in a flat buffer, as the keys are, needed 2.7 times the peak memory and made updates 25% slower, because each spine merge copies every row and keeps its inputs alive. The prototype's layout (`Vec<u8>` keys, `Arc<[u8]>` rows) gave 2.2M loads per second, 0.62M updates per second, and a peak of 839 MiB. Ours gave 2.6M to 2.9M loads per second, 0.73M updates per second, and a peak of 808 MiB.
- **Hot-path rules and this layout.** A merge clones the `Arc` of each row. That is one uncontended atomic add on one worker thread, which costs much less than a copy of the row. We also measured `Rc<[u8]>` rows on the same benchmark. Updates ran at 0.73M to 0.75M per second against 0.73M for `Arc`, which is within the noise, and the peak memory was the same. So we keep `Arc`, because rows must also move between workers and to the row senders.
- **Differential version.** We pin `differential-dataflow = "=0.26.1"` and use `timely = "0.32"`, the newest releases. The exact pin matches the submodule in `refs/`, because our trace layout and batcher use the internal traits of differential.
- **Step 6, sources and the feed.** The source contract keeps the prototype's three rules, but a poll must not wait for records at all, because each cluster ticks at a fixed interval. `Records` holds the upserts of a tick, with the keys in one buffer and each row as a `Row`. The feed replaces the memory source. A producer makes each `Row` on its own thread, before it takes the lock of a partition. A worker takes all the records of a partition with one swap of buffers, so it takes one lock for each partition and tick, and the upserter gets the records with no copy. The prototype's idle wait, `max_batch`, and the source metrics are gone. Metrics come back with the node host.
- **Step 6, the compiler core.** The evaluator and the fused row operations are ported: source, filter, select, with_columns, drop, and rename. A view that only reads a node shares the arrangement of that node, with no copy. Each row program owns its buffers and a `DictCache`, a local cache of dictionary texts and IDs in front of the shared dictionary, so a row takes no lock and clones no `Arc`. A comparison of a dictionary column with a string literal compares IDs, and a comparison of an enum with a string literal compares symbol indexes. Both find the ID or the index once, when the plan compiles. A view keeps the dictionaries of its columns, because dictionary IDs are the same in every process and every node. The prototype turned the dictionary columns of a join into bytes. The lookup join and plan pruning come next.
- **Step 6, group by.** One operator does all the aggregations. Before the exchange, each input row becomes a group key and a contribution, as two byte strings, with no copy of the row. After the exchange, the operator applies each tick's contributions to the group states and writes each changed group's row. The prototype used two operators: `count_total` with a vector diff, then a `reduce` that joined the parts. Now there is no arrangement of the parts and no second trace. A group keeps its last output row as a shared `Row`, so a retraction copies nothing. `first` and `last` follow row-key order, as in the prototype. The plan crate's docs said "order of arrival", which no incremental engine can keep, because a delete cannot find when its row arrived. The docs now say row-key order.
- **Step 6, parameters and bindings.** A node whose row logic reads a parameter crosses its rows with the bindings of the view, as in the prototype. Each output key starts with the binding ID, and later nodes are bound. The prototype's cross copied each changed key, and cloned each changed `Row`, into a buffer until both inputs passed the tick. On a load tick, that copies every key. The new cross holds the arranged batches and reads them in place when the bindings pass their times. So it allocates nothing for each row, and in the usual case of one tick for each batch, it reads each batch once. Enum parameter values become symbol indexes once for each binding. Bindings are `(BindingId, BindingValues)` pairs, and values that do not decode fail the view.
- **Step 6, sort and slice.** A page has two stages, as in the prototype. Each worker keeps the top `offset + len` rows of each partition, and one worker for each partition ranks the union. The first stage reads the input batches in place, as the cross does, and walks the values of each key twice, removals first, so it needs no buffer. A removal writes its sort key into a scratch buffer, so only an insert allocates. The stage applies one tick at a time, so the tops that it sends at each tick are right for that tick. A page needs an arranged input, so a page over computed rows, for example over a group by, arranges them first. That trace shares its rows with the group states, so it costs keys and pointers.
- **Step 6, many workers.** An oracle test runs a group by, pages, a page of groups, a parameter, and a page for each binding over three ticks, on 1, 2, and 3 workers, and requires equal rows. Before it, every compiler test ran on one worker, so no exchange or broadcast ran.
- **Open for step 8: borrowed values.** `Layout::value` builds an owned `Value`, which allocates for bytes, lists, and maps. The Arrow encoder of the view server must not do that for each row. It needs borrowed reads, such as an iterator over the elements of a list. We add them when step 8 needs them.
- **Deferred.** The row benchmarks of the prototype, a release profile with LTO, and a CI check of the MSRV come with step 14.

## Proposed crates

| Crate | Contents | Heavy dependencies |
|---|---|---|
| `diff-table-data` | Schema types, values, the row format, dictionaries | none |
| `diff-table-plan` | The plan IR, expressions, the type checker, parameters | none |
| `diff-table-link` | Internal message types, link traits, in-process links, and the TCP transport behind the feature `tcp` | serde, tokio (`tcp`) |
| `diff-table-compute` | Sources, upsert, the feed, the compiler, the node host, the control dataflow, the worker group's row streams | timely, differential |
| `diff-table-coordinator` | Catalog, plan reuse, sessions, generations, the worker group list, the dictionary authority | none |
| `diff-table-view` | The hub, bindings, stores, Arrow encoding | arrow |
| `diff-table-api` | The client protocol: `.proto` files and the generated Connect code | connectrpc |
| `diff-table-server` | The client API of a view server, as an axum router | axum |
| `diff-table-client` | The Rust client: sessions, viewports, rows as Arrow batches | connectrpc |
| `diff-table` | The facade, and the assembly of roles into processes | |

## Plan

Do the steps in this order. Each step ports its tests with its code, and it updates the book where the design is new or has changed. Before each commit, run the checks in CLAUDE.md. When you finish a step, check it off here.

- [x] Set up the workspace skeleton.
- [x] 1. **CI.** Add one GitHub Actions workflow that runs fmt, clippy, and the tests on Linux. Keep it inside the free tier: a cache, a timeout, newer pushes cancel older runs, and changes to the Markdown files at the repo root do not start a run.
- [x] 2. **The book.** Set up the mdBook in `book/`, and the crate that compiles its code samples with `cargo test`. Write the overview chapters from the prototype's PROJECT.md: the features, the data model, the data patterns, the scale and data assumptions, the terms and concepts, the known limits, and the non-goals. Add the book and the link to Incremental to CLAUDE.md.
- [x] 3. **`diff-table-data`.** Port the row format and the dictionaries, with the dictionary authority as a trait. Merge `plan::DType` and `row::ColumnType` into one set of schema types. Make list and map types general enough to store and show.
- [x] 4. **`diff-table-plan`.** Review the plan IR and the builders in the style of Polars, then port them. Remove the serde features that only JSON can read, and use typed literals for bindings.
- [x] 5. **The design of `diff-table-link`.** Write the design in the book first: the messages and traits of the three boundaries, the direct row path, the flat batch, the version handshake, and the outbox of each row connection. Then build the message types and the in-process links on flume.
- [ ] 6. **`diff-table-compute`.** Port the worker side of the prototype's engine: the source contract, upsert, the bounded feed, the compiler with the lookup join, the node host, the control dataflow, faults, and measures. Exports send their rows to view servers, not to the coordinator. Each cluster sets its tick interval.
- [ ] 7. **`diff-table-coordinator`.** Port the coordinator as a state machine with no I/O, no timely, and no rows. It owns the catalog, plan checks, plan reuse, reference counts, sessions, binding IDs, failures, measures, and the dictionary authority.
- [ ] 8. **`diff-table-view`.** Port the hub as a state machine with no I/O. Each session sees each tick at once, and a broken row connection starts the session again with new snapshots.
- [ ] 9. **One process.** Assemble all roles in one process in the facade, on in-process links. Add the test harness and the oracle test.
- [ ] 10. **Built-in Rust dataflows.** Add the trait in `diff-table-compute`, and publish each dataflow as a node that client views can read.
- [ ] 11. **The client protocol.** Write the `.proto` files in `diff-table-api`, with plans as protobuf messages and a round-trip test against the IR. Serve the API in `diff-table-server` as an axum router, and build `diff-table-client`.
- [ ] 12. **Many processes.** Add the TCP transport behind the feature `tcp`, and the multi-process assembly: worker groups join, generations, the worker group list, and row streams between processes. Add the multi-process tests on loopback TCP.
- [ ] 13. **The apps.** Build the generator of `orders` and `greeks` as a source kind, the single-process demo with the ratatui TUI, the `diff-table` binary with its three subcommands, and the TUI binary.
- [ ] 14. **Benchmarks.** Port the benchmark suites, check the scale targets of the book, and measure the link formats.

## Open questions

1. **The retention policy of append-only sources.** We decide it when we build them.
