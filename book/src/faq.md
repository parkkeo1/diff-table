# FAQ

## Is diff-table a database?

No. It keeps views of live data in memory and sends their changes to clients. It doesn't read from or write to a database, and it has no query language for ad hoc reads.

## Does it store anything on disk?

No. diff-table keeps no checkpoints and no history of commands. When a new timely computation starts, after a restart or a lost worker group, it reads its rows from its sources again. If you need data to survive, keep it in a source that can replay it.

## Can I use SQL?

No. You describe views with plans, either in Rust or as the protobuf messages of the client protocol. When plans aren't enough, you can write a [built-in dataflow](./guide/sources.md#built-in-dataflows) in Rust.

## Does it come with connectors?

No. You push rows into a [feed](./guide/sources.md#feeds) from your own code, or write a source kind. The library doesn't depend on any particular message system.

## Why doesn't the library have a runtime or config files?

diff-table is a library of building blocks, so your application owns the rest: its async runtime, configuration, signals, connectors, and where logs and metrics go. The binaries in this repository are examples of such applications, not part of the library.

## Can two clusters share results?

Not directly. Clusters only meet through their sources. If one cluster computes something others need, your application can write it to an external system, and the other clusters can read it from there.

## How fresh is the data?

A change reaches clients when its tick ends, so latency is mostly the tick interval, 100 ms by default. See [Clusters](./guide/clusters.md#ticks).

## Can a browser connect?

Yes. The protocol uses [ConnectRPC](https://connectrpc.com), which works in browsers as well as over HTTP/1.1 and HTTP/2. Rows arrive as Arrow IPC streams.

## What happens if a machine dies?

The cluster starts a new generation once every worker group is back, and clients get fresh snapshots. See [Faults](./guide/faults.md#lost-worker-groups).

## Why does one slow view slow down the others?

A tick ends only when every view on the workers has caught up. Real isolation is planned. Until then, see [Faults](./guide/faults.md#slow-views).

## How does it relate to timely and differential dataflow?

diff-table is built on them and stays close to their ideas: workers, arrangements, trace import, exchange, and frontiers. It adds what an application needs around them: typed tables, plans, roles that run in one process or many, and a client protocol.
