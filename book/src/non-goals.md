# Non-Goals

The known limits are things we haven't gotten to yet. The items in this chapter are different. They're things diff-table deliberately doesn't try to do, because doing them would make it a different, bigger kind of system.

**No SQL.** You describe views with plans, either in Rust or with the protobuf messages of the client protocol. When plans aren't enough, an application can write dataflows in Rust.

**No durable storage.** diff-table doesn't keep checkpoints or a history of commands. When a new timely computation starts, it gets its rows from its sources again.

**No protocol between clusters.** Clusters only meet through their sources. If one cluster computes something that other clusters need, an application can write that result to an external system, and the other clusters can read it from there as a source.

**No integration with external databases.** diff-table isn't a database, and it doesn't read from or write to one.

**No runtime, configuration files, or connectors in the library.** The library crates are building blocks, and your application owns the rest: its async runtime, its configuration, its signals, its connectors, and wherever its logs and metrics go. The binaries in this repository are examples of such applications, not part of the library.

Finally, we try to stay close to the ideas of timely and differential dataflow: workers, arrangements, trace import, exchange, and frontiers. diff-table doesn't hide them behind a model of its own. If you already know those systems, you'll feel at home here, and if you learn diff-table, you'll have learned a good deal about them too.
