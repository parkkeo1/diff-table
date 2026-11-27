# Non-goals

This chapter lists what diff-table does not try to do. Unlike the known limits, these are choices of the design.

- **No SQL.** You describe views with plans, in Rust or with the protobuf messages of the client protocol. Applications can also write dataflows in Rust.
- **No durable storage.** diff-table keeps no checkpoints and no history of commands. A new timely computation gets its rows again from its sources.
- **No protocol between clusters.** Clusters meet only through their sources. If one cluster computes a result that others need, an application can write that result to an external system. The other clusters then read it as a source.
- **No integration with external databases.** diff-table is not a database, and it does not read from or write to one.
- **No runtime, configuration files, or connectors in the library.** The library crates are building blocks. Your application owns its async runtime, its configuration, its signals, its connectors, and the exporters of its logs and metrics. The binaries in this repository are examples of such applications.

We also stay close to the concepts of timely and differential dataflow: workers, arrangements, trace import, exchange, and frontiers. diff-table does not hide them behind a new model.
