# Glossary

**Arrangement**: A node's rows held in memory, indexed by key. Other nodes read it without copying. See [Nodes](./concepts/nodes.md#arrangements).

**Base node**: A source node or built-in dataflow. Every worker group builds the same base nodes in the same order. See [Sources](./guide/sources.md#base-nodes).

**Binding**: One set of values for a node's parameters. Viewports with the same values share one. See [Views](./guide/views.md#parameters).

**Built-in dataflow**: A node written in Rust with timely and differential operators. See [Sources](./guide/sources.md#built-in-dataflows).

**Catalog**: The list of base nodes and published views, with their schemas.

**Client session**: A client's connection to a view server. See [Clients](./guide/clients.md).

**Cluster**: One coordinator, its worker groups, and the view servers connected to it. See [Clusters](./guide/clusters.md).

**Compute session**: A view server's session with the coordinator. See [Sessions](./concepts/sessions.md#compute-sessions).

**Coordinator**: The role that manages the graph, the catalog, sessions, and dictionaries. It never touches rows.

**Diff**: The addition or removal of one row at one time. See [Changes and Time](./concepts/changes-and-time.md#diffs).

**Dictionary**: The values of a string column with few distinct values, each with a small integer ID. See [The Data Model](./concepts/data-model.md#strings-and-dictionaries).

**Dictionary authority**: The one place that hands out dictionary IDs, which is the coordinator.

**Export**: The dataflow on each worker that sends a subscribed node's rows to a view server.

**Feed**: A source node that your code pushes rows into. See [Sources](./guide/sources.md#feeds).

**Flat batch**: The format of rows on a row link between processes. See [Links](./reference/links.md#rows).

**Frontier**: Timely dataflow's name for the set of times that can still change.

**Generation**: One timely computation across all the worker groups of a cluster. See [Roles and Clusters](./concepts/roles.md#generations).

**Key**: The value that identifies a row within a table.

**Link**: A pair of typed channels between two roles. See [Links](./reference/links.md).

**Lookup join**: A join that matches each row with at most one row of another table, by that table's key. See [Views](./guide/views.md#joins).

**Node**: A table in a cluster's graph, run as a differential dataflow on every worker. See [Nodes](./concepts/nodes.md).

**Outbox**: Where a worker group holds and merges rows for a view server that reads slowly. See [Links](./reference/links.md#the-outbox).

**Page**: A range of rows from a sorted table. See [Views](./guide/views.md#pages).

**Parameter**: A value in a plan that each viewer sets. See [Views](./guide/views.md#parameters).

**Partition**: A slice of a source's records. Each worker reads its share of the partitions.

**Plan**: The description of a view. See [Views](./guide/views.md#plans).

**Plan key**: A plan with its view name and parameter names and defaults left out. Plans with equal keys share a node.

**Progress**: A promise that every diff before some time has been sent. See [Changes and Time](./concepts/changes-and-time.md#progress).

**Published name**: The name a view is published under, which puts it in the catalog. See [Views](./guide/views.md#publishing).

**Role**: One of the three jobs in a cluster: coordinator, worker group, or view server.

**Row format**: diff-table's compact byte layout for keys and rows. See [Types and Rows](./reference/types.md#the-row-format).

**Source contract**: The rules every source kind must keep. See [Sources](./guide/sources.md#source-kinds).

**Source kind**: Code that reads a source's data on each worker. See [Sources](./guide/sources.md#source-kinds).

**Source node**: A node that brings data in from outside.

**Store**: A view server's copy of the current rows of one binding.

**Subscription**: A view server's request for a node's rows. See [Sessions](./concepts/sessions.md#compute-sessions).

**Tick**: One step of a cluster. All the changes of a tick reach a client together. See [Changes and Time](./concepts/changes-and-time.md#ticks).

**Time**: A tick's number, carried by every diff from that tick.

**Trace import**: Reading another node's arrangement without copying it.

**Upsert source**: A source that keeps the latest row for each key and turns each record into diffs.

**View**: A table computed from other tables and kept up to date. See [Views](./guide/views.md).

**View server**: The role that serves clients.

**Viewport**: What one client sees of one node: the node, its parameter values, and the matching rows.

**Worker group**: The role that runs timely workers.
