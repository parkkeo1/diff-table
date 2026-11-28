# Sessions and viewports

Clients get rows through client sessions, and view servers get them through compute sessions. This chapter explains both kinds of session, and the path of one change.

```mermaid
flowchart LR
    K1["Client"] <-->|"client session"| V["View server"]
    K2["Client"] <-->|"client session"| V
    V <-->|"compute session"| C["Coordinator"]
    G["Worker groups"] -->|"rows of the compute session"| V
```

## Sessions between a view server and the coordinator

A view server talks to the coordinator in a **compute session**. In it, the view server defines plans, subscribes to nodes, and adds and removes bindings. When a compute session ends, the coordinator removes its bindings, its subscriptions, and its holds on nodes.

A **subscription** delivers the rows of a node to a view server: first every current row, and then the diffs of each tick. For each subscription, every worker runs an **export**: a small dataflow that imports the node's arrangement and sends its rows. If the node has parameters, the export sends only the rows of that view server's bindings.

Exports send their rows to the view server through their worker group's connection to it. Each connection has an **outbox**. When the view server reads slowly, rows wait in the outbox, and the outbox merges them. It sums the diffs of the same row, and it keeps only the latest progress. The outbox never makes a worker wait. If the outbox grows past its limit, the worker group ends the connection, and the view server starts again with new snapshots. `LocalConfig::outbox` and the configuration of `WorkerGroup` set the limit.

## Client sessions and viewports

A client talks to a view server in a **client session**. The session is one stream from the view server to the client. The first message on the stream gives the address of the view server, and the client sends its requests for the session to that address.

A **viewport** is what one client sees of one node: the node, the parameter values that the client chose, and the matching rows. Viewports with the same values share a binding. For each binding, the view server keeps the current rows in a **store**.

A viewport gets a **snapshot** of all its rows when its store is ready, and after that a diff for each tick. When a client changes the values of a viewport, the viewport keeps its old rows until the new store is ready. Then the client gets only the difference between the two. If the same tick also changed the old rows, the client gets a new snapshot instead.

## Ticks reach a session at once

A view server has one time for all its stores. It applies tick *t* when every subscription with a ready snapshot has progress past *t*. Then it sends each client session all the changes of that tick as one update. So the viewports of one client always agree. For example, a table of orders and a total of the same orders always show the same tick.

A subscription whose snapshot is not ready yet does not delay the time, and neither does a failed node. The workers finish every node of a tick before they start the next tick. So the subscriptions of a view server pass each tick at about the same moment.

## The path of a change

Here is what happens to one new record, from the source to the screen:

```mermaid
flowchart TB
    S["Source part"] -->|"diffs"| N["View nodes"]
    N --> E["Export"]
    E -->|"rows, then progress"| O["Outbox"]
    O -->|"row link"| St["Store in the view server"]
    St -->|"Arrow rows"| K["Client"]
```


1. A worker reads the record from its source part. The upsert source makes two diffs from it, which remove the old row and add the new row.
2. In the same tick, the diffs flow through every view node that reads the source.
3. The export of each subscribed node sends its diffs, and then its progress, to the view servers that subscribe.
4. When progress from every worker group passes the tick, the view server applies the tick to its stores.
5. The view server sends each session the diffs of the tick for all its viewports, as rows in the Arrow format.
6. The client applies the diffs, and the screen shows the change.

The view server encodes the rows of a change to Arrow once. Every viewport that shows the same change gets the same bytes, so a thousand clients on one page cost one encoding. Each batch has the key of each row in its first column, `__key`. A client uses the key to find the rows that a later diff removes or replaces. [The client protocol](../design/protocol.md) describes the messages.
