# Sessions and Viewports

In this chapter, we'll follow rows out of the workers and onto a client's screen. Two kinds of session carry them: view servers get rows through _compute sessions_ with the cluster, and clients get rows through _client sessions_ with a view server.

```mermaid
flowchart LR
    K1["Client"] <-->|"client session"| V["View server"]
    K2["Client"] <-->|"client session"| V
    V <-->|"compute session"| C["Coordinator"]
    G["Worker groups"] -->|"rows of the compute session"| V
```

## Compute Sessions

Each view server opens one compute session with the coordinator, and within it, defines nodes, subscribes to them, and adds and removes bindings on behalf of its clients. When the session ends, the coordinator removes its bindings, subscriptions, and holds on nodes, so nothing is left running for a view server that's gone.

Rows reach the view server through _subscriptions_. A subscription sends every current row of a node first, then the diffs of each tick. To do that, every worker runs an _export_ for the subscription: a small dataflow that imports the node's arrangement and sends its rows. For a node with parameters, the export sends only the rows of that view server's bindings.

Exports send rows over their worker group's connection to the view server, through an _outbox_ that merges rows while a slow view server catches up. See [Links](../reference/links.md#the-outbox).

## Stores

On the client side, each viewport shows one node with the parameter values the client chose. Viewports with the same values share a binding, and for each binding the view server keeps the current rows in a _store_. When a viewport opens, it gets a snapshot from its store, then a diff for each tick.

A viewport whose values another viewport already uses doesn't ask the workers for anything.

## One Time per View Server

Rather than keep a time for each store, we have each view server keep one time for all of them. It applies tick *t* only when every subscription with a ready snapshot has progress past *t*, and then sends each client session all of that tick's changes as one update. That way all the viewports of one client show the same tick, such as a table of orders and a total of those orders.

Two things don't hold the time back: a subscription whose snapshot isn't ready yet, and a failed node. In practice, every subscription passes a tick at about the same moment, because workers finish every node in a tick before starting the next one.

## The Path of a Change

Let's put it all together and follow one new record from a source to the screen:

```mermaid
flowchart TB
    S["Source part"] -->|"diffs"| N["View nodes"]
    N --> E["Export"]
    E -->|"rows, then progress"| O["Outbox"]
    O -->|"row link"| St["Store in the view server"]
    St -->|"Arrow rows"| K["Client"]
```

1. A worker reads the record from its source part, and the upsert source turns it into two diffs: one removes the old row, and one adds the new row.
2. In the same tick, the diffs flow through every view node that reads the source.
3. The export of each subscribed node sends its diffs, then its progress, to the view servers that subscribe to it.
4. Once progress from every worker group passes the tick, the view server applies it to its stores.
5. The view server sends each session the tick's changes for all its viewports, as rows in the Arrow format.
6. The client applies them.

The view server encodes the rows of a change to Arrow once, and every viewport that shows the same change gets the same bytes.

A thousand clients on one page cost a single encoding.
