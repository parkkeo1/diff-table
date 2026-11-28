# Sessions and Viewports

We've seen how a cluster keeps its nodes up to date. Now let's follow the rows out of the cluster and onto someone's screen. Two kinds of session carry them there: view servers get rows through compute sessions, and clients get rows through client sessions.

```mermaid
flowchart LR
    K1["Client"] <-->|"client session"| V["View server"]
    K2["Client"] <-->|"client session"| V
    V <-->|"compute session"| C["Coordinator"]
    G["Worker groups"] -->|"rows of the compute session"| V
```

## Sessions Between a View Server and the Coordinator

A view server talks to the coordinator in a _compute session_. Within it, the view server defines plans, subscribes to nodes, and adds and removes bindings. When the compute session ends, the coordinator cleans up after it: it removes the session's bindings, its subscriptions, and its holds on nodes.

A _subscription_ delivers a node's rows to a view server: first every current row, then the diffs of each tick. For each subscription, every worker runs an _export_, which is a small dataflow that imports the node's arrangement and sends its rows. If the node has parameters, the export only sends the rows of that view server's bindings.

Exports send their rows over their worker group's connection to the view server, and each of those connections has an _outbox_. What happens when a view server falls behind? The rows wait in the outbox, and the outbox merges them while they wait. It adds up the diffs for the same row, and it keeps only the latest progress. The point is that a worker never has to wait for a slow view server. If the outbox grows past its limit anyway, the worker group closes the connection, and the view server starts over with fresh snapshots. You set that limit with `LocalConfig::outbox`, or in the configuration of a `WorkerGroup`.

## Client Sessions and Viewports

On the other side, a client talks to a view server in a _client session_. The session is one long stream of events from the view server to the client. Its first event tells the client the address of the view server, and that's where the client sends its requests for the session.

A _viewport_ is what one client sees of one node: the node itself, the parameter values the client chose, and the rows that match. Viewports with the same values share a binding, and for each binding, the view server keeps the current rows in a _store_.

Once its store is ready, a viewport gets a _snapshot_ of all its rows, and after that a diff for each tick. Changing a viewport's values doesn't blank the screen. The viewport keeps its old rows until the new store is ready, and then the client gets just the difference between the two. The one exception is when the same tick also changed the old rows. In that case, the client gets a new snapshot instead.

## Ticks Reach a Session All at Once

A view server keeps a single time for all of its stores. It applies tick *t* only when every subscription with a ready snapshot has progress past *t*, and then it sends each client session all of that tick's changes as one update. This means the viewports of one client always agree. A table of orders and a total of those same orders will always show the same tick, so you'll never see a total that doesn't match the rows next to it.

Two things don't hold the time back: a subscription whose snapshot isn't ready yet, and a failed node. In practice, the subscriptions of a view server pass each tick at about the same moment anyway, because the workers finish every node in a tick before they start the next one.

## The Path of a Change

Let's put it all together and follow one new record from the source to the screen:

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
3. The export of each subscribed node sends its diffs, and then its progress, to the view servers that subscribe to it.
4. Once progress from every worker group has passed the tick, the view server applies the tick to its stores.
5. The view server sends each session the tick's diffs for all its viewports, as rows in the Arrow format.
6. The client applies the diffs, and the change shows up on the screen.

The view server encodes the rows of a change to Arrow only once, and every viewport that shows the same change gets the very same bytes. So a thousand clients looking at one page cost a single encoding. In each batch, the first column, `__key`, holds the key of each row, which is how a client finds the rows that a later diff removes or replaces. You'll find the details of the messages in [The Client Protocol](../design/protocol.md).
