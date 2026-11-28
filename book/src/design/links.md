# Links Between the Roles

So far we've talked about roles as if they could simply hand things to each other. In this chapter, we'll look at how they actually do it. We'll cover the three kinds of link and the messages they carry, the path that rows take from workers to view servers, and the bytes that go over the network when the roles live in different processes.

## One Interface for One Process and for Many

Roles talk over _links_. A link is a pair of typed channels between two roles, one for each direction, and its messages are Rust enums. When a role sends or receives one of these messages, it has no idea where the other end is, and that's on purpose.

Inside one process, a link is just a pair of flume channels, and nothing encodes the messages at all. A batch of rows moves from a worker to a view server as a single value, with no copy.

Between processes, a _transport_ connects each end's channels to a TCP connection. The transport encodes each message into a frame, sends it, and decodes it back into the same message on the other side. Because of this, the roles run the same code in one process and in many. Only the transport changes.

Each role runs on a thread that waits on all of its links at once, hands each incoming message to the role, and sends whatever messages the role wants to send back. Because that thread reads its links itself, flow control comes for free: if a role falls behind, its bounded links, such as its row links, fill up, and the other end has to wait.

A view server opens a control link to the coordinator, and a row link to the address of each worker group. In one process, it makes the channels itself and gives the worker group its end. Between processes, it opens TCP connections instead. That's how `LocalCluster` runs a coordinator, one worker group, and one view server inside one process.

## The Three Links

A cluster has three kinds of link:

| Link | Ends | What it carries |
|---|---|---|
| Control link | View server and coordinator | Plans, subscriptions, bindings, and their answers |
| Cluster link | Worker group and coordinator | Generations, commands, reports, and dictionary requests |
| Row link | Worker group and view server | Rows, dictionary strings, and progress |

The coordinator sits on two of these links, but it never handles rows. Rows only ever travel on row links.

### The Control Link

A view server opens one compute session on its _control link_, and the coordinator answers with the session's number, the current generation, and the row address of each worker group.

Within the session, the view server can make these requests:

- **List** the catalog: the base nodes and the published nodes.
- **Define** a node from a plan, or find the node that already has an equal plan key.
- **Release** a node the view server doesn't need anymore.
- **Subscribe** to a node's rows, or **unsubscribe**.
- **Bind** a set of parameter values to a node, or remove a binding.

The coordinator answers each define with the node and its schema. It also tells the view server when a binding has rows, and when a node fails.

### The Cluster Link

Each worker group opens one _cluster link_ to the coordinator. That's where the worker group joins the cluster, and where it learns the addresses of the other worker groups for each generation.

```mermaid
flowchart LR
    C["Coordinator"] -->|"numbered commands"| W0["Worker 0"]
    W0 -->|"control dataflow:<br/>same commands, same order"| W["Every worker"]
    W -.->|"reports"| W0
    W0 -.->|"reports"| C
```

Every worker needs to apply the same commands in the same order, or the workers would build different graphs. You might expect the coordinator to send each command to every worker group, but then nothing would guarantee the order. Instead, the coordinator sends _commands_ only to the worker group that holds timely worker 0, numbering them with no gaps. From there, a _control dataflow_ in every worker copies each command to every worker in the cluster, in number order. Timely keeps messages between two workers in order, so every worker ends up applying the same commands in the same order. The same dataflow carries each worker's _reports_ back to worker 0, which passes them on to the coordinator.

Commands build a node, build an export, change a node's bindings, drop a node or an export, and end a compute session. Reports tell the coordinator when a node or an export is ready and when a node fails. They also carry the cost of each node and mark the end of each tick.

Worker groups use their cluster link for _dictionary requests_ too. When a worker meets a new string, it asks the coordinator for the string's ID. When it meets an ID it doesn't know, it asks for the string. Requests are numbered, so the answers can come back in any order. And since the workers of a group share a cache of the answers, the group asks about each string only once.

### The Row Link

A view server opens one _row link_ to each worker group in the generation, and all the subscriptions between the two share it.

A worker group sends three kinds of message on a row link:

- **Strings** give the text for dictionary IDs that the view server hasn't seen yet.
- **Rows** give a batch of changes for one export.
- **Progress** says that the worker group has sent all of an export's changes before some time.

The view server sends just one message, the very first, which names its compute session and the generation.

Notice that the messages name the export, not the node. Why does that matter? Say a view server stops a subscription and then subscribes to the same node again. Rows from the old export might still be in flight on the link. Because the view server gives each subscription a new ID (and the coordinator adds the session to it, just as it does for bindings), the view server can recognize those old rows by their export ID and drop them. They never get mixed into the new snapshot.

## The Path of Rows

Let's follow the rows of a node from the workers to a view server:

```mermaid
sequenceDiagram
    participant V as View server
    participant C as Coordinator
    participant G as Worker groups
    V->>C: open a compute session
    C-->>V: session, generation, row addresses
    V->>G: open a row link to each group
    V->>C: subscribe to a node
    C->>G: command to the group of worker 0: build an export
    G->>V: current rows, then progress
    loop each tick
        G->>V: changes, then progress
    end
```

1. The view server opens its compute session, and then opens a row link to each worker group.
2. The view server sends a subscribe request to the coordinator.
3. The coordinator sends a command to build an _export_ for that session, and every worker builds its part of it.
4. Each worker reads its share of the node's arrangement. It sends the current rows, and then each tick's changes, on its worker group's row link for the session.
5. Each worker group sends progress for the export once all of its workers have passed a time.
6. The view server applies the changes before time *t* once every worker group has sent progress past *t*.

The first progress message past the start of the export completes the snapshot. From then on, each progress message completes one or more ticks.

There's one more wrinkle. Rows hold dictionary IDs, and the view server needs the text behind them to show the row. So the worker group sends the strings for each new ID before the first row that uses it, on the same link. It remembers which IDs it has sent on each link, so each string goes over only once.

## The Outbox

A worker should never have to wait for a view server, because then one slow view server would slow down the whole cluster. To prevent that, each row link has an _outbox_ in the worker group. Workers hand their batches to the outbox, and the outbox sends them as fast as the view server reads them.

When a view server reads slowly, changes pile up in the outbox, and the outbox merges them as they wait:

- It adds up the diffs that have the same key, row, and time, and drops any change whose diffs add up to zero.
- It keeps only the latest progress for each export.
- It keeps the strings, and sends them before the rows.

As a result, the outbox holds about one entry for each row of the subscribed nodes, rather than one entry for each change. If it grows past its limit anyway, the worker group closes the row link, and the view server starts its compute session again. Its clients get fresh snapshots.

## The Row Sender

```mermaid
flowchart LR
    subgraph group["Worker group"]
        W0["Worker"] --> RS["Row sender"]
        W1["Worker"] --> RS
        RS --> OA["Outbox A"]
        RS --> OB["Outbox B"]
        OA --> TA["Writer thread"]
        OB --> TB["Writer thread"]
    end
    TA -->|"row link"| VA["View server A"]
    TB -->|"row link"| VB["View server B"]
```

Each worker group has one _row sender_, which owns the outboxes of all its row links. Workers send their batches to it on a channel with no limit, so a worker never waits, and they always send their rows before their progress. That ordering is what makes progress safe to forward: by the time every worker in the group has passed a time, all of their rows are already in the outbox, and the row sender can add the group's progress behind them. The row sender is also where the strings for new dictionary IDs get added in front of the rows that use them.

Behind each row link sits a writer thread that takes messages from its outbox and sends them on the link. Since the link has a limit, a send waits while a view server reads slowly, and in the meantime the messages stay in the outbox, where they can be merged. A writer thread only wakes up for its own events: a new message, room on the link, or the end of the session. Nothing polls on a timer.

## Bindings in Exports

A cluster binding ID has the compute session in its high 32 bits and the view server's own ID for the binding in its low 32 bits. The key of every row of a bound node starts with its binding ID. As a result, all the rows of one session sit next to each other in key order, and an export with the scope `Bindings` can find them with a single seek, without changing any key. On the other side, the view server takes the low 32 bits to find its own binding.

## Failures

When a link breaks, the role or session at the other end ends:

- If a control link breaks, the coordinator ends the compute session and removes its bindings and subscriptions.
- If a row link breaks, the view server ends its compute session and opens a new one.
- If a cluster link breaks, the coordinator ends the generation, as we saw in [Roles and Clusters](../concepts/roles.md).

## Bytes Between Processes

Every process in a cluster runs the same build. That frees the transport from a hard problem: it never needs a format that two different versions can both read.

**Frames.** A TCP connection carries frames, and each one starts with its length, as a 4-byte little-endian integer, followed by its bytes. The receiver reads a whole frame before it decodes anything.

**The handshake.** The first frame in each direction names the protocol, its version, the build of the process, and the kind of link. A process listens for several kinds of link on one address, so the kind tells it which role should get the connection. If the protocols or builds don't match, both ends close the connection with an error that names both builds, so you can see right away which process is out of date.

**Threads.** Each end of a TCP link has two threads. A reader thread decodes frames and sends each message on a channel, and a writer thread takes messages from a channel and encodes them. When several messages are waiting, the writer batches them into a single write of up to 1 MiB. When either end closes, the transport closes the connection, and the receiver at the other end closes too.

**Lost peers.** Sometimes a process stops without closing anything, for example when its machine loses power. To catch that, every connection between processes uses TCP keepalive. On Linux and macOS, an end notices a lost peer in about 25 seconds. A connect that gets no answer at all gives up after 10 seconds.

**Messages.** postcard encodes every message except rows. It's compact and fast, and it works through serde, so the message types only need `Serialize` and `Deserialize`.

**Rows.** Rows get a format of their own, the _flat batch_, which holds the rows of one message in these parts:

1. The number of changes.
2. The time of each change, as 8-byte integers.
3. The diff of each change, as 8-byte integers.
4. The offsets into the data, as 4-byte integers. These give the start of each key and each row, plus the end of the data, so a batch of *n* changes has 2*n* + 1 offsets.
5. The data: all the keys and rows, one after another.

Keys and rows are already bytes in the [row format](../overview/data-model.md), so building a batch is nothing but copies. The receiver keeps the whole frame as one buffer and reads each key and row as a slice of it, which means it doesn't allocate anything per row. And because the times, diffs, and offsets have fixed widths, a reader can jump straight to change *i* without walking over the ones before it.

## The Timely Connections

The workers of all the worker groups form one timely computation, so they need connections to each other as well. Timely can open these connections by itself, but its way doesn't suit us. It binds a new listener for each computation, it waits forever for a process that's missing, and it can't tell one computation from the next. So the worker groups open the connections themselves and hand timely the sockets.

Each worker group listens on its _timely address_ for as long as it runs, and it tells the coordinator that address when it joins. For each generation, the coordinator puts the members in a list. In this example with three groups, each arrow points from the group that connects to the group that accepts:

```mermaid
flowchart RL
    G1["Group 1"] --> G0["Group 0"]
    G2["Group 2"] --> G0
    G2 --> G1
```

For each generation, the groups connect like this:

1. Group *i* in the list connects to each group before it, and accepts a connection from each group after it.
2. Each connection starts with a header that names the generation and the group's place in the list.
3. If a connection is for an earlier generation, it gets closed. If it's for a later one, it waits until its group starts that generation.
4. Once a group has a connection to every other group, it starts its workers on those sockets.

Every worker group has the same number of workers. If each group has *w* workers, group *i* holds the timely workers from *i* × *w* to (*i* + 1) × *w* − 1.

If a worker group stops or loses its network, timely in the other groups can't carry on. Their workers stop with an error, and each group tells the coordinator its workers have stopped. The coordinator ends the generation, and it starts the next one when every group is a member again.
