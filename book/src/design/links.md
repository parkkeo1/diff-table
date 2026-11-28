# Links between the roles

The roles of a cluster talk to each other on links. This chapter covers the three links and their messages, the path of rows from workers to view servers, and the bytes between processes.

## One interface for one process and for many

A **link** connects two roles. Each link is a pair of typed channels: one channel for each direction, with Rust enums as the messages. The code of each role sends and receives these messages, and it does not know where the other end is.

In one process, a link is a pair of flume channels, and no code encodes the messages. A batch of rows moves from a worker to a view server as one value, with no copy.

Between processes, a **transport** connects the channels of each end to a TCP connection. The transport encodes each message into a frame, sends it, and decodes it into the same message at the other end. So the code of the roles is the same in one process and in many. Only the transport changes.

Each role runs on a thread that waits on all its links at once. The thread gives each message to the role, and it sends the messages that the role answers. The thread reads its links itself. So a role that reads slowly fills its bounded links, such as its row links, and the other end waits.

A view server opens a control link to the coordinator, and a row link to the address of each worker group. In one process, it makes channels, and it gives the worker group its end. Between processes, it opens TCP connections. `LocalCluster` runs a coordinator, one worker group, and one view server in one process in this way.

## The three links

A cluster has three kinds of link.

| Link | Ends | What it carries |
|---|---|---|
| **Control link** | View server and coordinator | Plans, subscriptions, bindings, and their answers |
| **Cluster link** | Worker group and coordinator | Generations, commands, reports, and dictionary requests |
| **Row link** | Worker group and view server | Rows, dictionary strings, and progress |

The coordinator is on two of the links, and it never handles rows. Rows go only on row links.

### The control link

A view server opens one compute session on its control link. The coordinator answers with the number of the session, the current generation, and the row address of each worker group.

In the session, the view server sends these requests:

- **List** the catalog: the base nodes and the published nodes.
- **Define** a node from a plan, or find the node that has an equal plan key.
- **Release** a node that the view server no longer uses.
- **Subscribe** to the rows of a node, or **unsubscribe**.
- **Bind** a set of parameter values to a node, or remove a binding.

The coordinator answers each define request with the node and its schema. It also tells the view server when a binding has rows, and when a node fails.

### The cluster link

Each worker group opens one cluster link to the coordinator. On it, the worker group joins the cluster, and it learns the addresses of the other worker groups for each generation.

```mermaid
flowchart LR
    C["Coordinator"] -->|"numbered commands"| W0["Worker 0"]
    W0 -->|"control dataflow:<br/>same commands, same order"| W["Every worker"]
    W -.->|"reports"| W0
    W0 -.->|"reports"| C
```

The coordinator sends **commands** to the worker group that holds timely worker 0, and only to that group. Each command has a number, and the numbers have no gaps. A **control dataflow** in every worker copies each command to every worker in the cluster, in the order of the numbers. Timely keeps the order of messages from one worker to another, so every worker applies the same commands in the same order. The control dataflow also carries the **reports** of each worker back to worker 0, which sends them to the coordinator.

The commands build a node, build an export, change the bindings of a node, drop a node or an export, and end a compute session. The reports tell the coordinator when a node or an export is ready and when a node fails. They also give the cost of each node and the end of each tick.

Every worker group also uses its cluster link for **dictionary requests**. A worker that meets a new string asks the coordinator for its ID. A worker that meets an unknown ID asks for its string. Each request has a number, so the answers can come in any order. Each worker group keeps the answers in a cache that its workers share, so the group asks once for each string.

### The row link

A view server opens one row link to each worker group of the generation. All the subscriptions between the two share the link.

The worker group sends three kinds of message on a row link:

- **Strings** give the text of dictionary IDs that the view server has not seen yet.
- **Rows** give a batch of changes for one export.
- Progress says that the worker group sent all the changes of one export before a time.

The view server sends only one message: the first one, which names its compute session and the generation.

The messages name the export, not the node. The view server gives each subscription a new ID, and the coordinator adds the session to it, as it does for bindings. Suppose that a view server stops a subscription and then subscribes to the same node again. The rows of the old export can still be on the link. The view server finds them by their export ID, and it drops them. So they never mix with the new snapshot.

## The path of rows

These steps take the rows of a node to a view server:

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


1. The view server opens its compute session, and then it opens a row link to each worker group.
2. The view server sends a subscribe request to the coordinator.
3. The coordinator sends a command to build an export for that session. Every worker builds its part of the export.
4. Each worker reads its share of the node's arrangement. It sends the current rows, and then the changes of each tick, to its worker group's row link for the session.
5. Each worker group sends progress for the export when every one of its workers passes a time.
6. The view server applies the changes before time *t* when every worker group sends progress past *t*.

The first progress message past the start of the export completes the snapshot. After that, each progress message completes one or more ticks.

A row uses dictionary IDs, and the view server needs their text to show the row. So the worker group sends the strings of each new ID before the first row that uses it, on the same link. It records the IDs that it sent on each link, so it sends each string once.

## The outbox

A worker must never wait for a view server, because one slow view server would then slow the whole cluster. So each row link has an outbox in the worker group. Workers give their batches to the outbox, and the outbox sends them as fast as the view server reads them.

When the view server reads slowly, changes wait in the outbox, and the outbox merges them:

- It sums the diffs of the same key, row, and time. It drops a change whose diffs add to zero.
- It keeps only the latest progress of each export.
- It keeps the strings, and it sends them before the rows.

So the outbox holds about one entry for each row of the subscribed nodes, not one entry for each change. If it grows past its limit, the worker group closes the row link. The view server then starts its compute session again, and its clients get new snapshots.

## The row sender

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

Each worker group has one **row sender**, which owns the outboxes of its row links. A worker sends its batches to the row sender on a channel with no limit, so it never waits. Each worker sends its rows before its progress on that channel. So when every worker of the group passes a time, the rows of every worker are already in the outbox. Then the row sender can add the progress of the group. The row sender also adds the strings of new dictionary IDs before the rows that use them.

A writer thread for each row link takes the messages from its outbox and sends them on the link. The link has a limit, so a send waits while the view server reads slowly, and the messages wait in the outbox. Each thread waits only for its own events, such as a new message, room on the link, or the end of the session. Nothing checks on a timer.

## Bindings in exports

A cluster binding ID has the compute session in its high 32 bits. Its low 32 bits hold the view server's own ID for the binding. The key of each row of a bound node starts with its binding ID. So the rows of one session are next to each other in key order. An export with the scope `Bindings` finds them with one seek. It changes no key. The view server takes the low 32 bits to find its own binding.

## Failures

A link that breaks ends the role or the session at its other end:

- If a control link breaks, the coordinator ends the compute session, and it removes its bindings and subscriptions.
- If a row link breaks, the view server ends its compute session and opens a new one.
- If a cluster link breaks, the coordinator ends the generation, as [Roles and clusters](../concepts/roles.md) describes.

## Bytes between processes

Every process of a cluster runs the same build. So the transport does not need a format that two versions can both read.

**Frames.** A TCP connection carries frames. Each frame starts with its length, as a 4-byte little-endian integer, and then its bytes. The receiver reads a whole frame before it decodes it.

**The handshake.** The first frame in each direction names the protocol, its version, the build of the process, and the kind of link. A process listens for several kinds of link on one address, so the kind tells it which role gets the connection. If the protocols or the builds do not match, both ends close the connection with an error that names the two builds.

**Threads.** Each end of a TCP link has two threads. A reader thread decodes the frames and sends each message on a channel. A writer thread takes the messages from a channel and encodes them. When several messages wait, the writer puts them into one write of up to 1 MiB. When either end closes, the transport closes the connection, and the receiver at the other end closes.

**Lost peers.** A process can stop with no close, for example when its machine loses power. So every connection between processes uses TCP keepalive. On Linux and macOS, an end finds a lost peer in about 25 seconds. A connect that gets no answer fails after 10 seconds.

**Messages.** postcard encodes every message except rows. postcard is compact, it is fast, and it uses serde, so the message types need only `Serialize` and `Deserialize`.

**Rows.** A **flat batch** holds the rows of one message. It has these parts:

1. The number of changes.
2. The time of each change, as 8-byte integers.
3. The diff of each change, as 8-byte integers.
4. The offsets into the data, as 4-byte integers. They give the start of each key and of each row, and the end of the data. So a batch of *n* changes has 2*n* + 1 offsets.
5. The data: all the keys and rows, one after another.

Keys and rows are already bytes in the [row format](../overview/data-model.md), so a worker encodes a batch with copies only. The receiver keeps the frame as one buffer, and it reads each key and row as a slice of that buffer. So it allocates nothing for each row. The fixed widths of the times, diffs, and offsets let a reader find change *i* without a walk over the changes before it.

## The timely connections

The workers of all the worker groups form one timely computation, so they also need connections to each other. Timely can open these connections itself. But it binds a new listener for each computation, it waits for a missing process forever, and it cannot tell one computation from the next. So the worker groups open the connections themselves, and they give timely the sockets.

Each worker group listens on its **timely address** for as long as it runs, and it sends the address to the coordinator when it joins. The coordinator puts the members of a generation in a list. In this example with three groups, each arrow goes from the group that connects to the group that accepts:

```mermaid
flowchart RL
    G1["Group 1"] --> G0["Group 0"]
    G2["Group 2"] --> G0
    G2 --> G1
```

For each generation, these things happen:

1. Group *i* in the list connects to each group before it, and it accepts a connection from each group after it.
2. Each connection starts with a header that names the generation and the place of the group in the list.
3. A connection for an earlier generation closes. A connection for a later generation waits until its group starts that generation.
4. When a group has a connection to every other group, it starts its workers on those sockets.

Every worker group has the same number of workers. Let *w* be the number of workers in each group. Then group *i* has the timely workers from *i* × *w* to (*i* + 1) × *w* − 1.

If a worker group stops or loses its network, timely in the other groups cannot continue. Their workers stop with an error, and each group tells the coordinator that its workers stopped. The coordinator ends the generation, and it starts the next one when every group is a member again.
