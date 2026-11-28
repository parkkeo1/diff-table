# Roles and Clusters

Running diff-table takes three jobs: keep track of the graph, run the computation, and talk to clients. We call each job a _role_. In this chapter, we'll look at how the roles split the work, and at why a cluster runs in generations. For how to run them, see [Clusters](../guide/clusters.md).

## Roles

Let's start with the _coordinator_, which does the control work and never touches a row. It checks plans, sends commands to the workers, keeps track of which sessions hold which nodes, and hands out dictionary IDs.

_Worker groups_ run the timely workers, with their source parts and nodes, and _view servers_ serve clients. Rows go from worker groups straight to view servers without passing through the coordinator, so the coordinator doesn't carry any data. Between any view server and worker group there's one connection, shared by all the subscriptions between them.

```mermaid
flowchart TB
    C["Coordinator"]
    subgraph timely["One timely computation"]
        G0["Worker group 0"]
        G1["Worker group 1"]
    end
    V["View server"]
    K["Clients"]

    C <-->|cluster links| timely
    C <-->|control link| V
    timely -->|row links| V
    V <-->|client protocol| K
```

Each arrow is a kind of _link_. Cluster links carry joins, commands, reports, and strings. The control link carries plans and subscriptions, and row links carry rows and progress. Inside one process, links are channels, and between processes, they're TCP connections.

The roles run the same code either way. [Links](../reference/links.md) has the details.

## One Order of Commands

Every worker must apply the same commands in the same order, or they'd build different graphs. Sending each command to every worker group wouldn't guarantee that, because the messages could arrive in different orders. Instead, we have the coordinator send commands only to the worker group that holds timely worker 0, numbered with no gaps. From there, a _control dataflow_ inside timely copies each command to every worker in number order, and since timely keeps messages between two workers in order, every worker applies the same sequence.

## Clusters

One coordinator, its worker groups, and the view servers that connect to it make up a _cluster_. The workers of all its worker groups form one timely computation, so every node spans every worker.

Clusters don't connect to each other. Each one gets data only through its sources, and many clusters can read the same external data side by side, which lets us treat each cluster as a unit that groups a set of views and clients and that we manage, scale, and monitor on its own.

## Generations

Timely dataflow can't lose a worker in the middle of a computation and keep going: if one machine disappears, the whole computation is stuck. We work around this by running a cluster in _generations_, where each generation is one timely computation across all the worker groups.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Waiting
    Waiting --> Running: every worker group joins
    Running --> Waiting: a worker group leaves or fails
```

The coordinator starts a generation once every worker group has joined, and ends it if one leaves or fails. The next generation starts with empty tables and reads its rows from its sources again ([Faults](../guide/faults.md#lost-worker-groups) describes what clients see).

Only the dictionaries survive, because the coordinator keeps them as long as it runs, so their IDs stay the same across generations.
