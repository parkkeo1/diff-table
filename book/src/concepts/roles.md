# Roles and Clusters

A diff-table deployment has several jobs to do. Someone has to keep track of the graph, someone has to run the computation, and someone has to talk to clients. In this chapter, we'll look at how those jobs are split up, and how the same split works whether everything runs in one process or across many machines.

## Roles

We call each of these jobs a _role_. Every role is part of the library, so one process can run any combination of them.

| Role | What it does | How many |
|---|---|---|
| Coordinator | Manages the graph, the catalog, the sessions, and the dictionaries | One per cluster |
| Worker group | Runs timely workers, with their source parts and nodes | One or more per cluster |
| View server | Serves clients: their sessions, viewports, and rows | Any number |

The _coordinator_ does the control work, and it never touches a row. It checks plans, sends commands to the workers, and keeps track of which sessions hold which nodes. Every worker applies the same commands in the same order, and we'll see how that's done in [Links Between the Roles](../design/links.md). The coordinator is also the _dictionary authority_. It hands out the ID for each new string, and worker groups ask it for any strings and IDs they haven't seen yet.

A _worker group_ runs timely workers, and a _view server_ serves clients. Rows go from worker groups straight to view servers, without passing through the coordinator. Between any view server and worker group there's just one connection, and all the subscriptions between them share it.

## Clusters

A _cluster_ is one coordinator, its worker groups, and the view servers that connect to it. Together, the workers of all its worker groups form a single timely computation, which means every node spans every worker in the cluster, whether that's one process or many.

If you run all three roles in a single process, you just have a cluster of one, and it runs the same code as a cluster of many processes. Only the way the roles talk to each other changes: inside one process they use channels, and between processes they use TCP connections.

`LocalCluster` runs a cluster of one. For clusters that span processes, the `diff_table::net` module has a type for each role on TCP: `CoordinatorServer`, `WorkerGroup`, and `ViewServer`. You can run each one in its own process, or several in the same process. Your application binds each listener, so you choose the interfaces and ports. You also tell each role the address where the other processes can reach it.

Your application owns its signals, too. If you need to stop a worker group from a signal handler while another thread is waiting on it, use the handle you get from `WorkerGroup::stopper`.

Here's a cluster with two worker groups and one view server. Each arrow is a kind of link, labeled with what it carries. You can add as many view servers as you like, and they'd all have the same links.

```mermaid
flowchart TB
    C["Coordinator"]
    subgraph timely["One timely computation"]
        G0["Worker group 0"]
        G1["Worker group 1"]
    end
    V["View server"]
    K["Clients"]

    C <-->|"cluster links:<br/>joins, commands,<br/>reports, strings"| timely
    C <-->|"control link:<br/>plans, subscriptions"| V
    timely -->|"row links:<br/>rows, progress"| V
    V <-->|"client protocol"| K
```

Clusters don't connect to each other. A cluster gets its data only through its source nodes, so many clusters can read the same external data side by side. Think of a cluster as a unit that groups a set of views, users, and clients. You manage, scale, and monitor each one on its own.

## Generations

Here's an awkward fact about timely dataflow: a timely computation can't lose a worker and keep going. If one machine disappears, the whole computation is stuck. diff-table deals with this by running the cluster in _generations_, where each generation is one timely computation across all the worker groups.

The coordinator starts a generation once every worker group has joined. If a worker group leaves or fails, the coordinator ends the generation.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Waiting
    Waiting --> Running: every worker group joins
    Running --> Waiting: a worker group leaves or fails
```

When a generation ends, here's what happens next:

1. The other worker groups stop their workers.
2. The coordinator ends every session, and the view servers connect again.
3. When the missing worker group comes back, the next generation starts.
4. The new generation reads its rows from its sources again.
5. The view servers define their views again, and their clients get fresh snapshots.

Because diff-table keeps no durable state, a new generation starts with empty tables. The dictionaries are the exception: the coordinator keeps them for as long as it runs, so their IDs survive, and a worker group can hang on to the IDs it learned in an earlier generation.
