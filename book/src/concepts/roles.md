# Roles and clusters

This chapter explains the jobs inside a diff-table deployment, and how they work in one process or in many.

## Roles

The jobs of a deployment are **roles**. Each role is a part of the library, so one process can run any set of roles.

| Role | What it does | How many |
|---|---|---|
| **Coordinator** | Manages the graph, the catalog, the sessions, and the dictionaries | One for each cluster |
| **Worker group** | Runs timely workers, with their source parts and nodes | One or more for each cluster |
| **View server** | Serves clients: their sessions, viewports, and rows | Any number |

The coordinator does control work, and it never handles rows. It checks plans, sends commands to the workers, and tracks which sessions hold which nodes. Every worker applies the same commands in the same order, as [Links between the roles](../design/links.md) describes. It is also the **dictionary authority**. It gives the ID of each new string, and worker groups ask it for the strings and IDs that they have not seen.

Rows go from worker groups straight to view servers. Each pair of a view server and a worker group has one connection, and all their subscriptions share it.

## Clusters

A **cluster** is one coordinator, its worker groups, and the view servers that connect to it. The workers of all its worker groups form one timely computation. So every node spans every worker of the cluster, in one process or in many.

A single process that runs all three roles is a cluster of one. It uses the same code as a cluster of many processes. Only the links between the roles change: they are channels in one process, and TCP connections between processes.

`LocalCluster` runs a cluster of one. The module `diff_table::net` has a type for each role on TCP: `CoordinatorServer`, `WorkerGroup`, and `ViewServer`. An application can run each one in a process of its own, or several in one process. Your application binds each listener, so it picks the interfaces and the ports. It also gives each role the address where the other processes reach it.

Your application also owns its signals. To stop a worker group from a signal handler while another thread waits for it, use the handle from `WorkerGroup::stopper`.

This diagram shows a cluster with two worker groups and one view server. Each arrow is a kind of link, and its label says what the link carries. A cluster can have any number of view servers, and each one has the same links.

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

Clusters do not connect to each other. A cluster reads its data only through its source nodes, so many clusters can read the same external data. A cluster is a unit that groups views, users, and clients. You manage, scale, and monitor each cluster on its own.

## Generations

A timely computation cannot lose a worker. So the coordinator runs the cluster in **generations**. A generation is one timely computation of all the worker groups.

The coordinator starts a generation when every worker group joins. When a worker group leaves or fails, the coordinator ends the generation.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Waiting
    Waiting --> Running: every worker group joins
    Running --> Waiting: a worker group leaves or fails
```

When a generation ends, these things happen next:

1. The other worker groups stop their workers.
2. The coordinator ends every session, and the view servers connect again.
3. When the missing worker group joins again, the next generation starts.
4. The new generation reads its rows again from its sources.
5. The view servers define their views again, and their clients get new snapshots.

diff-table keeps no durable state, so a new generation starts with empty tables. The dictionaries keep their IDs, because the coordinator keeps them for as long as it runs. So a worker group can keep the IDs that it learned in an earlier generation.
