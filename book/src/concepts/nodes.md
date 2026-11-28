# Nodes and the graph

A cluster keeps a graph of tables up to date. This chapter explains how the tables read each other, and how users find them.

## Nodes

A **node** is a table that a cluster keeps up to date. Each node is a differential dataflow that runs on every worker of the cluster. Each worker holds its share of the node's rows, by key.

The output of a node is an **arrangement**: its rows in memory, indexed by key, as differential dataflow arranges them. When one node reads another, it imports that arrangement, with no copy of the rows. Differential dataflow calls this **trace import**. So many views can read the same node, and the cluster does the work of that node only once.

There are two kinds of node:

- A **source node** brings data into the graph from outside.
- A **view node** computes its rows from other nodes. A plan describes how.

An application can also add a **built-in dataflow**: a node that it writes in Rust, with the operators of timely and differential dataflow. To the rest of the graph, a built-in dataflow looks like any other node.

## Base nodes

The source nodes and the built-in dataflows are the **base nodes** of a cluster. Every worker group builds them when a generation starts, before the coordinator sends any command. Each worker group lists the same base nodes in the same order, and base node *i* is node *i*. The coordinator refuses a worker group whose list is different.

A built-in dataflow names the base nodes that it reads, and each one must come before it in the list. Each worker imports their arrangements and calls the code of the dataflow, which gives an arrangement of rows by key. So business logic that does not change can ship with the application, and clients build their views on top of it.

A base node never drops. The code of a built-in dataflow is part of the application, as a source kind is. So a panic in it stops the worker group, and it does not fail alone as a view does.

## The graph

The nodes and the links between them form the **graph**, which has no cycles. We call a node that other nodes read an **intermediary node**. This word describes how other nodes use it. It is not a separate kind of node.

This example graph has two source nodes and a built-in dataflow as its base nodes. The view `priced` is an intermediary node, because two other views read it.

```mermaid
flowchart LR
    subgraph base["Base nodes"]
        O["orders<br/>source node"]
        Q["quotes<br/>source node"]
        R["risk<br/>built-in dataflow"]
    end
    P["priced<br/>view node, published"]
    T["top_orders<br/>view node"]
    S["totals<br/>view node"]

    O --> R
    Q --> R
    O --> P
    Q --> P
    P --> T
    P --> S
```

## Sources

A source node reads its data through a **source kind**. The source kind defines where the data comes from and how to read it. It builds one **source part** on each worker, and each part reads its share of the source's partitions.

The **feed** is a source kind that diff-table includes. Your code pushes rows into a feed, so you can bring data from any system without a new source kind. A feed has a limit. When it is full, a push waits until the workers read more rows. So your upstream source slows, and memory does not grow.

Every source kind keeps the same **source contract**:

- A record replaces the row of a key, or it deletes the key.
- All the records of one key reach the same worker, in order.
- A read takes what is ready and returns. It never waits for more data, because a tick ends only when every worker finishes it.

The source kinds of the first version are **upsert sources**. An upsert source keeps the latest row of each key, and it turns each record into diffs against that row.

## The catalog and published names

The **catalog** lists the nodes that users can read, with the schema of each one. Every base node is in the catalog, under its name. You add a view node to the catalog when you give it a **published name**. A plan can then read the node by that name, and the node stays in place even when no session uses it. A plan that only reads a node by its name is that node, so a client finds a base node or a published node by defining such a plan.

When two plans differ only in their names or the names and default values of their parameters, the coordinator runs one node for both. We call this **plan reuse**.

The coordinator removes a view node when no session holds it, no other node reads it, and it has no published name.

## Failed views

A view that fails stops alone. If the code of a view panics on a worker, the view gives no more output, and that worker reports the failure. The coordinator then removes the view, and every node that reads it, on all workers. Each client that uses a removed node gets an error, and its viewports on the node close. The other views continue as before. The coordinator does not remember the failure. If a client defines the same plan again, the workers build it again.

Each worker also measures the cost of each view in each tick: its time, and the number of records in its arrangements. The coordinator adds the measures of all workers, so you can find the views that cost the most.
