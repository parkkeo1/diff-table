# Nodes and the Graph

A cluster doesn't just keep one table up to date. It keeps a whole graph of them, where some tables are computed from others. In this chapter, we'll look at the pieces of that graph, how the tables read each other without copying rows, and how people find the tables they want.

## Nodes

A _node_ is a table that a cluster keeps up to date. Under the hood, each node is a differential dataflow that runs on every worker in the cluster, and each worker holds its share of the node's rows, divided by key.

The output of a node is an _arrangement_: its rows held in memory and indexed by key, the way differential dataflow arranges them. When one node reads another, it imports that arrangement rather than copying the rows. Differential dataflow calls this _trace import_. Because of it, many views can read the same node while the cluster does that node's work only once.

There are two kinds of node:

- A _source node_ brings data into the graph from outside.
- A _view node_ computes its rows from other nodes, following a plan.

An application can also add a _built-in dataflow_, which is a node it writes in Rust with the operators of timely and differential dataflow. To the rest of the graph, a built-in dataflow looks just like any other node.

## Base Nodes

Together, the source nodes and built-in dataflows are the _base nodes_ of a cluster. Every worker group builds them when a generation starts, before the coordinator has sent a single command. Since there's no command to say what they are, they have to match everywhere: all worker groups list the same base nodes in the same order, and base node *i* is node *i*. If a worker group shows up with a different list, the coordinator refuses it.

A built-in dataflow names the base nodes it reads, and each of them has to come before it in the list. When the dataflow is built, every worker imports those arrangements and calls your code, which returns an arrangement of rows by key. This is how you ship business logic that doesn't change along with your application, and let clients build their views on top of it.

Base nodes never get dropped. The code of a built-in dataflow is part of your application, just like a source kind. So if it panics, it takes the worker group down with it. It doesn't fail on its own the way a view does.

## The Graph

The nodes and the links between them make up the _graph_, which never has cycles. When other nodes read a node, we call it an _intermediary node_. That's a description of how a node is used, not a separate kind of node.

Here's an example graph. Its base nodes are two source nodes and a built-in dataflow. The view `priced` is an intermediary node, because two other views read it.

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

A source node reads its data through a _source kind_, which knows where the data comes from and how to read it. On each worker, the source kind builds a _source part_ that reads that worker's share of the source's partitions.

diff-table comes with one source kind, the _feed_. Your own code pushes rows into a feed, so you can bring in data from any system without writing a source kind. A feed has a limit, and when it's full, a push waits until the workers have read more rows. That slows your upstream source down instead of letting memory grow without bound.

Every source kind has to keep the same _source contract_:

- A record replaces the row for a key, or it deletes the key.
- All the records for one key reach the same worker, in order.
- A read takes whatever is ready and returns. It never waits for more data, because a tick can't end until every worker finishes it.

In the first version, every source kind is an upsert source. As we saw in [Data Patterns](../overview/data-patterns.md), an upsert source keeps the latest row for each key and turns each record into diffs against that row.

## The Catalog and Published Names

How do people find the nodes they can read? They look in the _catalog_, which lists those nodes along with each one's schema. Every base node is there under its own name. For a view node to show up, you give it a _published name_. From then on, a plan can read the node by that name, and the node stays around even when no session is using it.

There's a neat consequence here. A plan that does nothing but read a node by its name *is* that node. So if a client wants a base node or a published node, it simply defines a plan like that.

Sometimes two plans differ only in their names, or in the names and default values of their parameters. In that case, the coordinator runs a single node for both. We call this _plan reuse_.

The coordinator removes a view node once no session holds it, no other node reads it, and it has no published name.

## Failed Views

When a view fails, it fails alone. If a view's code panics on a worker, the view stops producing output, and that worker reports the failure. The coordinator then removes the view, along with every node that reads it, on all workers. Clients that were using a removed node get an error, and their viewports on that node close. Meanwhile, every other view carries on as before.

The coordinator doesn't hold a grudge. If a client defines the same plan again later, the workers build it again from scratch.

To help you find the expensive views, each worker also measures every view in every tick: how long it took, and how many records its arrangements hold. The coordinator adds up the measures from all the workers, so you can see which views cost the most.
