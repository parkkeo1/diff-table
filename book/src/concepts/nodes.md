# Nodes and the Graph

A cluster keeps many tables up to date, and most of them are computed from others, so together they form a graph. We call each table in the graph a _node_. In this chapter, we'll look at what a node is underneath, and at how nodes share work.

## Nodes

Underneath, each node is a differential dataflow that runs on every worker in the cluster, with each worker holding a share of the node's rows, divided by key. Nodes come in two kinds:

- _Source nodes_ bring data in from outside. See [Sources](../guide/sources.md).
- _View nodes_ compute their rows from other nodes, following a [plan](../guide/views.md).

Built-in dataflows, written in Rust, are a third way to make a node, and to the rest of the graph they look like any other.

## Arrangements

Each node keeps its output as an _arrangement_, which holds its rows in memory, indexed by key. When one node reads another, it imports that arrangement instead of copying the rows, which differential dataflow calls _trace import_.

Trace import is why many views can read the same node while the node's work happens only once.

## The Graph

The nodes and the links between them form the _graph_, which never has cycles. Let's look at an example. Here, the base nodes are two sources and a built-in dataflow, and two views read the published view `priced`:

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

## Base Nodes

Sources and built-in dataflows together are the _base nodes_. Every worker group builds them when a generation starts, before the coordinator sends any commands. Since no command says what they are, every worker group must list the same base nodes in the same order, with base node *i* as node *i*, and the coordinator refuses a worker group whose list differs.

## Defining a View

Let's follow what happens when a session defines a view:

1. The coordinator checks the plan against the catalog: inputs, columns, and the type of every expression. The checker also works out which columns can be null.
2. It computes the plan's _plan key_, which leaves out the view's name and the names and defaults of its parameters. If a node with the same key exists, the session gets that node.
3. Otherwise, it sends a command to build the node, and every worker compiles the plan into differential dataflow operators and builds it.

Step 2 is where plan reuse comes from.

After that, the coordinator keeps the node while a session holds it, another node reads it, or it has a published name. Once none of those are true, it drops the node on every worker.

## Bindings

Nodes with parameters compute their rows once for each _binding_, a set of values for the parameters. All the bindings of a node run in one dataflow, and each reads the input from the shared arrangement rather than keeping its own copy.

To keep the bindings apart, the key of every row of a bound node starts with its binding ID. The ID has the compute session in its high 32 bits and the view server's own number for the binding in its low 32 bits, which puts all the rows of one session next to each other in key order.

An export can then find all the rows of a session with a single seek.

## Pages

Pages need a global order, but each worker only holds a share of the rows, so we compute a page in two stages. First, each worker keeps the top rows among the rows it holds, and then one worker merges those into the page. Different views merge on different workers, which spreads the work.

```mermaid
flowchart LR
    W0["Worker 0<br/>its top rows"]
    W1["Worker 1<br/>its top rows"]
    W2["Worker 2<br/>its top rows"]
    M["One worker<br/>merges the page"]
    W0 --> M
    W1 --> M
    W2 --> M
```
