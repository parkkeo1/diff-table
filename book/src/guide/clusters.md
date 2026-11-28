# Clusters

The processes that keep one graph of views up to date make up a _cluster_. The work is split into three _roles_:

| Role | What it does | How many |
|---|---|---|
| Coordinator | Manages the graph, the catalog, the sessions, and the string dictionaries | One |
| Worker group | Runs the timely workers that compute the nodes | One or more |
| View server | Serves clients | Any number |

Every role is part of the library, so a process can run any mix of them. When one process runs all three, it's a cluster of one, and it runs the same code as a cluster of many processes. Only the links between the roles change, from channels to TCP. [Roles and Clusters](../concepts/roles.md) explains how the roles work together.

## One Process

The simplest cluster is the one we used in the [Quick Start](../start/quick-start.md): `LocalCluster` runs all three roles in this process, each on its own thread. Here, we give it four workers and a slower tick:

```rust
use std::time::Duration;

use diff_table::compute::base::BaseNodes;
use diff_table::{LocalCluster, LocalConfig};

let mut config = LocalConfig::default();
config.workers = 4;
config.tick = Duration::from_millis(250);
let cluster = LocalCluster::start(config, BaseNodes::new())?;
// ... connect clients, push rows ...
cluster.stop()?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

| Setting | Default | Meaning |
|---|---|---|
| `workers` | 1 | Timely workers. Each holds a share of every table. |
| `tick` | 100 ms | Time between ticks. |
| `outbox` | 256 MiB limit | How many bytes of rows can wait for a slow view server. See [Faults](./faults.md). |

## Ticks

Clusters compute in _ticks_. Each tick, every worker reads the new records from its sources, applies any new commands (such as a new view), and runs every node until the tick is done. A change reaches clients only when its tick ends, which makes the tick interval most of the latency.

Shorter ticks, around 100 ms, give lower latency. Longer ones, up to about 500 ms, give more throughput, because changes to the same row within one tick add up and cancel before anything is sent.

## Many Processes

To spread a cluster over several processes, use the types in `diff_table::net`, one for each role on TCP: `CoordinatorServer`, `WorkerGroup`, and `ViewServer`. You can run each in its own process, or several in one. Your application binds each listener, so it picks the interfaces and ports. Each role also takes the address where other processes reach it, because a listener on `0.0.0.0` doesn't know that.

Let's sketch a small cluster: a coordinator, one worker group, and a view server that connects to them. We start them in one function here, but in a real deployment, each would usually run on its own machine:

```rust,no_run
use std::net::TcpListener;
use std::time::Duration;

use diff_table::compute::base::BaseNodes;
use diff_table::coordinator::CoordinatorConfig;
use diff_table::link::{GroupId, OutboxConfig};
use diff_table::net::{CoordinatorServer, ViewServer, ViewServerConfig, WorkerGroup, WorkerGroupConfig};

const BUILD: &str = "my-app 1.0.0";
let base = BaseNodes::new();

let coordinator = CoordinatorServer::start(
    TcpListener::bind("0.0.0.0:7000")?,
    CoordinatorConfig { groups: 1, tick: Duration::from_millis(100), base: base.schemas() },
    BUILD,
)?;

let group = WorkerGroup::start(
    WorkerGroupConfig {
        group: GroupId::new(0),
        workers: 4,
        coordinator: "10.0.0.1:7000".into(),
        rows: TcpListener::bind("0.0.0.0:7100")?,
        row_address: "10.0.0.2:7100".into(),
        timely: TcpListener::bind("0.0.0.0:7200")?,
        timely_address: "10.0.0.2:7200".into(),
        build: BUILD.into(),
        outbox: OutboxConfig::default(),
    },
    base,
)?;

let view_server = ViewServer::start(ViewServerConfig {
    name: "view-1".into(),
    coordinator: "10.0.0.1:7000".into(),
    build: BUILD.into(),
})?;
let client = view_server.connect();
# drop((coordinator, group, client));
# Ok::<(), Box<dyn std::error::Error>>(())
```

Our coordinator listens on port 7000 for both worker groups and view servers. The worker group listens on 7100 for the row links of view servers, and on 7200 for the timely connections of other worker groups, and tells the coordinator the addresses where others can reach those listeners. Our view server only needs the coordinator's address, because the coordinator tells it where each worker group is.

A few rules apply:

- Every process runs the same build. The `build` string, such as a version and a commit, is checked when each link opens, and a mismatch names both builds.
- Every worker group lists the same base nodes in the same order, and has the same number of workers.
- The coordinator starts computing once `groups` worker groups have joined.

The demo's `diff-table` binary runs one role per process with flags for each of these settings. See [The Demo](../start/demo.md).

## Stopping

We should stop view servers and worker groups before the coordinator, which waits for their links to close.

Our application owns its signals. To stop a worker group from a signal handler while another thread waits on it, we use the handle from `WorkerGroup::stopper`.

## Sizing

All the workers of a cluster form one timely computation, so every node spans every worker, and each worker holds a share of each table. That makes workers and worker groups the thing to add when tables don't fit in memory or ticks run long. View servers are what to add when you have more clients.

Clusters don't talk to each other, since a cluster gets data only through its sources, but many clusters can read the same external data side by side. If a few views are expensive, we should consider giving them a cluster of their own, so they can't slow down the others (see [Faults](./faults.md#slow-views)).
