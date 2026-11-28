# Faults

In this chapter, we'll look at what happens when something goes wrong, and at what our clients see. diff-table tries to keep each fault to the part that caused it: a failed view fails alone, a slow client loses only its own session, and a slow view server has to start its session over. A lost worker group is the exception, since it restarts the whole computation.

## Failed Views

If a view's code panics on a worker, that view stops and the worker reports it. The coordinator then removes the view on all workers, along with every node that reads it, because those nodes can't be correct without their input. Clients using a removed node get a `Failed` event, and their viewports on it close, while every other view carries on. Defining the same plan again builds it from scratch.

> [!NOTE]
> This only applies to views from plans. A panic in a source kind or a [built-in dataflow](./sources.md#built-in-dataflows) stops its whole worker group, because that code is part of your application.

## Slow Views

A tick ends only when every view has caught up, which means one expensive view makes ticks longer for every view on the same workers. diff-table can't isolate views from each other yet. Until it can, we should:

- Use the [cost measures](./observability.md#view-costs) to find the slow view.
- Remove it, or move expensive views to a cluster of their own.

## Slow View Servers

Workers never wait for a view server, because one slow view server would then slow the whole cluster. Instead, rows bound for each view server wait in an _outbox_ in the worker group, which merges them as they wait: diffs to the same row add up, and only the latest progress is kept. A backlog therefore grows with the number of rows a view server watches, not with the number of changes.

If an outbox grows past its limit anyway, the worker group drops that view server's connection. The view server then reconnects, and its clients get fresh snapshots. We set the limit with `OutboxConfig::limit` in `LocalConfig::outbox` or `WorkerGroupConfig::outbox`. The default is 256 MiB.

## Slow Clients

Each client session has a queue of 1,024 events. If a client stops reading and its queue fills, the view server closes that session. See [Clients](./clients.md#slow-clients).

## Lost Worker Groups

Timely dataflow can't lose a worker in the middle of a computation and keep going, so diff-table runs a cluster in _generations_, where each generation is one timely computation across all the worker groups. When a worker group stops, crashes, or loses its network, the coordinator ends the generation:

1. The other worker groups stop their workers.
2. The coordinator ends every session, and the view servers reconnect.
3. When every worker group is back, a new generation starts with empty tables.
4. The sources fill the tables again, and clients get fresh snapshots.

Clients see a `Status { live: false }` event while the view server has no generation to talk to. Their viewports keep their last rows in the meantime, and a define waits. When the new generation is up, they get `Status { live: true }` and new snapshots.

> [!WARNING]
> diff-table keeps no durable state, so a new generation starts empty. A source that can replay its data, such as a message queue read from a saved position, refills it. A feed can't replay, so the new generation only sees records pushed after it starts.

Between processes, an end notices a peer that vanished without closing its connection (for example, after a power loss) in about 25 seconds, through TCP keepalive.

## The Coordinator

Each cluster has one coordinator. While it's down, the cluster can't add views or start sessions, and worker groups can't add new strings to their dictionaries. There's no failover for it yet. See [Limits](../reference/limits.md).
