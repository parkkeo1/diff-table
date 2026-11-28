# Changes and time

This chapter explains how diff-table describes a change and how it groups changes in time. It also explains how a reader knows that a group of changes is complete.

## Diffs

Tables change through diffs. A **diff** adds or removes one row at a given time, and we write it as `((key, row), time, ±1)`. A `+1` adds the row, and a `-1` removes it. To update the row of a key, diff-table sends two diffs at the same time. One removes the old row, and one adds the new row.

This is the model of differential dataflow, which calls these updates. It has a useful property: you can add diffs together. Two diffs that add and remove the same row at the same time cancel each other. So diff-table can merge the diffs that wait, and send less.

## Ticks

A cluster advances in **ticks**. Each cluster sets its **tick interval**, such as 100 ms. In each tick, every worker does these things:

1. It reads the new records of its sources.
2. It applies the commands of the coordinator, such as a new view.
3. It runs every node until the tick is complete.

Ticks have numbers from 0, and the number of a tick is its **time**. Every diff that a tick makes carries that time. So a tick is the unit of change that clients see: a client sees all of a tick, or none of it.

A tick waits for every view on the workers. A view that takes a long time makes the tick take longer for every other view on the same workers. See [Known limits](../limits.md).

## Progress

**Progress** to time *t* is a promise from a sender: it sent every diff with a time before *t*. Timely dataflow tracks progress for every operator, and it calls the set of times that can still change a **frontier**.

diff-table carries progress to the edge. For each subscription, a worker group sends progress after the rows that it sends to a view server. A view server applies tick *t* only when progress from every worker group passes *t*. So a reader never sees half of a tick.
