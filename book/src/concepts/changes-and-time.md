# Changes and Time

diff-table describes every change to a table as a list of diffs, and groups them into ticks. In this chapter, we'll look at both, and at how a reader knows it has all of a tick rather than half.

## Diffs

Changes to a table are made of _diffs_, each of which adds or removes one row at a given time. We write a diff as `((key, row), time, ±1)`, where `+1` adds the row and `-1` removes it. There's no separate update: to change the row for a key, diff-table sends two diffs with the same time, one removing the old row and one adding the new row.

This is the model of differential dataflow, which calls these _updates_.

The model works because diffs add up. A diff that adds a row and another that removes the same row at the same time cancel out, which means their order within a tick doesn't matter, and diffs that pile up while waiting to be sent can be merged into fewer.

## Ticks

Diffs carry a time because a cluster moves forward in steps, called _ticks_, at a _tick interval_ such as 100 ms. In every tick, each worker:

1. Reads the new records from its sources.
2. Applies the coordinator's commands, such as building a new view.
3. Runs every node until the tick is complete.

Ticks are numbered from 0, and a tick's number is its _time_. Every diff from a tick carries that time, which makes the tick the unit of change that clients see: a client sees all of a tick or none of it.

The third step has a cost.

A tick isn't done until every node has caught up, so one slow view makes the tick longer for every other view on the same workers (see [Faults](../guide/faults.md#slow-views)).

## Progress

So far, we have diffs and the ticks they belong to. But diffs alone can't tell a reader when a tick is complete, because the last diff of a tick looks like any other. Instead, senders also send _progress_: progress to time *t* is a promise that every diff with a time before *t* has already been sent. Timely dataflow tracks progress for every operator, and calls the set of times that can still change a _frontier_.

diff-table carries progress all the way to the view servers. For each subscription, a worker group sends progress right after the rows, and a view server applies tick *t* only once progress from every worker group has passed *t*.

That's how a client never sees half of a tick.
