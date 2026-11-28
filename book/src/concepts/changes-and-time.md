# Changes and Time

When data is always changing, two questions come up right away. How do you describe a change? And how does someone reading the changes know they've seen all of them, rather than half? This chapter answers both.

## Diffs

We said earlier that tables change through diffs. Let's be more precise. A diff adds or removes one row at a given time, and we write it as `((key, row), time, ±1)`. A `+1` adds the row, and a `-1` removes it. To change the row for a key, diff-table sends two diffs with the same time: one that removes the old row, and one that adds the new row.

This is the model of differential dataflow, which calls these _updates_. It has a property that turns out to be very handy: diffs add up. If one diff adds a row and another removes the same row at the same time, they cancel out. So when diffs pile up waiting to be sent, diff-table can merge them and send less.

## Ticks

A cluster moves forward in _ticks_, and each cluster sets its own _tick interval_, such as 100 ms. In every tick, each worker does three things:

1. It reads the new records from its sources.
2. It applies the coordinator's commands, such as building a new view.
3. It runs every node until the tick is complete.

Ticks are numbered from 0, and a tick's number is its _time_. Every diff a tick produces carries that time. That makes the tick the unit of change that clients see: a client sees all of a tick or none of it, never part of one.

There's a catch, though. A tick isn't done until every view on the workers has caught up, so one slow view makes the tick longer for every other view on the same workers. We'll come back to this in [Known Limits](../limits.md).

## Progress

How does a reader know that a tick is complete? It waits for progress. _Progress_ to time *t* is a promise from a sender that it has sent every diff with a time before *t*. Timely dataflow tracks progress for every operator, and it calls the set of times that can still change a _frontier_.

diff-table carries progress all the way to the edge of the system. For each subscription, a worker group sends progress right after the rows it sends to a view server. A view server applies tick *t* only once progress from every worker group has passed *t*. That's how a reader never sees half of a tick.
