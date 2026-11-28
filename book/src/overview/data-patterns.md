# Data Patterns

Live data tends to come in a few familiar shapes. Let's look at the ones diff-table is built for, and at how it handles each of them.

## Updates by Key

Many sources send the latest version of a record every time it changes. Think of an order that moves from open to partly filled to filled. Each record has a unique key, and each message carries the full row: every column, whether it changed or not. A new message for a key replaces that key's row, and a delete removes it.

An _upsert source_ handles this pattern. It remembers the latest row for each key, and when a message arrives, it compares the new row with the old one to produce diffs. Its table holds one row per live key, so its size depends on how many keys there are, not on how many messages have arrived.

For this to work, the source has to deliver all the messages for one key in order. A message system that keeps all the messages for a key in one partition does exactly that.

## Snapshot Grids

Some tables have a fixed shape, such as the current totals by category and region. Usually a grid like this is a view: a group-by over a table of updates. It can also come straight from a source that sends the whole grid, with one key for each cell or row. Either way, when the grid changes, clients get diffs for just the rows that changed.

## Append-Only History

Other sources only ever add records, like the readings of a device over time. Clients often want two things from data like this: the latest values, and the history behind them.

The first version doesn't have a source kind for this pattern yet. We plan to add append-only sources later, with a _retention policy_ that limits how much history each table keeps in memory, and we'll describe that policy properly once we build it. In the meantime, you can keep a bounded history with an upsert source, for example by using one key for each device and minute.
