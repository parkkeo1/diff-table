# Data patterns

Live data comes in a few common shapes. This chapter describes the shapes that diff-table handles, and how it handles each one.

## Updates by key

Many sources send the latest version of a record each time it changes, such as an order that moves from open to filled. Each record has a unique key, and each message holds the full row: all the columns, changed and unchanged. A new message for a key replaces the row of that key, and a delete removes it.

An **upsert source** handles this pattern. It keeps the latest row of each key, and it turns each message into diffs against that row. Its table holds one row for each live key, so its size depends on the number of keys, not on the number of messages.

The source must deliver all the messages of one key in order. A message system that keeps the messages of one key in one partition does this.

## Snapshot grids

Some tables have a fixed shape, such as the current totals by category and region. A grid like this is usually a view: a group-by over a table of updates. It can also come from a source that sends the full grid, with one key for each cell or row. Either way, a change to the grid reaches clients as diffs of the rows that changed.

## Append-only history

Some sources only add records, such as the measurements of a device over time. Clients often want both the latest values and the history.

The first version does not have a source kind for this pattern. A later version adds append-only sources, with a **retention policy** that limits how much history each table keeps in memory. We describe that policy when we build it. Until then, you can store a bounded history with an upsert source, for example with one key for each device and minute.
