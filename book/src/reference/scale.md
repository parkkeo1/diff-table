# Scale

This page sets out the scale diff-table is designed for, and the shape of the data we test it with. Treat the numbers as targets: the benchmarks check them, but they aren't promises about every workload.

## Table Size

One table can hold up to 10 billion cells, where a cell is one value of one column in one row. With 500 columns, that's 20 million rows. At 8 bytes a cell, it's 80 GB of raw data. And a cluster doesn't run just one table. It runs many of them at once, along with the views that transform, join, and aggregate them.

A table that size needs either a cluster of many processes or one very large machine.

## Data Shape

Real tables aren't only numbers, so the test data uses this mix of columns:

| Share of columns | Type |
|---|---|
| 50% | Floats |
| 20% | Integers |
| 20% | Strings with few distinct values, such as a symbol or a category |
| 5% | Strings with many distinct values, such as a record ID or a note |
| 5% | Lists or maps |

About 10% of the values are null.

## Throughput

The target is for an upsert source with 500 columns to take 25 million cell writes per second. Once append-only sources exist, they'll need to meet the same target with tables of 25 and 100 columns.

We measure throughput with a feed, so the numbers reflect diff-table alone. A source kind for an external system adds its own costs, like decoding messages.

The `diff-table-bench` package in `apps/bench` runs these measurements. Its `ingest` suite loads and then updates a feed of a table with the column mix above, either in one process or across worker groups over TCP. A phase ends only when a client sees its last record, so the time covers the whole path from the source to the client. To see its flags, run `cargo bench -p diff-table-bench --bench ingest -- --help`.

## Latency

A change reaches a client once its tick ends, so most of the latency is the tick interval. Shorter ticks, around 100 ms, give lower latency, and longer ones, up to 500 ms, give more throughput.

## Production Target

Past the first version, this is the workload we're designing toward:

- One wide table of events, with 1,000 columns.
- 200,000 updates every second.
- About 50 million unique keys by the end of a day.
- 100 different views running at once, each one a user's own mix of filters, projections, aggregations, and sorts.

The busiest process in the cluster should use no more than 32 CPUs and 64 GB of resident memory. Popular slices of the data, like the events of one busy category, can be published views that people build on by name. diff-table won't route a view to a published view by itself, though. Someone has to choose to build on it.

A slow view should have no effect on its table or on any other view. The first version doesn't meet this goal yet (see [Limits](./limits.md#performance)).
