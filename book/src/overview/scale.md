# Scale and data assumptions

We design diff-table for the scale in this chapter, and we test it with data of the same shape. These numbers are targets. The benchmarks check them.

## The size of a table

One table can hold up to 10 billion cells, where a cell is one value of one column in one row. At 500 columns, that is 20 million rows. At 8 bytes for each cell, it is 80 GB of raw data. One cluster runs many tables at the same time, together with the views that transform, join, and aggregate them.

A table of this size needs a cluster of many processes, or one large machine.

## The shape of the data

Columns are not only numbers. Our test data uses this mix of columns:

| Share of columns | Type |
|---|---|
| 50% | Floats |
| 20% | Integers |
| 20% | Strings with few distinct values, such as a category or a region |
| 5% | Strings with many distinct values, such as a record ID or a note |
| 5% | Lists or maps |

About 10% of the values are null.

## Throughput

An upsert source with 500 columns takes in 25 million cell writes each second. When append-only sources exist, they must meet the same target with tables of 25 and 100 columns.

We measure these targets with the feed, so the numbers show diff-table alone. A source kind for an external system adds its own cost, such as the cost to decode messages.

The crate `diff-table-bench` in `apps/bench` measures them. Its `ingest` suite loads and updates a feed of a table with the column mix above, on one process or on worker groups over TCP. A phase ends when a client sees its last record, so the time covers the whole path to the client. Run it with `cargo bench -p diff-table-bench --bench ingest -- --help` to see its flags.

## Latency

diff-table works in ticks. Each cluster sets its tick interval, from 100 ms for low latency to 500 ms for more throughput. A change reaches a client after the tick that holds it ends, so the tick interval is the main part of the latency.

## A production target

Beyond the first version, we design for this workload:

- One wide table of events, with 1,000 columns.
- 200,000 updates each second.
- About 50 million unique keys by the end of a day.
- 100 distinct views at the same time. Each one is a user's own mix of filters, projections, aggregations, and sorts.

The busiest process of the cluster must use at most 32 CPUs and 64 GB of resident memory. Popular slices of the data, such as the events of one busy category, can be shared nodes that users choose by name. diff-table does not route a view to a shared node on its own.

We also want a slow view to have no effect on its table, or on the other views. The first version does not meet this goal. See [Known limits](../limits.md).
