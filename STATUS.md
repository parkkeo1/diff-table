# Status

The book and the crate docs describe the design. This file holds the open questions, the measured costs, and the next steps.

## Open Questions

- Should a new generation restore source state from a durable cache (for example, Parquet on S3) rather than replay its sources? It conflicts with the non-goal of durable storage, so it needs a decision first.
- Should we turn on the JSON codec of connectrpc? Browser clients that want JSON need it.
- Dates are `i64` days, but Polars uses `i32`. Should we bound dates to `i32` at the edges, so that casts from Date to Datetime[ms] can't produce nulls?

## Measured Costs

- The current baseline, on an M-series laptop with 500 columns and 100 ms ticks: 1M rows load at 605k rows/s and update at 137k rows/s, which is 68M cells/s against a 25M target. Peak RSS is 8.5 GB for about 3.3 GB of rows. Two groups over TCP match one process.
- Push to client at 20k records/s: p50 56 ms, p99 107 ms.
- Known but not measured one by one: a store's copy and `Arc` clone of each row, the left join's pad rows, trace slow-path clones, the copy of each batch into its frame, a computed node's allocation per output row, and the second arrangement of a join's right table.

## Next Steps

1. Decide the open questions, starting with the durable source cache.
2. Profile memory during updates, which is about 2.6× the rows because old row versions stay until the spine merges. Try compaction or merge effort before we target tables larger than memory.
3. Add append-only sources with a retention policy, and general joins.
4. Before 1.0, give the network configs builders, since all of their fields are required.
