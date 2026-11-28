# Status

diff-table 0.1.1 is on crates.io, and the book is on GitHub Pages. The book and the crate docs describe the design, so this file holds only the open questions, the measured costs, and the next steps. Publish a new version only when the user approves it.

## Open Questions

- Should a new generation restore source state from a durable cache (for example, Parquet on S3) rather than replay its sources? It conflicts with the non-goal of durable storage, so it needs a decision first.
- Browser clients that want JSON need the JSON codec of connectrpc, which is off.
- Dates are `i64` days, but Polars uses `i32`. If we bound dates to `i32` at the edges, casts from Date to Datetime[ms] could be non-nullable again.

## Measured Costs

- M-series laptop, 500 columns, 100 ms ticks: 1M rows load at 605k rows/s and update at 137k rows/s, which is 68M cells/s against a 25M target. Peak RSS is 8.5 GB for about 3.3 GB of rows. Two groups over TCP match one process.
- Push to client at 20k records/s: p50 56 ms, p99 107 ms.
- Known but not measured one by one: a store's copy and `Arc` clone of each row, the left join's pad rows, trace slow-path clones, the copy of each batch into its frame, a computed node's allocation per output row, and the second arrangement of a join's right table.

## Next Steps

1. Decide the open questions, starting with the durable source cache.
2. Profile memory during updates, which is about 2.6× the rows because old row versions live until the spine merges. Try compaction or merge effort before a larger-than-RAM target.
3. Add append-only sources with a retention policy, and general joins.
4. Before 1.0, give the network configs builders, since all of their fields are required.
