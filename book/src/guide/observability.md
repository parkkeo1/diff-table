# Observability

The libraries write logs through [`tracing`] and metrics through [`metrics`], and where they end up is up to your application. Once you install a `tracing` subscriber and a `metrics` recorder, diff-table writes to them.

## Metrics

| Metric | Kind | Labels | Meaning |
|---|---|---|---|
| `diff_table_tick_seconds` | Histogram | | Time each worker takes to finish a tick. |
| `diff_table_node_busy_microseconds_total` | Counter | `node` | Time the workers spent running a node, added up over all workers. |
| `diff_table_node_records` | Gauge | `node` | Records held in a node's arrangements, over all workers. |
| `diff_table_failed_nodes_total` | Counter | | Views that failed. |

## View Costs

Each worker measures every node in every tick: how long it ran and how many records its arrangements hold. The coordinator then adds up the measures from all workers.

Only nodes with a name get the `node` metrics, which means base nodes and published views. We left the others out because a label for every view would create a new series for each one, and the series would stay in the registry after the view is gone. If you want to watch a view's cost, publish it.

When ticks take much longer than the tick interval, compare the busy time of each node to find the one that's too expensive.

[`tracing`]: https://docs.rs/tracing
[`metrics`]: https://docs.rs/metrics
