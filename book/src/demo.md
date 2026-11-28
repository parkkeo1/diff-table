# The Demo

It's one thing to read about roles and links, and another to watch them run. The `diff-table-demo` crate in `apps/demo` puts all the pieces together in a small but realistic application: a simulated options market, four views over it, and a dashboard that runs in your terminal.

## The Market

The market is made of two source kinds, `orders` and `greeks`. About 2,000 new orders arrive every second, spread across the contracts of ten well-known underlyings. An order moves from `open` to `partial` and `filled`, or else to `cancelled`, and the market deletes it two minutes after its last change. Alongside the orders, the `greeks` table holds the quote and the greeks for each contract in a fixed grid, and the market reprices the whole grid every second.

Here's a design problem the demo has to solve. Each worker makes its own part of both tables, and the workers never send each other messages. So how do they agree on anything? The answer is that nothing depends on coordination. Every order's key names the worker that made it, and each contract belongs to whichever worker its name hashes to. Prices are a function of the clock, so every worker computes the same prices on its own. That's enough for the market to keep the source contract, whether it runs in one process or many, and a new generation can rebuild its rows from the clock alone.

## One Process

The quickest way to try it is the `diff-table-demo` binary. It runs every role in one process, serves the client protocol on `127.0.0.1:8080`, and shows the dashboard:

```sh
cargo run --release -p diff-table-demo --bin diff-table-demo
```

Press `q` to quit. If you'd rather not have the dashboard, pass `--headless`, and the demo will serve clients and print its logs instead.

## Many Processes

The `diff-table` binary runs one role per process. You can build it with `cargo build --release -p diff-table-demo`, and you'll find it in `target/release`. This example runs a cluster of two worker groups on one machine. Start each command in its own terminal:

```sh
diff-table coordinator --groups 2
diff-table worker --group 0 --rows 127.0.0.1:7100 --timely 127.0.0.1:7200
diff-table worker --group 1 --rows 127.0.0.1:7101 --timely 127.0.0.1:7201
diff-table view-server --listen 127.0.0.1:8080
diff-table dashboard --url http://127.0.0.1:8080
```

Every command has a `--help` that lists its flags and their defaults. Here's the cluster those commands build, with the ports they use:

```mermaid
flowchart TB
    C["coordinator<br/>:7000"]
    subgraph groups["timely connections on :7200 and :7201"]
        W0["worker --group 0<br/>rows on :7100"]
        W1["worker --group 1<br/>rows on :7101"]
    end
    V["view-server<br/>:8080"]
    D["dashboard"]
    C <--> groups
    C <--> V
    groups -->|"row links"| V
    V <-->|"HTTP"| D
```

To spread the cluster across machines, bind each listener to an interface the other machines can reach. If they reach it at a different address, say so with `--row-address`, `--timely-address`, or `--url`.

## The Views

The dashboard defines four views, each showing off a different part of the plan language:

1. *Risk by symbol* joins each order to the greeks of its contract, and shows the net delta and vega of the fills for each symbol.
2. *Exchanges* shows the orders, the fill rate, and the cancels for each exchange.
3. *Latest fills* shows the newest fills, with the mark and the delta of each contract.
4. *Largest resting limit orders* shows the open limit orders with the most premium left to fill.
