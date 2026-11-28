# The demo

The crate `diff-table-demo` in `apps/demo` shows how an application puts diff-table together. It has a simulated options market, four views of it, and a dashboard in the terminal.

## The market

The market is two source kinds, `orders` and `greeks`. About 2,000 new orders arrive each second, on the contracts of ten well-known underlyings. Each order goes from `open` to `partial` and `filled`, or to `cancelled`. The market deletes an order two minutes after its last change. The `greeks` table has the quote and the greeks of each contract in a fixed grid, and the market prices the grid again each second.

Each worker makes its own part of both tables, with no messages between workers. The key of each order names its worker, and each contract belongs to the worker of the hash of its name. The price of each underlying is a function of the time, so every worker uses the same prices. So the market keeps the source contract in one process or in many, and a new generation makes its rows again from the clock.

## One process

`diff-table-demo` runs every role in one process, serves the client protocol on `127.0.0.1:8080`, and shows the dashboard:

```sh
cargo run --release -p diff-table-demo --bin diff-table-demo
```

Press `q` to quit. With `--headless`, the demo serves clients and prints its logs, with no dashboard.

## Many processes

The binary `diff-table` runs one role in each process. Build it with `cargo build --release -p diff-table-demo`, and find it in `target/release`. This example runs a cluster of two worker groups on one machine. Start each command in a terminal of its own:

```sh
diff-table coordinator --groups 2
diff-table worker --group 0 --rows 127.0.0.1:7100 --timely 127.0.0.1:7200
diff-table worker --group 1 --rows 127.0.0.1:7101 --timely 127.0.0.1:7201
diff-table view-server --listen 127.0.0.1:8080
diff-table dashboard --url http://127.0.0.1:8080
```

Each command has `--help`, which lists its flags and their defaults. These commands make this cluster. The labels give the ports of these commands:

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

On many machines, bind each listener to an interface that the other machines can reach. If the other machines reach it at another address, give that address with `--row-address`, `--timely-address`, or `--url`.

## The views

The dashboard defines four views:

1. **Risk by symbol** joins each order to the greeks of its contract. It shows the net delta and vega of the fills of each symbol.
2. **Exchanges** shows the orders, the fill rate, and the cancels of each exchange.
3. **Latest fills** shows the newest fills, with the mark and the delta of each contract.
4. **Largest resting limit orders** shows the open limit orders with the most premium left to fill.
