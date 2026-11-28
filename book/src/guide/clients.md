# Clients

Clients watch views through a _view server_. Each client opens a _session_, defines the views it wants, and opens a _viewport_ on each one, which first gets a snapshot of all its rows and then a diff for each tick that changes them.

A client can connect in three ways:

- **In the same process**, with `LocalClient`. This is what we used in the [Quick Start](../start/quick-start.md).
- **Over HTTP from Rust**, with the `client` feature.
- **Over HTTP from any language**, with code generated from the protocol's `.proto` files.

All three send the same requests and get the same events, so let's look at those first.

## Requests

| Request | What it does |
|---|---|
| `List` | Reads the catalog: the base nodes and published views, with their schemas. |
| `Define` | Defines a node from a plan, optionally publishing it under a name. |
| `Release` | Says the session no longer needs a node it defined. |
| `Open` | Opens a viewport on a node, with values for its parameters. |
| `Set` | Changes the parameter values of a viewport. |
| `Close` | Closes a viewport. |

Answers don't come back from the request itself. Instead, they arrive later as events on the session, in order with everything else, and `List` and `Define` carry a request number that we pick, so we can match the answer to the request. Because everything shares one ordered stream, a client that defines a node and then opens a viewport sees `Defined` before the viewport's first rows.

## Events

| Event | Meaning |
|---|---|
| `Status` | Whether the view server is connected to the cluster. |
| `Catalog` | The answer to `List`. |
| `Defined` | The answer to `Define`: the node and its schema. |
| `Error` | A request failed. |
| `Failed` | A node failed, and its viewports are closed. |
| `Update` | The changes of every viewport at one tick. Over HTTP, this is a run of `Change` events followed by a `Tick`. |

## Applying Changes

The view server sends changes, not whole tables, so each client keeps its own copy of each viewport's rows, by key, and applies each change to it:

- A **snapshot** replaces all the rows.
- A **diff** removes some keys, then adds or replaces some rows.

We should apply all the changes of one tick together. The view server moves every viewport of a session to each tick at the same moment, but a client that applied them one at a time could still show two viewports at different ticks for a moment.

When a viewport's parameters change, it keeps its old rows until the new ones are ready, then gets only the difference. The exception is when the same tick also changed the old rows, in which case it gets a new snapshot instead.

## Serving HTTP

To reach clients outside the process, we serve the protocol with the `server` feature. It uses [ConnectRPC], which works over HTTP/1.1, HTTP/2, and in browsers, and it gives us an axum router, so our application owns the runtime, the listener, and any other routes:

```rust,no_run
# async fn run(cluster: diff_table::LocalCluster) -> std::io::Result<()> {
use diff_table::server::Server;

let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
let server = Server::new(cluster.clients().clone(), "http://127.0.0.1:8080");
axum::serve(listener, server.router()).await
# }
```

Here, we pass `cluster.clients()`, the handle that opens sessions on the view server, and the second argument to `Server::new` is the address clients use to reach it. Each client learns that address when it opens a session and sends its later requests there, which lets a load balancer spread new sessions across many view servers without sticky routing.

## The Rust Client

On the other end, the `client` feature connects over HTTP. A program that is only a client can turn off the default features, so it doesn't build the roles of a cluster:

```toml
[dependencies]
diff-table = { git = "https://github.com/parkkeo1/diff-table", default-features = false, features = ["client"] }
```

The `connect` function in `diff_table::client` returns a `Client` that sends requests and an `Events` stream, which we can use from different tasks. This loop defines a view, opens a viewport once the answer arrives, and then reads its rows:

```rust,no_run
# async fn run() -> Result<(), diff_table::client::Error> {
use diff_table::plan::{Plan, source};
use diff_table::client::{Event, ViewportId, connect};

let (client, mut events) = connect("http://127.0.0.1:8080").await?;
let request = client.define(Plan::new("orders", source("orders")), None).await?;
while let Some(event) = events.next().await? {
    match event {
        Event::Defined { request: r, node, .. } if r == request => {
            client.open(ViewportId::new(0), node, Vec::new()).await?;
        }
        Event::Change(change) => {
            // Arrow record batches. The first column, `__key`, is the key of each row.
            let _rows = change.rows_batch();
        }
        Event::Tick { .. } => { /* apply the changes since the last tick */ }
        _ => {}
    }
}
# Ok(())
# }
```

Unlike `LocalClient`, this client's methods return a `RequestId` for `define` and `list`, and the answer carries the same ID. Over HTTP, an update arrives as one `Change` event per viewport followed by a `Tick`, and each change holds Arrow IPC streams that `rows_batch` and `removed_batch` decode. The session closes when we drop `Events`.

`connect` uses plain HTTP. For TLS, we pass an HTTP client that has it set up to `connect_with`.

## Other Languages

The `.proto` files ship with the diff-table crate, under [`proto/diff_table/v1`][proto]. Any language with ConnectRPC or gRPC support can generate a client from them. [The Client Protocol](../reference/protocol.md) describes the calls and messages.

## Slow Clients

Each session has a queue of 1,024 events in the view server. If a client falls so far behind that its queue fills, the view server closes that session rather than let its memory grow, and other sessions aren't affected. The closed session ends its stream with the error `unavailable`. The client should then connect again, which gives it a new session and fresh snapshots.

[ConnectRPC]: https://connectrpc.com
[proto]: https://github.com/parkkeo1/diff-table/tree/main/crates/diff-table/proto/diff_table/v1
