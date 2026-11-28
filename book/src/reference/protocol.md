# The Client Protocol

Clients talk to a view server with [ConnectRPC], which runs over HTTP/1.1 and HTTP/2, and in browsers. This page describes the calls and messages. For how to use them, see [Clients](../guide/clients.md).

## Features

| Feature | Module | Contents |
|---|---|---|
| `protocol` | `diff_table::protocol` | The messages and the Connect service, generated from the `.proto` files |
| `server` | `diff_table::server` | Serves the protocol for one view server, as an axum router |
| `client` | `diff_table::client` | The Rust client |

The `.proto` files ship with the crate, under `proto/diff_table/v1`. The Rust code generated from them ships too, so building diff-table doesn't need a protobuf compiler. The `client` feature doesn't turn on the default `cluster` feature, so a client builds without timely and differential dataflow.

## Calls

| Call | Kind | What it does |
|---|---|---|
| `Session` | Server stream | Opens a session. The stream carries every event of the session. |
| `List` | Unary | Reads the catalog. |
| `Define` | Unary | Defines a node from a plan. |
| `Release` | Unary | Releases a node. |
| `Open` | Unary | Opens a viewport. |
| `Set` | Unary | Changes a viewport's parameters. |
| `Close` | Unary | Closes a viewport. |

A session lasts as long as its `Session` stream. Every unary call names its session, and returns as soon as the view server has the request. Its answer, if any, comes later on the stream, in order with every other event. `List` and `Define` carry a request number that the client picks, and the answer carries the same number.

## A Session

```mermaid
sequenceDiagram
    participant K as Client
    participant V as View server
    K->>V: Session
    V-->>K: Opened (stream)
    V-->>K: Status (stream)
    K->>V: Define (unary)
    V-->>K: Defined (stream)
    K->>V: Open (unary)
    V-->>K: Change, one or more (stream)
    V-->>K: Tick (stream)
```

The first event, `Opened`, gives the session ID and the address of the view server. The client sends its unary calls to that address, so a load balancer can spread new sessions across view servers without sticky routing.

Next comes `Status`, which says whether the view server has a live compute session. While it doesn't, viewports keep their rows and a define waits. When the compute session opens again, viewports get fresh snapshots and the define gets its answer. The exception is a define that publishes a new name for an existing node, which fails until the session is back.

## Plans

Plans travel as protobuf messages that mirror the plan types in the `plan` module one for one, so anything a Rust plan can say, the protocol can say. A test sends random plans through protobuf and back and checks that they don't change.

The server converts each plan to the Rust types as soon as it arrives, and rejects any plan with a missing field. So the rest of diff-table never sees an incomplete plan, and the Rust types can change between releases while the messages stay compatible with older clients.

## Rows

The rows of an update arrive as one or more `Change` events for each viewport, then a `Tick`. Apply the changes when the tick arrives, so every viewport moves to the new time together.

Rows travel as [Arrow] IPC streams in `bytes` fields. The first column, `__key`, holds each row's key. Removed rows travel as an IPC stream with only the key column.

Most gRPC and Connect clients cap a message at 4 MiB, and a snapshot can be much bigger. So the view server splits the rows of a change into _parts_ of at most 3 MiB. It encodes the first few thousand rows to estimate the size of a row, picks a part size, and then halves any encoded part that's still too big. The first part of a snapshot has `snapshot` set, which tells the client to remove its old rows first.

## Errors

| Situation | What the client sees |
|---|---|
| A request is refused | An `Error` event, with the request number or viewport |
| A node fails or is gone | A `Failed` event, and its viewports close |
| The client's queue of 1,024 events fills | The stream ends with `unavailable` |
| The view server closes the session for another reason | The stream ends with `unavailable` |

A stream ends normally only when the client closes it. After `unavailable`, the client should connect again. It gets a new session and fresh snapshots for the viewports it opens.

[ConnectRPC]: https://connectrpc.com
[Arrow]: https://arrow.apache.org
