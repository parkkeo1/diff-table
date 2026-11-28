# The Client Protocol

A view server is only useful if clients can reach it, and those clients won't all be written in Rust. Some will be in a browser. So clients talk to a view server with [ConnectRPC], which works over HTTP/1.1 and HTTP/2, and in web browsers too. In this chapter, we'll walk through what a client session looks like on the wire: the calls a client makes and the events it gets back.

## The Crates

Three crates make up the protocol:

- `diff-table-api` holds the `.proto` files, in its `diff_table/v1` folder, along with the Rust code that the build generates from them. Clients in other languages generate their code from the same files.
- `diff-table-server` serves the protocol for one view server. It hands your application an axum router, and your application owns the listener, the runtime, and any other routes.
- `diff-table-client` is the client library for Rust.

Building `diff-table-api` runs the [Buf CLI], so you'll need `buf` on your `PATH`.

## Plans in the Protocol

The protocol sends plans as protobuf messages. Each message mirrors one type of the plan IR in `diff-table-plan`, so anything you can say as a plan, you can say over the protocol. A test sends random plans through protobuf and back, and checks that they come out unchanged.

Inside diff-table, though, the IR is what everything uses. Protobuf allows any field to be missing and any enum to hold a value nobody's heard of, and we don't want the rest of the code to worry about that. So the server converts each plan to the IR once, as soon as it arrives, and it rejects a plan with a missing field. From then on, the code only ever sees complete plans. This split also gives us some freedom: the IR can change between releases, while the messages stay compatible with older clients.

## A Session

A client starts a session with the `Session` call. The view server answers with a stream of events, and the session lasts as long as that stream does.

The first event, `Opened`, gives the client its session ID and the address of the view server. The client then sends its requests to that address with the unary calls `List`, `Define`, `Release`, `Open`, `Set`, and `Close`. Every request names its session. That's what lets a load balancer spread new sessions across many view servers without any sticky routing: once a client knows its view server's address, it talks to that server directly.

Next comes a `Status` event, which tells the client whether the view server has a live compute session. While it doesn't, the viewports hold on to their rows, and a define waits. When the compute session opens again, the viewports get fresh snapshots, and the define gets its answer. There's one exception: a define that publishes a new name for a node that already exists fails until the session is open again.

Here's how the start of a session, a define, and the first rows of a viewport fit together:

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

Notice that the answers don't come back from the unary calls themselves. A unary call returns as soon as the view server has the request, and the answer shows up later on the stream, in order with every other event. So a client that defines a node and then opens a viewport on it will always see `Defined` before the viewport's first rows. `List` and `Define` carry a request number that the client picks, and the answer carries the same number, so the client can match them up.

## Rows

The rows of an update arrive as `Change` events, one or more for each viewport, followed by a `Tick` event. A client waits for the tick before it applies the changes, so all of its viewports move to the new time together.

Rows travel as [Arrow] IPC streams inside `bytes` fields. The first column, `__key`, holds each row's key. Removed rows travel as an IPC stream with only the key column. The view server encodes the rows of a change once, and every viewport that shows that change gets the same bytes.

There's a size problem to deal with, though. Most gRPC and Connect clients cap a message at 4 MiB, and a snapshot can be much bigger than that. So the view server splits the rows of a change into _parts_ of at most 3 MiB each. It encodes the first few thousand rows to estimate how big a row is, picks a part size from that, and then checks each encoded part, splitting it in half until it fits. The first part of a snapshot tells the client to remove its old rows before it adds the new ones.

## Slow Clients and Errors

What if a client stops reading? Each client session has a queue of 1,024 events in the view server. If a client falls so far behind that its queue fills up, the view server closes that session. The other sessions don't notice a thing, and the view server's memory stays bounded.

A stream only ends normally when the client closes it. If the view server closes a session, the stream ends with the error `unavailable`, and the client should connect again. When it does, it gets a new session, and fresh snapshots for the viewports it opens.

[ConnectRPC]: https://connectrpc.com
[Buf CLI]: https://buf.build/docs/cli/
[Arrow]: https://arrow.apache.org
