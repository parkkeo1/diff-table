# The client protocol

Clients talk to a view server with [ConnectRPC], so the protocol works over HTTP/1.1 and HTTP/2, and in web browsers. This chapter describes the calls and the events of a client session.

## The crates

The protocol has three crates:

- `diff-table-api` holds the `.proto` files in its folder `diff_table/v1`, and the Rust code that the build generates from them. Clients in other languages generate their code from the same files.
- `diff-table-server` serves the protocol for one view server. It gives your application an axum router, and your application owns the listener, the runtime, and any other routes.
- `diff-table-client` is the client library in Rust.

The build of `diff-table-api` runs the [Buf CLI], so `buf` must be on your `PATH`.

## Plans in the protocol

The protocol sends plans as protobuf messages. Each message mirrors one type of the plan IR in `diff-table-plan`, so the protocol can express every plan. A test sends random plans through protobuf and back, and checks that they do not change.

The IR stays the form that the rest of diff-table uses. Protobuf lets every field be absent and every enum hold an unknown value. So the server converts each plan to the IR once, when it arrives, and it rejects a plan with a missing field. After that, the code works only with plans that are complete. The IR can also change inside a release, but the messages must stay compatible with older clients.

## A session

A client opens a session with the call `Session`. The view server answers with a stream of events, and the session lasts as long as the stream.

The first event, `Opened`, gives the ID of the session and the address of the view server. The client sends its requests to that address with the unary calls `List`, `Define`, `Release`, `Open`, `Set`, and `Close`. Each request names the session. So a load balancer can spread new sessions over many view servers, and it needs no sticky routing.

A `Status` event tells the client whether the view server has a live compute session. While it does not, the viewports keep their rows, and a define waits. When the compute session opens again, the viewports get new snapshots, and the define gets its answer. A define that publishes a new name for an existing node fails until the session opens.

This diagram shows the start of a session, a define, and the first rows of a viewport:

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

A unary call returns as soon as the view server has the request. The answer comes later on the stream, in the order of the other events. For example, a client that defines a node and then opens a viewport on it gets `Defined` before the first rows of the viewport. `List` and `Define` carry a request number that the client picks, and the answer carries the same number.

## Rows

The rows of an update come as `Change` events, one or more for each viewport, and then a `Tick` event. A client applies the changes when the tick comes, so all its viewports show the same time.

Rows travel as [Arrow] IPC streams in `bytes` fields. The first column, `__key`, holds the key of each row. Removed rows travel as an IPC stream with only the key column. The view server encodes the rows of a change once, and every viewport that shows the change gets the same bytes.

A message of gRPC or Connect is at most 4 MiB in most clients, and a snapshot can be much larger. So the view server splits the rows of a change into **parts** of at most 3 MiB each. It encodes the first few thousand rows to estimate the size of a row. Then it measures each encoded part, and it splits a part in half until it fits. The first part of a snapshot tells the client to remove its old rows first.

## Slow clients and errors

Each client session has a queue of 1,024 events in the view server. If a client stops reading and its queue fills, the view server closes that session. The other sessions do not notice.

The stream ends normally only when the client closes it. If the view server closes a session, the stream ends with the error `unavailable`, and the client connects again. A client that connects again gets a new session, and new snapshots for the viewports that it opens.

[ConnectRPC]: https://connectrpc.com
[Buf CLI]: https://buf.build/docs/cli/
[Arrow]: https://arrow.apache.org
