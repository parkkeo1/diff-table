//! The links between the roles of a diff-table cluster.
//!
//! A cluster has three kinds of link, and this module has the messages of each:
//!
//! | Link | Ends | Messages |
//! |---|---|---|
//! | Control link | View server and coordinator | [`ControlRequest`], [`ControlEvent`] |
//! | Cluster link | Worker group and coordinator | [`FromGroup`], [`ToGroup`] |
//! | Row link | Worker group and view server | [`RowHello`], [`RowMessage`] |
//!
//! A link is a pair of typed channels, which [`channel`] makes. In one process, the messages
//! move through the channels as values. Between processes, the transport in [`tcp`] connects
//! the channels to a connection, and it sends each message in a frame (see [`frame`]). So the
//! code of each role is the same in both cases.
//!
//! A [`FlatBatch`] holds the changes of one row message in one buffer, and a receiver reads
//! each key and row as a slice of it. An [`Outbox`] holds the messages of a row link while the
//! view server reads slowly, and it merges them.
//!
//! The book chapter "Links between the roles" describes the design.

pub mod channel;
pub mod frame;
pub mod tcp;

mod batch;
mod cluster;
mod control;
mod ids;
mod outbox;
mod rows;

pub use batch::{BatchBuilder, BatchError, FlatBatch};
pub use cluster::{Command, Dataflow, ExportScope, FromGroup, Measure, Member, Report, ToGroup};
pub use control::{ControlEvent, ControlRequest, GroupAddress, NodeSchema, PublishedNode};
pub use ids::{ExportId, Generation, GroupId, NodeId, RequestId, SessionId, Time};
pub use outbox::{Outbox, OutboxConfig, OverLimit};
pub use rows::{RowHello, RowMessage};

// C-SEND-SYNC: messages move between threads, and batches are shared between them.
const _: () = {
    const fn send<T: Send>() {}
    const fn send_sync<T: Send + Sync>() {}
    send::<ControlRequest>();
    send::<ControlEvent>();
    send::<FromGroup>();
    send::<ToGroup>();
    send::<RowMessage>();
    send_sync::<FlatBatch>();
    send::<Outbox>();
};
