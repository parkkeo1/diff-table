//! Live, ticking tables as incremental views, built on timely and differential dataflow in Rust.
//!
//! You define views over your data as plans, and diff-table keeps each view up to date as the
//! data changes. A client that watches a view gets a snapshot of its rows first, and then only
//! the rows that change. The [book] explains how to use diff-table and how it works.
//!
//! # One process
//!
//! [`LocalCluster`] runs every role of a cluster in this process: a coordinator, one worker
//! group, and one view server. Each role runs on its own thread, and the roles talk on
//! in-process links with the same code as in a cluster of many processes. Clients connect to
//! the view server as [`LocalClient`]s.
//!
//! # Many processes
//!
//! The types in [`net`] run each role on TCP, so the roles of a cluster can run in many
//! processes. They use the same code as [`LocalCluster`], with links over TCP.
//!
//! # Modules
//!
//! | Module | Contents |
//! |---|---|
//! | [`data`] | Column types, the row format, and dictionaries |
//! | [`plan`] | Plans of views: tables, expressions, parameters, and the type checker |
//! | [`compute`] | The worker side: sources, upsert, the compiler, and the node host |
//! | [`coordinator`] | The coordinator: the catalog, plan reuse, sessions, generations, and dictionaries |
//! | [`view`] | The view server: client sessions, viewports, bindings, and stores |
//! | [`link`] | Links between the roles: messages, flat batches, frames, and the outbox |
//! | [`net`] | The roles of a cluster on TCP |
//! | [`protocol`] | The client protocol: protobuf messages, the Connect service, and plans |
//! | [`server`] | The client protocol of a view server, as an axum router |
//! | [`client`] | The Rust client of the client protocol |
//!
//! # Features
//!
//! - **`cluster`** (default): the roles of a cluster, which run on timely and differential
//!   dataflow. It turns on every module except `protocol`, `server`, and `client`.
//! - **`protocol`**: the generated protobuf messages and Connect service of the client protocol.
//! - **`server`**: the axum router that serves the client protocol. It turns on `cluster` and
//!   `protocol`.
//! - **`client`**: the Rust client. It turns on `protocol`, but not `cluster`, so a client
//!   doesn't build timely or differential dataflow.
//!
//! The `data` and `plan` modules are always on.
//!
//! # Public dependencies
//!
//! Some types of other crates are part of the API of diff-table. When such a crate has a
//! version before 1.0, or often has new major versions, diff-table re-exports it, so you can
//! use its types without a version that differs from ours:
//!
//! | Re-export | Feature | Where it appears |
//! |---|---|---|
//! | [`timely`], [`differential_dataflow`] | `cluster` | Built-in dataflows and source kinds |
//! | [`flume`] | `cluster` | The event channel of a [`LocalClient`] |
//! | [`axum`] | `server` | The router of [`server::Server`] |
//! | [`arrow_array`], [`arrow_schema`] | `client` | The record batches of [`client`] changes |
//! | [`buffa`], [`connectrpc`] | `protocol` | The generated messages and the Connect client |
//!
//! [book]: https://parkkeo1.github.io/diff-table/

#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod data;
pub mod plan;

#[cfg(feature = "cluster")]
pub mod compute;
#[cfg(feature = "cluster")]
pub mod coordinator;
#[cfg(feature = "cluster")]
pub mod link;
#[cfg(feature = "cluster")]
pub mod view;

#[cfg(feature = "protocol")]
pub mod protocol;

#[cfg(feature = "server")]
pub mod server;

#[cfg(feature = "client")]
pub mod client;

#[cfg(feature = "server")]
#[doc(no_inline)]
pub use axum;
#[cfg(feature = "client")]
#[doc(no_inline)]
pub use {arrow_array, arrow_schema};
#[cfg(feature = "protocol")]
#[doc(no_inline)]
pub use {buffa, connectrpc};
#[cfg(feature = "cluster")]
#[doc(no_inline)]
pub use {differential_dataflow, flume, timely};

#[cfg(feature = "cluster")]
mod local;
#[cfg(feature = "cluster")]
pub mod net;
#[cfg(feature = "cluster")]
mod role;

#[cfg(feature = "cluster")]
pub use local::{LocalCluster, LocalConfig, StartError};
#[cfg(feature = "cluster")]
pub use role::group::GroupError;
#[cfg(feature = "cluster")]
pub use role::view::{CLIENT_QUEUE, ClientSender, Clients, LocalClient, Stopped};

// C-SEND-SYNC: an application moves a cluster and its clients to other threads.
#[cfg(feature = "cluster")]
const _: () = {
    const fn send_sync<T: Send + Sync>() {}
    send_sync::<LocalCluster>();
    send_sync::<LocalClient>();
    send_sync::<Clients>();
    send_sync::<ClientSender>();
    send_sync::<GroupError>();
    send_sync::<net::CoordinatorServer>();
    send_sync::<net::WorkerGroup>();
    send_sync::<net::GroupStopper>();
    send_sync::<net::ViewServer>();
};
