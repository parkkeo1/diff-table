//! diff-table: live, ticking tables as incremental views, built on timely and differential
//! dataflow in Rust.
//!
//! This crate is the facade of diff-table. It re-exports the library crates as modules.
//!
//! | Module | Crate | Contents |
//! |---|---|---|
//! | [`compute`] | `diff-table-compute` | The worker side: sources, upsert, the compiler, and the node host |
//! | [`coordinator`] | `diff-table-coordinator` | The coordinator: the catalog, plan reuse, sessions, generations, and dictionaries |
//! | [`data`] | `diff-table-data` | Column types, the row format, and dictionaries |
//! | [`link`] | `diff-table-link` | Links between the roles: messages, flat batches, frames, and the outbox |
//! | [`plan`] | `diff-table-plan` | Plans of views: tables, expressions, parameters, and the type checker |
//! | [`view`] | `diff-table-view` | The view server: client sessions, viewports, bindings, and stores |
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

pub use diff_table_compute as compute;
pub use diff_table_coordinator as coordinator;
pub use diff_table_data as data;
pub use diff_table_link as link;
pub use diff_table_plan as plan;
pub use diff_table_view as view;

mod local;
pub mod net;
mod role;

pub use local::{LocalCluster, LocalConfig, StartError};
pub use role::group::GroupError;
pub use role::view::{CLIENT_QUEUE, ClientSender, Clients, LocalClient, Stopped};

// C-SEND-SYNC: an application moves a cluster and its clients to other threads.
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
