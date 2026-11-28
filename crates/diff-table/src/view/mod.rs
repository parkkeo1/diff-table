//! The view server of diff-table, as a state machine with no I/O.
//!
//! A view server serves client sessions. Each client opens viewports on nodes, and the view
//! server sends it a snapshot of each viewport and then the changes of each tick. The
//! [`Hub`] holds the state of a view server:
//!
//! - **Nodes.** A client defines each node that it uses with a plan. The hub gives it a node
//!   ID that lasts for the life of the view server, and it finds the node of the compute
//!   session through the coordinator. A plan that only reads a node by its name, such as
//!   `source("orders")`, is that node.
//! - **Bindings and stores.** Viewports with the same parameter values share a binding. The
//!   hub subscribes to each node that a viewport shows, and it keeps the current rows of each
//!   binding in a store.
//! - **One time.** The hub applies tick *t* to every store when every ready subscription has
//!   progress past *t* from every worker group. Then it sends each client the changes of all
//!   its viewports as one update. So the viewports of one client always agree.
//! - **New compute sessions.** When a link to the cluster breaks, the compute session ends.
//!   The hub keeps its clients, viewports, and nodes. A define waits until a session is
//!   open, except a new name for a node that the hub already has. When a new session opens,
//!   the hub defines its nodes again, and each viewport gets a new snapshot.
//!
//! The runtime of the view server owns the links. It gives the hub the events of the control
//! link ([`Hub::control`]), the messages of the row links ([`Hub::rows`]), and the requests of
//! the clients ([`Hub::client`]). Then it sends the [`Output`]s of the hub.
//!
//! # Example
//!
//! ```
//! use diff_table::link::{ControlEvent, ControlRequest, Generation, SessionId};
//! use diff_table::plan::{Plan, source};
//! use diff_table::view::{ClientEvent, ClientRequest, Hub, Output};
//!
//! let mut hub = Hub::new();
//! hub.connect(1);
//! hub.control(ControlEvent::Opened {
//!     session: SessionId::new(0),
//!     generation: Generation::new(0),
//!     groups: Vec::new(),
//! });
//! hub.client(1, ClientRequest::Define {
//!     request: 7,
//!     plan: Plan::new("orders", source("orders")),
//!     name: None,
//! });
//! let outputs = hub.take_outputs();
//! assert!(matches!(outputs[1], Output::Client(1, ClientEvent::Status { live: true })));
//! // The hub asks the coordinator for the node.
//! assert!(matches!(outputs[2], Output::Control(ControlRequest::Define { .. })));
//! ```

pub mod arrow;
mod client;
mod hub;
mod store;

pub use client::{
    CatalogNode, Change, ClientEvent, ClientId, ClientRequest, Keys, NodeId, Rows, ViewportId,
    ViewportUpdate,
};
pub use hub::{Hub, Output};

// C-SEND-SYNC: a runtime moves the hub to its own thread or task, and sends rows to clients
// from other threads.
const _: () = {
    const fn send<T: Send>() {}
    const fn send_sync<T: Send + Sync>() {}
    send::<Hub>();
    send_sync::<Rows>();
    send_sync::<Keys>();
};
