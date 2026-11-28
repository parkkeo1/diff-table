//! The control link, between a view server and the coordinator.
//!
//! The view server sends [`ControlRequest`]s, and the coordinator sends [`ControlEvent`]s. The
//! first request opens the compute session, and the first event answers it.

use crate::data::Schema;
use crate::plan::{BindingId, BindingValues, ParamDef, Plan};
use serde::{Deserialize, Serialize};

use crate::link::ids::{ExportId, Generation, GroupId, NodeId, RequestId, SessionId, Time};

/// A request from a view server to the coordinator.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ControlRequest {
    /// Opens the compute session. It is the first request on the link.
    Open {
        /// A name of the view server, for logs and metrics.
        view_server: String,
    },
    /// Lists the catalog: the base nodes and the published nodes.
    List {
        /// The number of the request, for the answer.
        request: RequestId,
    },
    /// Defines a node from a plan, or finds the node with an equal plan key. With a name, the
    /// coordinator publishes the node under that name.
    Define {
        /// The number of the request, for the answer.
        request: RequestId,
        /// The plan.
        plan: Plan,
        /// The name to publish the node under, if any.
        name: Option<String>,
    },
    /// The view server does not use the node any more.
    Release {
        /// The node.
        node: NodeId,
    },
    /// Sends the rows of the node on the row links: a snapshot, then the changes of each tick.
    /// A session can subscribe to a node once at a time.
    Subscribe {
        /// The node.
        node: NodeId,
        /// The view server's ID for the subscription, below 2^32. It must be new in the
        /// session, so that the rows of an old subscription do not mix with the new rows.
        export: ExportId,
    },
    /// Stops the rows of the node.
    Unsubscribe {
        /// The node.
        node: NodeId,
    },
    /// Adds a binding to a node with parameters.
    Bind {
        /// The node.
        node: NodeId,
        /// The binding. The view server gives its IDs.
        binding: BindingId,
        /// The parameter values of the binding.
        values: BindingValues,
    },
    /// Removes a binding.
    Unbind {
        /// The node.
        node: NodeId,
        /// The binding.
        binding: BindingId,
    },
}

/// An event from the coordinator to a view server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ControlEvent {
    /// The compute session is open. It is the first event on the link.
    Opened {
        /// The session.
        session: SessionId,
        /// The current generation of the cluster.
        generation: Generation,
        /// The row address of each worker group, in the order of their IDs.
        groups: Vec<GroupAddress>,
    },
    /// The answer to a list request.
    Catalog {
        /// The number of the request.
        request: RequestId,
        /// The base nodes and the published nodes, in the order of their names.
        nodes: Vec<PublishedNode>,
    },
    /// The answer to a define request.
    Defined {
        /// The number of the request.
        request: RequestId,
        /// The node.
        node: NodeId,
        /// The output of the node.
        schema: NodeSchema,
    },
    /// The coordinator rejected a define request.
    Rejected {
        /// The number of the request.
        request: RequestId,
        /// Why, as text.
        reason: String,
    },
    /// A node failed, and the coordinator dropped it. Its rows do not change any more.
    Failed {
        /// The node.
        node: NodeId,
        /// Why, as text.
        reason: String,
    },
    /// A request with no number failed, such as a subscribe request for a node that does not
    /// run.
    Error {
        /// Why, as text.
        reason: String,
    },
    /// The rows of a binding are in its node from a time on.
    Bound {
        /// The node.
        node: NodeId,
        /// The binding.
        binding: BindingId,
        /// The first time that has the rows of the binding.
        time: Time,
    },
}

/// A node of the catalog.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublishedNode {
    /// The name of the node.
    pub name: String,
    /// The node.
    pub node: NodeId,
    /// The output of the node.
    pub schema: NodeSchema,
}

/// Where a view server reaches a worker group for its row link.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupAddress {
    /// The worker group.
    pub group: GroupId,
    /// The address, in the form that the transport of the row links reads.
    pub address: String,
}

/// The output of a node: its columns, and how to read its keys.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeSchema {
    /// The columns of the rows, with their encodings.
    pub columns: Schema,
    /// True if each key starts with the 8-byte binding ID, so each binding has its own rows.
    pub bound: bool,
    /// True if the keys are sort keys, so the order of the keys is the order of the rows.
    pub ordered: bool,
    /// The parameters of the plan of the node, in order.
    pub params: Vec<ParamDef>,
}
