//! The cluster link, between a worker group and the coordinator.
//!
//! The worker group sends [`FromGroup`] messages, and the coordinator sends [`ToGroup`]
//! messages. The first message of the worker group joins the cluster.

use std::sync::Arc;
use std::time::Duration;

use crate::data::{DictionaryId, Schema};
use crate::plan::{BindingId, BindingValues, Plan};
use serde::{Deserialize, Serialize};

use crate::link::control::NodeSchema;
use crate::link::ids::{ExportId, Generation, GroupId, NodeId, RequestId, SessionId, Time};

/// A message from a worker group to the coordinator.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum FromGroup {
    /// Joins the cluster. It is the first message on the link.
    Join(Member),
    /// A report of a worker. Only the worker group of timely worker 0 sends reports.
    Report(Report),
    /// Asks for the ID of a string in a dictionary. The coordinator gives a new ID to a string
    /// that it has not seen.
    Intern {
        /// The number of the request.
        request: RequestId,
        /// The dictionary.
        dictionary: DictionaryId,
        /// The string.
        text: Arc<[u8]>,
    },
    /// Asks for the string of an ID in a dictionary.
    Lookup {
        /// The number of the request.
        request: RequestId,
        /// The dictionary.
        dictionary: DictionaryId,
        /// The ID.
        id: u32,
    },
    /// The workers of a generation stopped before the coordinator stopped them, because they
    /// lost a connection to another worker group. The coordinator ends the generation and
    /// starts a new one.
    Ended {
        /// The generation.
        generation: Generation,
        /// Why the workers stopped.
        reason: String,
    },
}

/// What a worker group tells the coordinator when it joins.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    /// The index of the worker group.
    pub group: GroupId,
    /// The number of timely workers in the worker group.
    pub workers: usize,
    /// The address where the other worker groups reach its timely workers.
    pub timely_address: String,
    /// The address where view servers open row links to it.
    pub row_address: String,
    /// The base nodes that the worker group builds when a generation starts, in order, with
    /// their names and schemas: its source nodes and its built-in dataflows. Base node `i` is
    /// node `i`. Every worker group must build the same base nodes, so the coordinator refuses
    /// a worker group whose base nodes differ from its own.
    pub base: Vec<(String, Schema)>,
}

/// A message from the coordinator to a worker group.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ToGroup {
    /// Starts a generation: one timely computation of all the worker groups.
    Start {
        /// The generation.
        generation: Generation,
        /// Every worker group of the generation, in the order of their IDs.
        members: Vec<Member>,
        /// The time between two ticks.
        tick: Duration,
    },
    /// Ends a generation. The worker group stops its workers.
    Stop {
        /// The generation.
        generation: Generation,
    },
    /// A command, to the worker group of timely worker 0 only. The numbers start at 0 in each
    /// generation, and they have no gaps.
    Command {
        /// The number of the command.
        seq: u64,
        /// The command.
        command: Command,
    },
    /// The answer to an intern request.
    Interned {
        /// The number of the request.
        request: RequestId,
        /// The ID, or why the dictionary has no ID for the string.
        result: Result<u32, String>,
    },
    /// The answer to a lookup request.
    LookedUp {
        /// The number of the request.
        request: RequestId,
        /// The string, if the ID exists.
        text: Option<Arc<[u8]>>,
    },
}

/// A command from the coordinator. Every worker applies every command, in the order of their
/// numbers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Command {
    /// Builds a view node from a plan.
    Build {
        /// The new node.
        node: NodeId,
        /// The plan of the node.
        plan: Arc<Plan>,
        /// The node of each source name of the plan. A worker finds the types of the inputs
        /// from these nodes, so the command carries no catalog.
        inputs: Vec<(String, NodeId)>,
    },
    /// Builds an export, which sends the rows of a node to a compute session.
    Export {
        /// The new export.
        export: ExportId,
        /// The node whose rows the export sends.
        node: NodeId,
        /// The session that gets the rows.
        session: SessionId,
        /// The rows that the export sends.
        scope: ExportScope,
    },
    /// Adds and removes bindings of a node with parameters.
    Bind {
        /// The node.
        node: NodeId,
        /// Each binding with its values, and +1 to add it or -1 to remove it.
        updates: Vec<(BindingId, BindingValues, i64)>,
    },
    /// Drops a node or an export.
    Drop(Dataflow),
    /// Ends a compute session. The worker groups drop its row links and their outboxes.
    EndSession {
        /// The session.
        session: SessionId,
    },
}

/// The rows that an export sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ExportScope {
    /// All the rows of the node.
    All,
    /// Only the rows of the bindings of the export's session.
    Bindings,
}

/// A dataflow that a worker builds for a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Dataflow {
    /// A view node.
    Node(NodeId),
    /// An export.
    Export(ExportId),
}

/// A report from a worker to the coordinator.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Report {
    /// A worker built a node, or could not.
    NodeBuilt {
        /// The node.
        node: NodeId,
        /// The index of the worker.
        worker: usize,
        /// The output of the node, or why the worker could not build it.
        result: Result<NodeSchema, String>,
    },
    /// A worker built an export, or could not.
    ExportBuilt {
        /// The export.
        export: ExportId,
        /// The index of the worker.
        worker: usize,
        /// Why the worker could not build the export, if it could not.
        result: Result<(), String>,
    },
    /// Worker 0 applied binding changes at a time.
    Bound {
        /// The node.
        node: NodeId,
        /// The bindings that it added.
        bindings: Vec<BindingId>,
        /// The time of the tick that applied them.
        time: Time,
    },
    /// The logic of a node panicked on a worker, so the node gives wrong rows there. The
    /// coordinator drops the node on all the workers.
    Failed {
        /// The node.
        node: NodeId,
        /// The index of the worker.
        worker: usize,
        /// The message of the panic.
        reason: String,
    },
    /// What each node cost on a worker in one tick.
    Measured {
        /// The index of the worker.
        worker: usize,
        /// The cost of each node.
        nodes: Vec<(NodeId, Measure)>,
    },
    /// All the dataflows of a worker passed a time.
    Done {
        /// The index of the worker.
        worker: usize,
        /// The time of the tick.
        time: Time,
    },
}

/// What one node cost on one worker.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Measure {
    /// The time that the worker spent in the dataflow of the node in one tick.
    pub busy: Duration,
    /// The number of records in the arrangements of the node on the worker.
    pub records: i64,
}
