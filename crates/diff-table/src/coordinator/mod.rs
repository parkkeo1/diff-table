//! The coordinator of a diff-table cluster.
//!
//! A cluster has one coordinator. It owns the catalog of the cluster, and it decides which
//! nodes run. It never handles rows, because workers send rows to view servers on their own
//! row links. The coordinator has these jobs:
//!
//! - **Generations.** Worker groups join the coordinator. When all of them have joined, the
//!   coordinator starts a generation: one timely computation of all the worker groups. When a
//!   worker group leaves, the generation ends, and every compute session ends with it.
//! - **Plans.** A view server defines a node from a plan. The coordinator checks the plan, and
//!   it finds the running node with an equal plan key, or it tells the workers to build a new
//!   one. It counts the holders of each node, and it drops a node that nobody uses.
//! - **Sessions.** It gives each compute session its rows through exports, and it gives each
//!   binding of a session an ID that is unique in the cluster.
//! - **Failures and measures.** It drops a view node that fails, with every node that reads
//!   it. It adds up the measures of each node over all the workers.
//! - **Dictionaries.** It gives the ID of each string in each dictionary, so that the same
//!   string has the same ID in every process.
//!
//! The [`Coordinator`] is a state machine with no I/O, no threads, and no clock. Its methods
//! take the messages of the control links and the cluster links, and it collects the messages
//! that it wants to send as [`Output`]s. The runtime of the coordinator sends them. So tests
//! can drive the coordinator one message at a time.
//!
//! # Example
//!
//! A cluster of one worker group, and a view server that opens a session:
//!
//! ```
//! use std::time::Duration;
//!
//! use diff_table::coordinator::{Coordinator, CoordinatorConfig, Output};
//! use diff_table::link::{ControlEvent, GroupId, Member, ToGroup};
//!
//! let mut coordinator = Coordinator::new(CoordinatorConfig {
//!     groups: 1,
//!     tick: Duration::from_millis(100),
//!     base: Vec::new(),
//! })?;
//! let session = coordinator.open("view-server-1".into());
//! coordinator.join(Member {
//!     group: GroupId::new(0),
//!     workers: 4,
//!     timely_address: "10.0.0.1:2101".into(),
//!     row_address: "10.0.0.1:2102".into(),
//!     base: Vec::new(),
//! })?;
//! let outputs = coordinator.take_outputs();
//! // The worker group starts the first generation, and the session opens.
//! assert!(matches!(outputs[0], Output::Group(_, ToGroup::Start { .. })));
//! assert!(matches!(
//!     &outputs[1],
//!     Output::Session(s, ControlEvent::Opened { .. }) if *s == session
//! ));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::collections::BTreeMap;
use std::time::Duration;

use crate::data::{Dictionaries, Dictionary, Schema};
use crate::link::{
    Command, ControlEvent, ControlRequest, Dataflow, ExportId, ExportScope, FromGroup, Generation,
    GroupAddress, GroupId, Measure, Member, NodeId, NodeSchema, PublishedNode, Report, RequestId,
    SessionId, Time, ToGroup,
};
use crate::plan::{BindingId, BindingValues, Catalog, Checker, Plan, PlanKey, Table};
use rustc_hash::{FxHashMap, FxHashSet};

#[cfg(test)]
mod tests;

/// The settings of a coordinator.
#[derive(Debug, Clone)]
pub struct CoordinatorConfig {
    /// The number of worker groups in a generation. A generation starts when this many worker
    /// groups have joined, with the IDs `0..groups`.
    pub groups: usize,
    /// The time between two ticks of the cluster.
    pub tick: Duration,
    /// The base nodes of the cluster, in order, with their names and schemas: the source
    /// nodes and the built-in dataflows. Base node `i` is node `i`, and every worker group
    /// must build these base nodes.
    pub base: Vec<(String, Schema)>,
}

/// Why a configuration is not valid.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// A cluster needs at least one worker group.
    #[error("the cluster has no worker groups")]
    NoGroups,
    /// Two base nodes have the same name.
    #[error("two base nodes have the name {0:?}")]
    Duplicate(String),
}

/// Why the coordinator refused a worker group that joined.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum JoinError {
    /// The ID of the worker group is not below the number of worker groups.
    #[error("worker group {group} is not in a cluster of {groups} worker groups")]
    OutOfRange {
        /// The ID of the worker group.
        group: GroupId,
        /// The number of worker groups.
        groups: usize,
    },
    /// A worker group with the same ID is already in the cluster.
    #[error("worker group {0} is already in the cluster")]
    Duplicate(GroupId),
    /// The worker group builds other base nodes than the cluster has.
    #[error("worker group {0} builds base nodes that are different from those of the cluster")]
    Base(GroupId),
    /// The worker group has no timely workers.
    #[error("worker group {0} has no workers")]
    NoWorkers(GroupId),
    /// The worker group has another number of workers than the groups that joined before.
    /// Timely needs the same number of workers in each process.
    #[error(
        "worker group {group} has {workers} workers, but the cluster has {expected} in each group"
    )]
    Workers {
        /// The ID of the worker group.
        group: GroupId,
        /// Its number of workers.
        workers: usize,
        /// The number of workers of the other groups.
        expected: usize,
    },
}

/// A message that the coordinator wants to send.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Output {
    /// An event for a compute session, on its control link.
    Session(SessionId, ControlEvent),
    /// The coordinator ended a compute session. The runtime closes its control link, with the
    /// reason.
    EndSession(SessionId, String),
    /// A message for a worker group, on its cluster link.
    Group(GroupId, ToGroup),
}

/// What a view node costs on all the workers.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct NodeMeasure {
    /// The node.
    pub node: NodeId,
    /// The published name of the node, if it has one.
    pub name: Option<String>,
    /// The busy time of the node in the last tick, added over all the workers.
    pub busy: Duration,
    /// The busy time of the node in the last tick on its busiest worker.
    pub busiest: Duration,
    /// The busy time of the node on all the workers since the node started.
    pub busy_total: Duration,
    /// The records in the arrangements of the node on all the workers.
    pub records: i64,
}

/// The bits of a cluster binding ID or export ID that hold the view server's own ID. The
/// session is in the bits above them.
const LOCAL_BITS: u32 = 32;

/// Returns the cluster ID of the view server's ID `local` in `session`.
fn cluster_id(session: SessionId, local: u64) -> u64 {
    u64::from(session.get()) << LOCAL_BITS | local
}

/// Returns the cluster ID of the binding `local` of `session`.
fn cluster_binding(session: SessionId, local: BindingId) -> BindingId {
    BindingId::new(cluster_id(session, local.get()))
}

/// Returns the session and the binding ID of its view server of a cluster binding ID.
fn split_binding(id: BindingId) -> (SessionId, BindingId) {
    let session = u32::try_from(id.get() >> LOCAL_BITS).expect("the high bits fit in u32");
    let local = id.get() & ((1 << LOCAL_BITS) - 1);
    (SessionId::new(session), BindingId::new(local))
}

/// A node of the running generation.
#[derive(Debug)]
struct Node {
    /// The plan key. A source has none.
    key: Option<PlanKey>,
    name: Option<String>,
    /// The output of the node, when a worker has built it.
    schema: Option<NodeSchema>,
    inputs: Vec<NodeId>,
    /// The sessions that hold the node.
    holders: FxHashSet<SessionId>,
    /// The nodes that read this node.
    dependents: usize,
    /// A source or a published node. It stays when nobody uses it.
    pinned: bool,
    /// The define requests that wait for the schema.
    waiting: Vec<(SessionId, RequestId)>,
    /// The last measure of each worker.
    measures: Vec<Measure>,
    busy_total: Duration,
}

impl Node {
    fn new(key: Option<PlanKey>, inputs: Vec<NodeId>, workers: usize) -> Self {
        Self {
            key,
            name: None,
            schema: None,
            inputs,
            holders: FxHashSet::default(),
            dependents: 0,
            pinned: false,
            waiting: Vec::new(),
            measures: vec![Measure::default(); workers],
            busy_total: Duration::ZERO,
        }
    }
}

/// A compute session.
#[derive(Debug)]
struct Session {
    /// The name of the view server, for logs.
    view_server: String,
    /// True when the session has its `Opened` event. A session that opens between two
    /// generations waits for the next one.
    opened: bool,
    exports: FxHashMap<NodeId, ExportId>,
    /// The bindings of the session, by node and the binding ID of the view server.
    bindings: FxHashMap<(NodeId, BindingId), BindingValues>,
}

/// An export of the rows of one node to one session.
#[derive(Debug, Clone, Copy)]
struct Export {
    session: SessionId,
    node: NodeId,
}

/// The coordinator of a cluster (see the [crate docs](crate)).
#[derive(Debug)]
pub struct Coordinator {
    config: CoordinatorConfig,
    /// The catalog of the base nodes alone, which each generation starts with.
    base: Catalog,
    dictionaries: Dictionaries,
    members: BTreeMap<GroupId, Member>,
    /// The running generation, if any.
    generation: Option<Generation>,
    next_generation: u64,
    /// The number of timely workers in the running generation.
    workers: usize,
    next_command: u64,
    /// The base nodes and the published nodes of the running generation.
    catalog: Catalog,
    names: FxHashMap<String, NodeId>,
    by_key: FxHashMap<PlanKey, NodeId>,
    nodes: FxHashMap<NodeId, Node>,
    next_node: u64,
    exports: FxHashMap<ExportId, Export>,
    sessions: BTreeMap<SessionId, Session>,
    next_session: u32,
    /// The time that each worker passed in this generation.
    done: Vec<Time>,
    outputs: Vec<Output>,
}

impl Coordinator {
    /// Creates a coordinator with no worker groups and no sessions.
    ///
    /// # Errors
    ///
    /// Returns an error if the cluster has no worker groups, or if two base nodes have the
    /// same name.
    pub fn new(config: CoordinatorConfig) -> Result<Self, ConfigError> {
        if config.groups == 0 {
            return Err(ConfigError::NoGroups);
        }
        let mut base = Catalog::new();
        let mut names = FxHashSet::default();
        let dictionaries = Dictionaries::new();
        for (name, schema) in &config.base {
            if !names.insert(name.as_str()) {
                return Err(ConfigError::Duplicate(name.clone()));
            }
            base.add(
                name.clone(),
                schema.columns().iter().map(|c| c.field.clone()).collect(),
            );
            for column in schema.columns() {
                for id in column.encoding.dictionaries() {
                    dictionaries.get_or_insert_with(id, || Dictionary::new(id));
                }
            }
        }
        Ok(Self {
            catalog: base.clone(),
            base,
            config,
            dictionaries,
            members: BTreeMap::new(),
            generation: None,
            next_generation: 0,
            workers: 0,
            next_command: 0,
            names: FxHashMap::default(),
            by_key: FxHashMap::default(),
            nodes: FxHashMap::default(),
            next_node: 0,
            exports: FxHashMap::default(),
            sessions: BTreeMap::new(),
            next_session: 0,
            done: Vec::new(),
            outputs: Vec::new(),
        })
    }

    /// Returns the messages that the coordinator wants to send, in order, since the last call.
    pub fn take_outputs(&mut self) -> Vec<Output> {
        std::mem::take(&mut self.outputs)
    }

    /// Returns the running generation, if any.
    #[must_use]
    pub fn generation(&self) -> Option<Generation> {
        self.generation
    }

    /// Returns the first time that some worker of the running generation has not passed.
    #[must_use]
    pub fn time(&self) -> Time {
        self.done.iter().copied().min().unwrap_or(0)
    }

    /// Returns the measures of each node, base nodes included, in the order of the nodes.
    #[must_use]
    pub fn measures(&self) -> Vec<NodeMeasure> {
        let mut out: Vec<NodeMeasure> = self
            .nodes
            .iter()
            .map(|(id, n)| NodeMeasure {
                node: *id,
                name: n.name.clone(),
                busy: n.measures.iter().map(|m| m.busy).sum(),
                busiest: n.measures.iter().map(|m| m.busy).max().unwrap_or_default(),
                busy_total: n.busy_total,
                records: n.measures.iter().map(|m| m.records).sum(),
            })
            .collect();
        out.sort_by_key(|m| m.node);
        out
    }

    // The cluster links.

    /// Adds a worker group, from the first message on its cluster link. When every worker
    /// group has joined, a generation starts.
    ///
    /// # Errors
    ///
    /// Returns an error if the worker group does not fit in the cluster. The runtime closes
    /// its cluster link.
    pub fn join(&mut self, member: Member) -> Result<(), JoinError> {
        let group = member.group;
        let in_range = usize::try_from(group.get()).is_ok_and(|g| g < self.config.groups);
        if !in_range {
            return Err(JoinError::OutOfRange {
                group,
                groups: self.config.groups,
            });
        }
        if self.members.contains_key(&group) {
            return Err(JoinError::Duplicate(group));
        }
        if member.base != self.config.base {
            return Err(JoinError::Base(group));
        }
        if member.workers == 0 {
            return Err(JoinError::NoWorkers(group));
        }
        if let Some(other) = self.members.values().next()
            && other.workers != member.workers
        {
            return Err(JoinError::Workers {
                group,
                workers: member.workers,
                expected: other.workers,
            });
        }
        self.members.insert(group, member);
        if self.members.len() == self.config.groups {
            self.start();
        }
        Ok(())
    }

    /// Removes a worker group whose cluster link broke. The running generation ends.
    pub fn leave(&mut self, group: GroupId) {
        if self.members.remove(&group).is_some() && self.generation.is_some() {
            self.end_generation(&format!("worker group {group} left the cluster"));
        }
    }

    /// Applies a message of a worker group after its first one.
    pub fn from_group(&mut self, group: GroupId, message: FromGroup) {
        match message {
            // The first message joins, and the runtime gives it to `join`.
            FromGroup::Join(_) => {}
            FromGroup::Report(report) => {
                // Only the worker group of timely worker 0 reports.
                if group == GroupId::new(0) && self.generation.is_some() {
                    self.report(report);
                }
            }
            FromGroup::Intern {
                request,
                dictionary,
                text,
            } => {
                let result = match self.dictionaries.get(dictionary) {
                    Some(d) => d.intern(&text).map_err(|e| e.to_string()),
                    None => Err(format!("the cluster has no dictionary {dictionary}")),
                };
                self.send_group(group, ToGroup::Interned { request, result });
            }
            FromGroup::Lookup {
                request,
                dictionary,
                id,
            } => {
                let text = self.dictionaries.get(dictionary).and_then(|d| d.known(id));
                self.send_group(group, ToGroup::LookedUp { request, text });
            }
            FromGroup::Ended { generation, reason } => {
                if self.generation == Some(generation) {
                    self.end_generation(&format!(
                        "the workers of worker group {group} stopped: {reason}"
                    ));
                    if self.members.len() == self.config.groups {
                        self.start();
                    }
                }
            }
        }
    }

    /// Starts a generation with the worker groups that have joined.
    fn start(&mut self) {
        let generation = Generation::new(self.next_generation);
        self.next_generation += 1;
        self.generation = Some(generation);
        self.workers = self.members.values().map(|m| m.workers).sum();
        self.next_command = 0;
        self.done = vec![0; self.workers];
        self.reset_graph();
        let members: Vec<Member> = self.members.values().cloned().collect();
        for &group in self.members.keys() {
            self.outputs.push(Output::Group(
                group,
                ToGroup::Start {
                    generation,
                    members: members.clone(),
                    tick: self.config.tick,
                },
            ));
        }
        let waiting: Vec<SessionId> = self.sessions.keys().copied().collect();
        for session in waiting {
            self.send_opened(session);
        }
    }

    /// Ends the running generation. The worker groups stop their workers, and every session
    /// ends.
    fn end_generation(&mut self, reason: &str) {
        let Some(generation) = self.generation.take() else {
            return;
        };
        for &group in self.members.keys() {
            self.outputs
                .push(Output::Group(group, ToGroup::Stop { generation }));
        }
        for session in std::mem::take(&mut self.sessions).into_keys() {
            self.outputs
                .push(Output::EndSession(session, reason.to_string()));
        }
        self.reset_graph();
    }

    /// Forgets every node and export, and adds the base nodes again.
    fn reset_graph(&mut self) {
        self.catalog = self.base.clone();
        self.names.clear();
        self.by_key.clear();
        self.nodes.clear();
        self.exports.clear();
        for (i, (name, schema)) in self.config.base.iter().enumerate() {
            let id = NodeId::new(u64::try_from(i).expect("the base nodes fit in u64"));
            let mut node = Node::new(None, Vec::new(), self.workers);
            node.name = Some(name.clone());
            node.pinned = true;
            node.schema = Some(NodeSchema {
                columns: schema.clone(),
                bound: false,
                ordered: false,
                params: Vec::new(),
            });
            self.names.insert(name.clone(), id);
            self.nodes.insert(id, node);
        }
        self.next_node = u64::try_from(self.config.base.len()).expect("the base nodes fit in u64");
    }

    // The control links.

    /// Opens a compute session for the view server `view_server`. The session gets its
    /// `Opened` event when a generation runs.
    pub fn open(&mut self, view_server: String) -> SessionId {
        let mut id = SessionId::new(self.next_session);
        while self.sessions.contains_key(&id) {
            id = SessionId::new(id.get().wrapping_add(1));
        }
        self.next_session = id.get().wrapping_add(1);
        tracing::info!(session = %id, %view_server, "a compute session opens");
        self.sessions.insert(
            id,
            Session {
                view_server,
                opened: false,
                exports: FxHashMap::default(),
                bindings: FxHashMap::default(),
            },
        );
        if self.generation.is_some() {
            self.send_opened(id);
        }
        id
    }

    fn send_opened(&mut self, session: SessionId) {
        let (Some(generation), Some(s)) = (self.generation, self.sessions.get_mut(&session)) else {
            return;
        };
        s.opened = true;
        let groups = self
            .members
            .values()
            .map(|m| GroupAddress {
                group: m.group,
                address: m.row_address.clone(),
            })
            .collect();
        self.outputs.push(Output::Session(
            session,
            ControlEvent::Opened {
                session,
                generation,
                groups,
            },
        ));
    }

    /// Closes a compute session whose control link broke, or that its view server closed. The
    /// coordinator removes its bindings and exports, and it releases its nodes.
    pub fn close(&mut self, session: SessionId) {
        let Some(s) = self.sessions.remove(&session) else {
            return;
        };
        tracing::info!(%session, view_server = %s.view_server, "a compute session closes");
        if !s.opened {
            return;
        }
        for (_, export) in s.exports {
            self.exports.remove(&export);
            self.broadcast(Command::Drop(Dataflow::Export(export)));
        }
        for ((node, binding), values) in s.bindings {
            let id = cluster_binding(session, binding);
            self.broadcast(Command::Bind {
                node,
                updates: vec![(id, values, -1)],
            });
        }
        let held: Vec<NodeId> = self
            .nodes
            .iter()
            .filter(|(_, n)| n.holders.contains(&session))
            .map(|(id, _)| *id)
            .collect();
        for node in held {
            if let Some(n) = self.nodes.get_mut(&node) {
                n.holders.remove(&session);
            }
            self.drop_if_unused(node);
        }
        self.broadcast(Command::EndSession { session });
    }

    /// Applies a request of a compute session.
    pub fn request(&mut self, session: SessionId, request: ControlRequest) {
        match self.sessions.get(&session) {
            None => return,
            Some(s) if !s.opened => {
                return self.error(session, "the session is not open yet".to_string());
            }
            Some(_) => {}
        }
        match request {
            // The first request opens the session, and the runtime gives it to `open`.
            ControlRequest::Open { .. } => {}
            ControlRequest::Define {
                request,
                plan,
                name,
            } => self.define(session, request, plan, name),
            ControlRequest::Release { node } => self.release(session, node),
            ControlRequest::List { request } => self.list(session, request),
            ControlRequest::Subscribe { node, export } => self.subscribe(session, node, export),
            ControlRequest::Unsubscribe { node } => self.unsubscribe(session, node),
            ControlRequest::Bind {
                node,
                binding,
                values,
            } => self.bind(session, node, binding, Some(values)),
            ControlRequest::Unbind { node, binding } => self.bind(session, node, binding, None),
        }
    }

    fn define(&mut self, session: SessionId, request: RequestId, plan: Plan, name: Option<String>) {
        let reject = |c: &mut Self, reason: String| {
            c.send(session, ControlEvent::Rejected { request, reason });
        };
        let checked = Checker::new(&plan, &self.catalog).and_then(|c| c.table(&plan.root));
        let ty = match checked {
            Ok(ty) => ty,
            Err(e) => return reject(self, e.to_string()),
        };
        // A plan that only reads a node by its name is that node. So a view server finds a
        // source or a published node, also one with parameters, as it finds any other node.
        if let Table::Source { name: read } = &plan.root
            && plan.params.is_empty()
        {
            let node = self.names[read];
            if name.is_some() && name != self.nodes[&node].name {
                return reject(
                    self,
                    format!(
                        "the plan only reads {read:?}, so it cannot publish it under another name"
                    ),
                );
            }
            return self.hold(session, request, node);
        }
        let mut names = Vec::new();
        source_names(&plan.root, &mut names);
        let mut inputs = Vec::with_capacity(names.len());
        for name in names {
            let id = self.names[&name];
            if self.nodes[&id].schema.as_ref().is_some_and(|s| s.bound) {
                return reject(
                    self,
                    format!("the node {name:?} has parameters, so a plan cannot read it"),
                );
            }
            inputs.push((name, id));
        }
        let key = plan.key();
        let existing = self.by_key.get(&key).copied();
        // Check the name before the coordinator builds anything, so that a rejected request
        // leaves nothing behind.
        if let Some(name) = &name {
            if let Some(old) = existing
                .and_then(|id| self.nodes[&id].name.as_ref())
                .filter(|old| *old != name)
            {
                return reject(self, format!("this plan is published as {old:?}"));
            }
            if self
                .names
                .get(name)
                .is_some_and(|&other| Some(other) != existing)
            {
                return reject(self, format!("the name {name:?} is in use"));
            }
        }
        let node = match existing {
            Some(id) => id,
            None => {
                let id = NodeId::new(self.next_node);
                self.next_node += 1;
                for (_, input) in &inputs {
                    self.nodes
                        .get_mut(input)
                        .expect("the inputs run")
                        .dependents += 1;
                }
                let node = Node::new(
                    Some(key.clone()),
                    inputs.iter().map(|(_, id)| *id).collect(),
                    self.workers,
                );
                self.nodes.insert(id, node);
                self.by_key.insert(key, id);
                self.broadcast(Command::Build {
                    node: id,
                    plan: std::sync::Arc::new(plan),
                    inputs,
                });
                id
            }
        };
        if let Some(name) = name
            && !self.names.contains_key(&name)
        {
            self.catalog.add(name.clone(), ty.fields);
            self.names.insert(name.clone(), node);
            let n = self.nodes.get_mut(&node).expect("the node runs");
            n.name = Some(name);
            n.pinned = true;
        }
        self.hold(session, request, node);
    }

    /// Adds `session` to the holders of `node`, and answers its define request when the node
    /// has its schema.
    fn hold(&mut self, session: SessionId, request: RequestId, node: NodeId) {
        let n = self.nodes.get_mut(&node).expect("the node runs");
        n.holders.insert(session);
        match n.schema.clone() {
            Some(schema) => self.send(
                session,
                ControlEvent::Defined {
                    request,
                    node,
                    schema,
                },
            ),
            None => n.waiting.push((session, request)),
        }
    }

    /// Ends the hold of `session` on `node`, and its subscription to it.
    fn release(&mut self, session: SessionId, node: NodeId) {
        self.unsubscribe(session, node);
        let removed: Vec<(NodeId, BindingId)> = self
            .sessions
            .get(&session)
            .map(|s| {
                s.bindings
                    .keys()
                    .filter(|(n, _)| *n == node)
                    .copied()
                    .collect()
            })
            .unwrap_or_default();
        for (_, binding) in removed {
            self.bind(session, node, binding, None);
        }
        if let Some(n) = self.nodes.get_mut(&node) {
            n.holders.remove(&session);
        }
        self.drop_if_unused(node);
    }

    fn drop_if_unused(&mut self, node: NodeId) {
        let Some(n) = self.nodes.get(&node) else {
            return;
        };
        if n.pinned || n.dependents > 0 || !n.holders.is_empty() {
            return;
        }
        let n = self.nodes.remove(&node).expect("the node runs");
        if let Some(key) = &n.key {
            self.by_key.remove(key);
        }
        self.broadcast(Command::Drop(Dataflow::Node(node)));
        for input in n.inputs {
            if let Some(i) = self.nodes.get_mut(&input) {
                i.dependents -= 1;
            }
            self.drop_if_unused(input);
        }
    }

    /// Answers with the source nodes and the built published nodes, in the order of their
    /// names.
    fn list(&mut self, session: SessionId, request: RequestId) {
        let mut nodes: Vec<PublishedNode> = self
            .names
            .iter()
            .filter_map(|(name, id)| {
                Some(PublishedNode {
                    name: name.clone(),
                    node: *id,
                    schema: self.nodes.get(id)?.schema.clone()?,
                })
            })
            .collect();
        nodes.sort_by(|a, b| a.name.cmp(&b.name));
        self.send(session, ControlEvent::Catalog { request, nodes });
    }

    /// Subscribes `session` to `node`, with the view server's ID `local` for the export.
    fn subscribe(&mut self, session: SessionId, node: NodeId, local: ExportId) {
        if local.get() >> LOCAL_BITS != 0 {
            return self.error(
                session,
                format!("the export ID {local} is not below 2^{LOCAL_BITS}"),
            );
        }
        let export = ExportId::new(cluster_id(session, local.get()));
        let Some(n) = self.nodes.get_mut(&node) else {
            return self.error(session, format!("the node {node} does not run"));
        };
        let Some(schema) = &n.schema else {
            return self.error(session, format!("the node {node} is not built yet"));
        };
        let scope = if schema.bound {
            ExportScope::Bindings
        } else {
            ExportScope::All
        };
        let s = self.sessions.get(&session).expect("the session is open");
        if s.exports.contains_key(&node) {
            return self.error(
                session,
                format!("the session subscribes to the node {node} already"),
            );
        }
        if self.exports.contains_key(&export) {
            return self.error(session, format!("the export ID {local} is in use"));
        }
        n.holders.insert(session);
        self.sessions
            .get_mut(&session)
            .expect("the session is open")
            .exports
            .insert(node, export);
        self.exports.insert(export, Export { session, node });
        self.broadcast(Command::Export {
            export,
            node,
            session,
            scope,
        });
    }

    fn unsubscribe(&mut self, session: SessionId, node: NodeId) {
        if let Some(export) = self
            .sessions
            .get_mut(&session)
            .and_then(|s| s.exports.remove(&node))
        {
            self.exports.remove(&export);
            self.broadcast(Command::Drop(Dataflow::Export(export)));
        }
    }

    /// Adds, changes, or removes (with `values` of `None`) the binding `binding` of `session`
    /// to `node`.
    fn bind(
        &mut self,
        session: SessionId,
        node: NodeId,
        binding: BindingId,
        values: Option<BindingValues>,
    ) {
        if binding.get() >> LOCAL_BITS != 0 {
            return self.error(
                session,
                format!("the binding ID {binding} is not below 2^{LOCAL_BITS}"),
            );
        }
        let Some(n) = self.nodes.get(&node) else {
            return self.error(session, format!("the node {node} does not run"));
        };
        if !n.holders.contains(&session) {
            return self.error(
                session,
                format!("the session must define or subscribe to the node {node} before it binds"),
            );
        }
        match &n.schema {
            None => {
                return self.error(
                    session,
                    format!("the node {node} is not built yet, so it cannot bind"),
                );
            }
            Some(s) if s.params.is_empty() => {
                return self.error(session, format!("the node {node} has no parameters"));
            }
            Some(_) => {}
        }
        let id = cluster_binding(session, binding);
        let s = self
            .sessions
            .get_mut(&session)
            .expect("the session is open");
        let mut updates = Vec::with_capacity(2);
        if let Some(old) = s.bindings.remove(&(node, binding)) {
            updates.push((id, old, -1));
        }
        if let Some(values) = values {
            s.bindings.insert((node, binding), values.clone());
            updates.push((id, values, 1));
        }
        if updates.is_empty() {
            return self.error(session, format!("the binding {binding} does not exist"));
        }
        self.broadcast(Command::Bind { node, updates });
    }

    // Reports.

    fn report(&mut self, report: Report) {
        match report {
            Report::NodeBuilt {
                node,
                worker,
                result,
            } => self.node_built(node, worker, result),
            Report::ExportBuilt {
                export,
                worker: _,
                result,
            } => {
                if let (Err(reason), Some(e)) = (result, self.exports.get(&export).copied()) {
                    // Every worker fails in the same way, so the first report is enough.
                    self.unsubscribe(e.session, e.node);
                    self.error(e.session, reason);
                }
            }
            Report::Bound {
                node,
                bindings,
                time,
            } => {
                for id in bindings {
                    let (session, binding) = split_binding(id);
                    if self.sessions.contains_key(&session) {
                        self.send(
                            session,
                            ControlEvent::Bound {
                                node,
                                binding,
                                time,
                            },
                        );
                    }
                }
            }
            Report::Failed {
                node,
                worker,
                reason,
            } => self.node_failed(node, worker, &reason),
            Report::Measured { worker, nodes } => self.measured(worker, nodes),
            Report::Done { worker, time } => {
                if let Some(d) = self.done.get_mut(worker) {
                    *d = (*d).max(time + 1);
                }
            }
        }
    }

    fn node_built(&mut self, id: NodeId, worker: usize, result: Result<NodeSchema, String>) {
        let Some(n) = self.nodes.get_mut(&id) else {
            return;
        };
        match result {
            Ok(schema) if n.schema.is_none() => {
                n.schema = Some(schema.clone());
                for (session, request) in std::mem::take(&mut n.waiting) {
                    self.send(
                        session,
                        ControlEvent::Defined {
                            request,
                            node: id,
                            schema: schema.clone(),
                        },
                    );
                }
            }
            Ok(_) => {}
            // Every worker fails in the same way and drops its dataflow, so the report of
            // worker 0 is enough.
            Err(reason) if worker == 0 => {
                let mut n = self.nodes.remove(&id).expect("the node runs");
                if let Some(key) = n.key.take() {
                    self.by_key.remove(&key);
                }
                if let Some(name) = n.name.take() {
                    self.names.remove(&name);
                    self.catalog.remove(&name);
                }
                for (session, request) in std::mem::take(&mut n.waiting) {
                    self.send(
                        session,
                        ControlEvent::Rejected {
                            request,
                            reason: reason.clone(),
                        },
                    );
                }
                for input in n.inputs {
                    if let Some(i) = self.nodes.get_mut(&input) {
                        i.dependents -= 1;
                    }
                    self.drop_if_unused(input);
                }
            }
            Err(_) => {}
        }
    }

    /// Drops a node that failed on a worker, and every node that reads it. Each session that
    /// holds one of them gets an event that says why. The other nodes go on.
    fn node_failed(&mut self, node: NodeId, worker: usize, reason: &str) {
        if !self.nodes.contains_key(&node) {
            // Another worker reported it first.
            return;
        }
        let mut doomed = vec![node];
        let mut i = 0;
        while i < doomed.len() {
            let failed = doomed[i];
            let readers: Vec<NodeId> = self
                .nodes
                .iter()
                .filter(|(id, n)| !doomed.contains(id) && n.inputs.contains(&failed))
                .map(|(id, _)| *id)
                .collect();
            doomed.extend(readers);
            i += 1;
        }
        metrics::counter!("diff_table_failed_nodes_total").increment(1);
        let mut inputs = Vec::new();
        // The nodes that read the failed node go first.
        for &id in doomed.iter().rev() {
            let reason = if id == node {
                format!("the view failed on worker {worker}: {reason}")
            } else {
                format!("the view reads the node {node}, which failed: {reason}")
            };
            let mut n = self.nodes.remove(&id).expect("the node runs");
            let mut exports = Vec::new();
            for s in self.sessions.values_mut() {
                s.bindings.retain(|(b, _), _| *b != id);
                exports.extend(s.exports.remove(&id));
            }
            for export in exports {
                self.exports.remove(&export);
                self.broadcast(Command::Drop(Dataflow::Export(export)));
            }
            let mut holders: Vec<SessionId> = n.holders.drain().collect();
            holders.sort();
            for session in holders {
                self.send(
                    session,
                    ControlEvent::Failed {
                        node: id,
                        reason: reason.clone(),
                    },
                );
            }
            for (session, request) in std::mem::take(&mut n.waiting) {
                self.send(
                    session,
                    ControlEvent::Rejected {
                        request,
                        reason: reason.clone(),
                    },
                );
            }
            if let Some(key) = n.key.take() {
                self.by_key.remove(&key);
            }
            if let Some(name) = n.name.take() {
                self.names.remove(&name);
                self.catalog.remove(&name);
            }
            self.broadcast(Command::Drop(Dataflow::Node(id)));
            inputs.extend(n.inputs.into_iter().filter(|i| !doomed.contains(i)));
        }
        for input in inputs {
            if let Some(i) = self.nodes.get_mut(&input) {
                i.dependents -= 1;
            }
            self.drop_if_unused(input);
        }
    }

    /// Keeps the measures of a worker, and adds them to the metrics of each node.
    fn measured(&mut self, worker: usize, nodes: Vec<(NodeId, Measure)>) {
        for (id, m) in nodes {
            let Some(n) = self.nodes.get_mut(&id) else {
                continue;
            };
            let Some(slot) = n.measures.get_mut(worker) else {
                continue;
            };
            *slot = m;
            n.busy_total += m.busy;
            // Only named nodes get metrics. A label for each node ID would make a new series
            // for each view, and the series stay in the registry. `measures` has every node.
            let Some(name) = &n.name else {
                continue;
            };
            metrics::counter!("diff_table_node_busy_microseconds_total", "node" => name.clone())
                .increment(u64::try_from(m.busy.as_micros()).unwrap_or(u64::MAX));
            #[allow(clippy::cast_precision_loss)]
            metrics::gauge!("diff_table_node_records", "node" => name.clone())
                .set(n.measures.iter().map(|m| m.records).sum::<i64>() as f64);
        }
    }

    // Outputs.

    fn send(&mut self, session: SessionId, event: ControlEvent) {
        self.outputs.push(Output::Session(session, event));
    }

    fn error(&mut self, session: SessionId, reason: String) {
        self.send(session, ControlEvent::Error { reason });
    }

    fn send_group(&mut self, group: GroupId, message: ToGroup) {
        self.outputs.push(Output::Group(group, message));
    }

    /// Sends `command` with the next number to the worker group of timely worker 0. The
    /// control dataflow gives it to every worker in the order of the numbers.
    fn broadcast(&mut self, command: Command) {
        let seq = self.next_command;
        self.next_command += 1;
        self.send_group(GroupId::new(0), ToGroup::Command { seq, command });
    }
}

/// Adds the source names of a plan to `out`, each once.
fn source_names(t: &Table, out: &mut Vec<String>) {
    match t {
        Table::Source { name } => {
            if !out.contains(name) {
                out.push(name.clone());
            }
        }
        Table::Filter { input, .. }
        | Table::Select { input, .. }
        | Table::WithColumns { input, .. }
        | Table::Drop { input, .. }
        | Table::Rename { input, .. }
        | Table::GroupBy { input, .. }
        | Table::Sort { input, .. }
        | Table::Slice { input, .. } => source_names(input, out),
        Table::Join { input, right, .. } => {
            source_names(input, out);
            source_names(right, out);
        }
    }
}
