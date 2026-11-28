//! The hub: the state of a view server, with no I/O.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::data::{Dictionaries, Dictionary};
use crate::link::{
    ControlEvent, ControlRequest, ExportId, FlatBatch, GroupId, NodeId as ComputeNode, NodeSchema,
    RequestId, RowMessage, SessionId, Time,
};
use crate::plan::{BindingId, BindingValues, Literal, ParamDef, ParamError, Plan, PlanKey};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::view::arrow::Encoder;
use crate::view::client::{
    CatalogNode, Change, ClientEvent, ClientId, ClientRequest, NodeId, Rows, ViewportId,
    ViewportUpdate,
};
use crate::view::store::{Store, apply};

#[cfg(test)]
mod tests;

/// A message that the hub wants to send.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Output {
    /// A request for the coordinator, on the control link.
    Control(ControlRequest),
    /// An event for a client session.
    Client(ClientId, ClientEvent),
}

/// The state of a view server: its client sessions, their viewports, the nodes that they use,
/// and the stores of rows (see the [crate docs](crate)).
#[derive(Debug, Default)]
pub struct Hub {
    /// The compute session, while it is open.
    compute: Option<Compute>,
    /// The time of every store.
    time: Time,
    /// The strings that the row links sent. Encoders read them on other threads.
    dictionaries: Arc<Dictionaries>,
    clients: FxHashSet<ClientId>,
    nodes: BTreeMap<NodeId, Node>,
    /// The node of each plan key. Two keys can have the same node, when a plan reads a node
    /// by its name.
    by_key: FxHashMap<PlanKey, NodeId>,
    /// The node of each node of the compute session.
    by_compute: FxHashMap<ComputeNode, NodeId>,
    /// The node of each subscription, by its cluster export ID.
    exports: FxHashMap<ExportId, NodeId>,
    viewports: BTreeMap<(ClientId, ViewportId), Viewport>,
    requests: FxHashMap<RequestId, Pending>,
    next_node: u64,
    next_request: u64,
    next_export: u64,
    next_binding: u64,
    outputs: Vec<Output>,
}

#[derive(Debug, Clone, Copy)]
struct Compute {
    session: SessionId,
    groups: usize,
}

/// A node that a client uses.
#[derive(Debug)]
struct Node {
    /// The plan. A new compute session defines it again.
    plan: Plan,
    name: Option<String>,
    /// The node in the compute session, when it has one.
    compute: Option<ComputeNode>,
    /// The output of the node. It stays when the compute session ends.
    schema: Option<NodeSchema>,
    /// The clients that defined the node.
    holders: FxHashSet<ClientId>,
    viewports: BTreeSet<(ClientId, ViewportId)>,
    /// The define requests of clients that wait for the node.
    waiting: Vec<(ClientId, u64)>,
    subscription: Option<Subscription>,
    /// The binding of each set of parameter values that a viewport shows or moves to. A node
    /// with no parameters has the one binding 0, with no values.
    bindings: BTreeMap<BindingValues, BindingId>,
    stores: FxHashMap<BindingId, Store>,
    /// The encoder of the rows of the node, when it has a schema.
    encoder: Option<Arc<Encoder>>,
}

impl Node {
    fn new(plan: Plan, name: Option<String>) -> Self {
        Self {
            plan,
            name,
            compute: None,
            schema: None,
            holders: FxHashSet::default(),
            viewports: BTreeSet::new(),
            waiting: Vec::new(),
            subscription: None,
            bindings: BTreeMap::new(),
            stores: FxHashMap::default(),
            encoder: None,
        }
    }

    fn bound(&self) -> bool {
        self.schema.as_ref().is_some_and(|s| s.bound)
    }

    fn is_unused(&self) -> bool {
        self.holders.is_empty() && self.viewports.is_empty() && self.waiting.is_empty()
    }

    /// Returns the store of the binding with `values`, if it has all its rows.
    fn ready(&self, values: &BindingValues) -> Option<&Store> {
        let binding = self.bindings.get(values)?;
        self.stores.get(binding).filter(|s| s.ready)
    }
}

/// The rows of one node that come on the row links.
#[derive(Debug)]
struct Subscription {
    export: ExportId,
    /// The progress of each worker group.
    upto: Vec<Option<Time>>,
    /// True when the subscription takes part in the time of the hub.
    ready: bool,
    /// The changes before this time are in the stores.
    applied: Time,
    batches: Vec<FlatBatch>,
}

impl Subscription {
    /// Returns the time that every worker group passed, if each one sent progress.
    fn least(&self) -> Option<Time> {
        self.upto.iter().copied().min().flatten()
    }
}

#[derive(Debug)]
struct Viewport {
    node: NodeId,
    /// The values of the binding that the viewport shows, or moves to.
    target: BindingValues,
    /// The values of the binding whose rows the client has, if any.
    shown: Option<BindingValues>,
}

/// A request to the coordinator that waits for its answer.
#[derive(Debug)]
enum Pending {
    /// Defines a node.
    Node(NodeId),
    /// Publishes a node that the hub has under a name, for a client.
    Publish {
        node: NodeId,
        client: ClientId,
        request: u64,
        name: String,
    },
    /// Lists the catalog for a client.
    List { client: ClientId, request: u64 },
}

impl Hub {
    /// Creates a hub with no compute session and no clients.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the messages that the hub wants to send, in order, since the last call.
    pub fn take_outputs(&mut self) -> Vec<Output> {
        std::mem::take(&mut self.outputs)
    }

    /// Returns the time of the rows in the stores.
    #[must_use]
    pub fn time(&self) -> Time {
        self.time
    }

    /// Returns the dictionary strings that the hub learned from the row links. The rows of
    /// the updates use them.
    #[must_use]
    pub fn dictionaries(&self) -> &Dictionaries {
        &self.dictionaries
    }

    // The compute session.

    /// Applies an event of the coordinator. The first event of a compute session, `Opened`,
    /// makes the rows live. The hub then defines its nodes again, and each viewport gets a new
    /// snapshot.
    pub fn control(&mut self, event: ControlEvent) {
        match event {
            ControlEvent::Opened {
                session, groups, ..
            } => self.opened(session, groups.len()),
            ControlEvent::Catalog { request, nodes } => {
                if let Some(Pending::List { client, request }) = self.requests.remove(&request) {
                    let nodes = nodes
                        .into_iter()
                        .map(|n| CatalogNode {
                            name: n.name,
                            schema: n.schema,
                        })
                        .collect();
                    self.send(client, ClientEvent::Catalog { request, nodes });
                }
            }
            ControlEvent::Defined {
                request,
                node,
                schema,
            } => self.defined(request, node, schema),
            ControlEvent::Rejected { request, reason } => match self.requests.remove(&request) {
                Some(Pending::Node(id)) => self.fail(id, &reason, false),
                Some(
                    Pending::Publish {
                        client, request, ..
                    }
                    | Pending::List { client, request },
                ) => {
                    self.error(client, Some(request), None, reason);
                }
                None => {}
            },
            ControlEvent::Failed { node, reason } => {
                if let Some(&id) = self.by_compute.get(&node) {
                    self.fail(id, &reason, false);
                }
            }
            ControlEvent::Error { reason } => {
                tracing::warn!(%reason, "the coordinator refused a request of the view server");
            }
            ControlEvent::Bound {
                node,
                binding,
                time,
            } => {
                let Some(&id) = self.by_compute.get(&node) else {
                    return;
                };
                if let Some(store) = self
                    .nodes
                    .get_mut(&id)
                    .and_then(|n| n.stores.get_mut(&binding))
                {
                    store.bound_at = Some(time);
                    self.flush();
                }
            }
        }
    }

    /// The compute session ended, because its control link or a row link broke. The hub keeps
    /// its clients, viewports, and nodes, and it drops all rows. Clients keep the rows that
    /// they have until a new session gives them new snapshots.
    pub fn session_lost(&mut self) {
        if self.compute.take().is_none() {
            return;
        }
        self.time = 0;
        self.by_compute.clear();
        self.exports.clear();
        for (_, pending) in std::mem::take(&mut self.requests) {
            if let Pending::Publish {
                client, request, ..
            }
            | Pending::List { client, request } = pending
            {
                self.error(client, Some(request), None, SESSION_ENDED.into());
            }
        }
        // A node whose define was in flight keeps its waiting clients. The next session
        // defines it again, as it does every node.
        for n in self.nodes.values_mut() {
            n.compute = None;
            n.subscription = None;
            n.bindings.clear();
            n.stores.clear();
        }
        for v in self.viewports.values_mut() {
            v.shown = None;
        }
        // While a session is open, the hub keeps a node with a define in flight even if
        // nobody uses it. With no session, such a node can go.
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            self.drop_if_unused(id);
        }
        self.status();
    }

    /// Applies a message of the row link of worker group `group`.
    pub fn rows(&mut self, group: GroupId, message: RowMessage) {
        let Some(compute) = self.compute else {
            return;
        };
        let Some(group) = usize::try_from(group.get())
            .ok()
            .filter(|&g| g < compute.groups)
        else {
            return;
        };
        match message {
            RowMessage::Strings {
                dictionary,
                entries,
            } => {
                let d = self
                    .dictionaries
                    .get_or_insert_with(dictionary, || Dictionary::new(dictionary));
                d.learn_all(entries);
            }
            RowMessage::Rows { export, batch } => {
                if let Some(s) = self.subscription(export) {
                    s.batches.push(batch);
                }
            }
            RowMessage::Progress { export, upto } => {
                if let Some(s) = self.subscription(export) {
                    let before = s.least();
                    let slot = &mut s.upto[group];
                    *slot = Some(slot.map_or(upto, |t| t.max(upto)));
                    // The time of the hub moves only when the least time of a subscription
                    // moves, so progress from a group that is ahead needs no flush.
                    if s.least() != before {
                        self.flush();
                    }
                }
            }
        }
    }

    fn subscription(&mut self, export: ExportId) -> Option<&mut Subscription> {
        let id = self.exports.get(&export)?;
        self.nodes.get_mut(id)?.subscription.as_mut()
    }

    fn opened(&mut self, session: SessionId, groups: usize) {
        self.compute = Some(Compute { session, groups });
        self.time = 0;
        // The coordinator adds the session to each ID, so the IDs start again in each
        // session, and they stay far below the limit of 2^32.
        self.next_export = 0;
        self.next_binding = 0;
        self.status();
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            self.send_define(id);
        }
    }

    fn send_define(&mut self, id: NodeId) {
        let n = &self.nodes[&id];
        let (plan, name) = (n.plan.clone(), n.name.clone());
        let request = self.pending(Pending::Node(id));
        self.control_request(ControlRequest::Define {
            request,
            plan,
            name,
        });
    }

    fn defined(&mut self, request: RequestId, c: ComputeNode, schema: NodeSchema) {
        match self.requests.remove(&request) {
            Some(Pending::Node(id)) => {
                if !self.nodes.contains_key(&id) {
                    // Nobody uses the node any more.
                    if !self.by_compute.contains_key(&c) {
                        self.control_request(ControlRequest::Release { node: c });
                    }
                    return;
                }
                if let Some(&other) = self.by_compute.get(&c) {
                    return self.merge(id, other);
                }
                self.by_compute.insert(c, id);
                let n = self.nodes.get_mut(&id).expect("the node is known");
                n.compute = Some(c);
                if n.schema.as_ref().is_some_and(|old| *old != schema) {
                    return self.fail(id, SCHEMA_CHANGED, true);
                }
                n.encoder = Some(Arc::new(Encoder::new(
                    schema.columns.clone(),
                    Arc::clone(&self.dictionaries),
                )));
                n.schema = Some(schema);
                for (client, request) in std::mem::take(&mut n.waiting) {
                    self.answer(client, request, id);
                }
                self.refresh(id);
                self.flush();
                // Every client that asked for it can be gone by now.
                self.drop_if_unused(id);
            }
            Some(Pending::Publish {
                node,
                client,
                request,
                name,
            }) => match self.nodes.get_mut(&node) {
                Some(n) => {
                    n.name = Some(name);
                    self.answer(client, request, node);
                }
                None => self.error(client, Some(request), None, "the node is gone".into()),
            },
            Some(Pending::List { .. }) | None => {}
        }
    }

    /// Moves the users of node `from` to node `to`, which is the same node of the compute
    /// session. This happens when a plan reads a node by its name.
    fn merge(&mut self, from: NodeId, to: NodeId) {
        let n = self.nodes.remove(&from).expect("the node is known");
        for id in self.by_key.values_mut() {
            if *id == from {
                *id = to;
            }
        }
        for key in &n.viewports {
            if let Some(v) = self.viewports.get_mut(key) {
                v.node = to;
            }
        }
        let other = self.nodes.get_mut(&to).expect("the node is known");
        other.holders.extend(n.holders);
        other.viewports.extend(n.viewports);
        for (client, request) in n.waiting {
            self.answer(client, request, to);
        }
        self.refresh(to);
        self.flush();
    }

    /// Removes a node that failed, that the coordinator rejected, or whose schema changed.
    /// Each client that holds it or shows it gets an event, and its viewports on it close.
    /// With `release`, the coordinator still has the node, so the hub releases it.
    fn fail(&mut self, id: NodeId, reason: &str, release: bool) {
        let Some(n) = self.nodes.remove(&id) else {
            return;
        };
        self.by_key.retain(|_, v| *v != id);
        if let Some(c) = n.compute {
            self.by_compute.remove(&c);
            if release {
                self.control_request(ControlRequest::Release { node: c });
            }
        }
        if let Some(s) = &n.subscription {
            self.exports.remove(&s.export);
        }
        for (client, request) in n.waiting {
            self.error(client, Some(request), None, reason.to_string());
        }
        let mut told: BTreeSet<ClientId> = n.holders.into_iter().collect();
        for key in n.viewports {
            self.viewports.remove(&key);
            told.insert(key.0);
        }
        for client in told {
            self.send(
                client,
                ClientEvent::Failed {
                    node: id,
                    reason: reason.to_string(),
                },
            );
        }
    }

    // Client sessions.

    /// Adds a client session. It gets the status of the rows at once.
    pub fn connect(&mut self, client: ClientId) {
        self.clients.insert(client);
        let live = self.compute.is_some();
        self.send(client, ClientEvent::Status { live });
    }

    /// Removes a client session. The hub closes its viewports and releases its nodes.
    pub fn disconnect(&mut self, client: ClientId) {
        if !self.clients.remove(&client) {
            return;
        }
        let mine: Vec<ViewportId> = self
            .viewports
            .range((client, ViewportId::new(0))..=(client, ViewportId::new(u32::MAX)))
            .map(|((_, v), _)| *v)
            .collect();
        for viewport in mine {
            self.close(client, viewport);
        }
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            let n = self.nodes.get_mut(&id).expect("the node is known");
            n.holders.remove(&client);
            n.waiting.retain(|(c, _)| *c != client);
            self.drop_if_unused(id);
        }
    }

    /// Applies a request of a client session.
    pub fn client(&mut self, client: ClientId, request: ClientRequest) {
        if !self.clients.contains(&client) {
            return;
        }
        match request {
            ClientRequest::List { request } => {
                if self.compute.is_none() {
                    return self.error(client, Some(request), None, NO_SESSION.into());
                }
                let id = self.pending(Pending::List { client, request });
                self.control_request(ControlRequest::List { request: id });
            }
            ClientRequest::Define {
                request,
                plan,
                name,
            } => self.define(client, request, plan, name),
            ClientRequest::Release { node } => {
                let held = self
                    .nodes
                    .get_mut(&node)
                    .is_some_and(|n| n.holders.remove(&client));
                if held {
                    self.drop_if_unused(node);
                } else {
                    let message = format!("the client does not hold the node {node}");
                    self.error(client, None, None, message);
                }
            }
            ClientRequest::Open {
                viewport,
                node,
                params,
            } => self.open(client, viewport, node, &params),
            ClientRequest::Set { viewport, params } => self.set(client, viewport, &params),
            ClientRequest::Close { viewport } => {
                if self.viewports.contains_key(&(client, viewport)) {
                    self.close(client, viewport);
                } else {
                    self.error(
                        client,
                        None,
                        Some(viewport),
                        format!("the viewport {viewport} is not open"),
                    );
                }
            }
        }
    }

    /// Defines a node for `client`. Without a compute session, the define waits, because the
    /// next session defines every node of the hub. Only a new name for a node that the hub
    /// already has needs a session, and without one it fails at once.
    fn define(&mut self, client: ClientId, request: u64, plan: Plan, name: Option<String>) {
        let key = plan.key();
        if let Some(&id) = self.by_key.get(&key) {
            let n = self.nodes.get_mut(&id).expect("the node is known");
            if let Some(name) = name.filter(|name| n.name.as_ref() != Some(name)) {
                if self.compute.is_none() {
                    return self.error(client, Some(request), None, NO_SESSION.into());
                }
                let pending = Pending::Publish {
                    node: id,
                    client,
                    request,
                    name: name.clone(),
                };
                let request = self.pending(pending);
                return self.control_request(ControlRequest::Define {
                    request,
                    plan,
                    name: Some(name),
                });
            }
            if n.compute.is_some() {
                self.answer(client, request, id);
            } else {
                n.waiting.push((client, request));
            }
            return;
        }
        let id = NodeId::new(self.next_node);
        self.next_node += 1;
        let mut n = Node::new(plan, name);
        n.waiting.push((client, request));
        self.nodes.insert(id, n);
        self.by_key.insert(key, id);
        if self.compute.is_some() {
            self.send_define(id);
        }
    }

    /// Adds `client` to the holders of `id`, and answers its define request.
    fn answer(&mut self, client: ClientId, request: u64, id: NodeId) {
        let n = self.nodes.get_mut(&id).expect("the node is known");
        n.holders.insert(client);
        let event = ClientEvent::Defined {
            request,
            node: id,
            name: n.name.clone(),
            schema: n.schema.clone().expect("a defined node has a schema"),
        };
        self.send(client, event);
    }

    fn open(
        &mut self,
        client: ClientId,
        viewport: ViewportId,
        node: NodeId,
        params: &[(String, Literal)],
    ) {
        if self.viewports.contains_key(&(client, viewport)) {
            return self.error(
                client,
                None,
                Some(viewport),
                format!("the viewport {viewport} is open"),
            );
        }
        let Some(n) = self
            .nodes
            .get_mut(&node)
            .filter(|n| n.holders.contains(&client))
        else {
            return self.error(
                client,
                None,
                Some(viewport),
                format!("the client must define the node {node} before it opens a viewport"),
            );
        };
        let defs = &n.schema.as_ref().expect("a held node has a schema").params;
        let target = match values(defs, None, params) {
            Ok(v) => v,
            Err(e) => return self.error(client, None, Some(viewport), e.to_string()),
        };
        n.viewports.insert((client, viewport));
        self.viewports.insert(
            (client, viewport),
            Viewport {
                node,
                target,
                shown: None,
            },
        );
        self.refresh(node);
        self.flush();
    }

    fn set(&mut self, client: ClientId, viewport: ViewportId, params: &[(String, Literal)]) {
        let Some(v) = self.viewports.get_mut(&(client, viewport)) else {
            return self.error(
                client,
                None,
                Some(viewport),
                format!("the viewport {viewport} is not open"),
            );
        };
        let n = &self.nodes[&v.node];
        let defs = &n.schema.as_ref().expect("a held node has a schema").params;
        match values(defs, Some(&v.target), params) {
            Ok(target) => v.target = target,
            Err(e) => return self.error(client, None, Some(viewport), e.to_string()),
        }
        let node = v.node;
        self.refresh(node);
        self.flush();
    }

    fn close(&mut self, client: ClientId, viewport: ViewportId) {
        let Some(v) = self.viewports.remove(&(client, viewport)) else {
            return;
        };
        if let Some(n) = self.nodes.get_mut(&v.node) {
            n.viewports.remove(&(client, viewport));
        }
        self.refresh(v.node);
        self.drop_if_unused(v.node);
    }

    fn drop_if_unused(&mut self, id: NodeId) {
        let Some(n) = self.nodes.get(&id).filter(|n| n.is_unused()) else {
            return;
        };
        // While the compute session is open, a node with no compute node has a define in
        // flight. The node stays until the answer comes. Then the hub releases what the
        // coordinator holds for it, and a later define of the same plan finds it.
        if n.compute.is_none() && self.compute.is_some() {
            return;
        }
        let n = self.nodes.remove(&id).expect("the node is known");
        self.by_key.retain(|_, v| *v != id);
        if let Some(c) = n.compute {
            self.by_compute.remove(&c);
            self.control_request(ControlRequest::Release { node: c });
        }
    }

    /// Makes the subscription and the bindings of a node match its viewports. A node with
    /// viewports has a subscription, and one binding for each set of values that a viewport
    /// shows or moves to.
    fn refresh(&mut self, id: NodeId) {
        let Some(compute) = self.compute else {
            return;
        };
        let Self {
            nodes,
            viewports,
            exports,
            outputs,
            next_export,
            next_binding,
            ..
        } = self;
        let Some(n) = nodes.get_mut(&id) else {
            return;
        };
        let Some(c) = n.compute else {
            return;
        };
        let bound = n.bound();
        let mut control = |request| outputs.push(Output::Control(request));
        if !n.viewports.is_empty() && n.subscription.is_none() {
            let local = *next_export;
            *next_export += 1;
            let export = ExportId::new(u64::from(compute.session.get()) << 32 | local);
            exports.insert(export, id);
            n.subscription = Some(Subscription {
                export,
                upto: vec![None; compute.groups],
                ready: false,
                applied: 0,
                batches: Vec::new(),
            });
            control(ControlRequest::Subscribe {
                node: c,
                export: ExportId::new(local),
            });
        }
        let wanted: BTreeSet<&BindingValues> = n
            .viewports
            .iter()
            .flat_map(|key| {
                let v = &viewports[key];
                std::iter::once(&v.target).chain(v.shown.as_ref())
            })
            .collect();
        for values in &wanted {
            if n.bindings.contains_key(*values) {
                continue;
            }
            let binding = if bound {
                let b = BindingId::new(*next_binding);
                *next_binding += 1;
                control(ControlRequest::Bind {
                    node: c,
                    binding: b,
                    values: (*values).clone(),
                });
                b
            } else {
                BindingId::new(0)
            };
            n.bindings.insert((*values).clone(), binding);
            n.stores.insert(binding, Store::default());
        }
        let stores = &mut n.stores;
        n.bindings.retain(|values, binding| {
            let keep = wanted.contains(values);
            if !keep {
                stores.remove(binding);
                if bound {
                    control(ControlRequest::Unbind {
                        node: c,
                        binding: *binding,
                    });
                }
            }
            keep
        });
        if n.viewports.is_empty()
            && let Some(s) = n.subscription.take()
        {
            exports.remove(&s.export);
            control(ControlRequest::Unsubscribe { node: c });
        }
    }

    // Ticks.

    /// Moves the time of the hub as far as every ready subscription allows, applies the
    /// changes before it to the stores, and sends each client its update.
    ///
    /// A subscription becomes ready when every worker group has sent progress, and its
    /// progress is not behind the time of the hub. Then it has every row before that time.
    fn flush(&mut self) {
        let mut next: Option<Time> = None;
        for s in self
            .nodes
            .values_mut()
            .filter_map(|n| n.subscription.as_mut())
        {
            if !s.ready && s.least().is_some_and(|t| t >= self.time) {
                s.ready = true;
            }
            if s.ready {
                let t = s.least().expect("a ready subscription has progress");
                next = Some(next.map_or(t, |n| n.min(t)));
            }
        }
        let time = next.unwrap_or(self.time);
        self.time = time;
        for n in self.nodes.values_mut() {
            let bound = n.bound();
            let (Some(s), Some(encoder)) =
                (n.subscription.as_mut().filter(|s| s.ready), &n.encoder)
            else {
                continue;
            };
            if s.applied < time {
                apply(
                    &mut s.batches,
                    s.applied,
                    time,
                    bound,
                    &mut n.stores,
                    encoder,
                );
                s.applied = time;
            }
            for store in n.stores.values_mut() {
                if !bound || store.bound_at.is_some_and(|b| time > b) {
                    store.ready = true;
                }
            }
        }
        self.send_updates();
    }

    /// Sends each client the changes of its viewports since the last update.
    fn send_updates(&mut self) {
        let mut updates: BTreeMap<ClientId, Vec<ViewportUpdate>> = BTreeMap::new();
        let mut snapshots: FxHashMap<(NodeId, &BindingValues), Rows> = FxHashMap::default();
        let mut moved = BTreeSet::new();
        for (&(client, viewport), v) in &mut self.viewports {
            let n = &self.nodes[&v.node];
            let Some(encoder) = &n.encoder else {
                continue;
            };
            let bound = n.bound();
            let params = |values: &BindingValues| bound.then(|| values.decode().ok()).flatten();
            let target = n.ready(&v.target);
            let update = match (&v.shown, target) {
                (None, Some(store)) => {
                    let rows = snapshots
                        .entry((v.node, &v.target))
                        .or_insert_with(|| store.snapshot(encoder));
                    Some((params(&v.target), Change::Snapshot(rows.clone())))
                }
                (Some(shown), Some(store)) if *shown == v.target => store
                    .diff
                    .clone()
                    .map(|(remove, upsert)| (None, Change::Diff { remove, upsert })),
                // A viewport that moves gets the difference from the rows that it shows. The
                // old store shows them only if this tick did not change it. Otherwise the
                // client gets a snapshot, which replaces its rows.
                (Some(shown), Some(store)) => {
                    let change = match n.ready(shown) {
                        Some(old) if old.diff.is_none() => {
                            let (remove, upsert) = old.difference(store, encoder);
                            Change::Diff { remove, upsert }
                        }
                        _ => Change::Snapshot(
                            snapshots
                                .entry((v.node, &v.target))
                                .or_insert_with(|| store.snapshot(encoder))
                                .clone(),
                        ),
                    };
                    Some((params(&v.target), change))
                }
                // A viewport that moves keeps the diffs of the rows that it shows.
                (Some(shown), None) => n
                    .ready(shown)
                    .and_then(|old| old.diff.clone())
                    .map(|(remove, upsert)| (None, Change::Diff { remove, upsert })),
                (None, None) => None,
            };
            if v.shown.as_ref() != Some(&v.target) && target.is_some() {
                v.shown = Some(v.target.clone());
                moved.insert(v.node);
            }
            if let Some((params, change)) = update {
                updates.entry(client).or_default().push(ViewportUpdate {
                    viewport,
                    params,
                    change,
                });
            }
        }
        for n in self.nodes.values_mut() {
            for store in n.stores.values_mut() {
                store.diff = None;
            }
        }
        // The old bindings of the viewports that moved can go.
        for id in moved {
            self.refresh(id);
        }
        let time = self.time;
        for (client, viewports) in updates {
            self.send(client, ClientEvent::Update { time, viewports });
        }
    }

    // Outputs.

    fn pending(&mut self, pending: Pending) -> RequestId {
        let id = RequestId::new(self.next_request);
        self.next_request += 1;
        self.requests.insert(id, pending);
        id
    }

    fn control_request(&mut self, request: ControlRequest) {
        self.outputs.push(Output::Control(request));
    }

    fn send(&mut self, client: ClientId, event: ClientEvent) {
        if self.clients.contains(&client) {
            self.outputs.push(Output::Client(client, event));
        }
    }

    fn error(
        &mut self,
        client: ClientId,
        request: Option<u64>,
        viewport: Option<ViewportId>,
        message: String,
    ) {
        self.send(
            client,
            ClientEvent::Error {
                request,
                viewport,
                message,
            },
        );
    }

    /// Tells every client whether the rows are live.
    fn status(&mut self) {
        let live = self.compute.is_some();
        let clients: BTreeSet<ClientId> = self.clients.iter().copied().collect();
        for client in clients {
            self.send(client, ClientEvent::Status { live });
        }
    }
}

const NO_SESSION: &str = "the view server has no compute session";
const SESSION_ENDED: &str = "the compute session ended";
const SCHEMA_CHANGED: &str =
    "the schema of the node changed when the compute session started again";

/// Returns the binding values of a viewport: `current`, or the defaults of `defs`, with the
/// values of `named` in place.
fn values(
    defs: &[ParamDef],
    current: Option<&BindingValues>,
    named: &[(String, Literal)],
) -> Result<BindingValues, ParamError> {
    let mut all = match current {
        Some(v) => v.decode()?,
        None => defs.iter().map(|p| p.default.clone()).collect(),
    };
    for (name, value) in named {
        let i = defs
            .iter()
            .position(|p| p.name == *name)
            .ok_or_else(|| ParamError::UnknownParam(name.clone()))?;
        all[i] = value.clone();
    }
    BindingValues::encode(defs, all)
}
