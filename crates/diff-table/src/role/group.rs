//! The worker group thread.
//!
//! [`spawn`] joins the cluster on the cluster link, and then it starts the thread. For each
//! generation that the coordinator starts, the thread starts the timely workers of the group
//! with a row sender. It relays the commands of the coordinator and the reports of the
//! workers. It answers the dictionary requests of the workers through the coordinator. View
//! servers give it their row links.

use std::io;
use std::net::TcpListener;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use diff_table_compute::base::BaseNodes;
use diff_table_compute::source::SourceError;
use diff_table_compute::timely;
use diff_table_compute::{CommandLink, NodeHost, Numbered, RowSender, RowSenderConfig, StopSignal};
use diff_table_data::{
    Dictionaries, Dictionary, DictionaryAuthority, DictionaryError, DictionaryId,
};
use diff_table_link::channel::{ClusterClient, RowServer};
use diff_table_link::{
    FromGroup, Generation, GroupId, Member, OutboxConfig, Report, RequestId, RowHello, ToGroup,
};
use flume::{Receiver, Selector, Sender};
use rustc_hash::FxHashMap;

use super::mesh::{Mesh, Sockets};

/// Why a worker group stopped.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum GroupError {
    /// A source failed.
    #[error("a source failed")]
    Source(#[from] SourceError),
    /// A timely worker panicked.
    #[error("a timely worker panicked: {0}")]
    Panic(String),
    /// The timely workers did not start.
    #[error("the timely workers did not start: {0}")]
    Timely(String),
    /// A thread of the worker group did not start.
    #[error("a thread of the worker group did not start")]
    Spawn(#[from] io::Error),
    /// The coordinator started a generation that this worker group cannot run.
    #[error("the worker group cannot run the generation: {0}")]
    Generation(String),
    /// The coordinator closed the cluster link.
    #[error("the coordinator closed the cluster link")]
    Disconnected,
    /// The settings give the worker group no workers.
    #[error("a worker group needs at least one worker")]
    NoWorkers,
}

/// The settings of a worker group.
#[derive(Debug)]
pub(crate) struct GroupConfig {
    pub(crate) group: GroupId,
    pub(crate) workers: usize,
    /// The address where view servers open row links to the group.
    pub(crate) row_address: String,
    /// The listener for the timely connections of other worker groups, and the address where
    /// they reach it. A group with none runs only generations of one group.
    pub(crate) timely: Option<(TcpListener, String)>,
    pub(crate) outbox: OutboxConfig,
}

/// Gives a worker group thread its row links, and stops it.
#[derive(Debug, Clone)]
pub(crate) struct GroupHandle {
    inbox: Sender<Event>,
    dictionaries: Arc<Dictionaries>,
}

impl GroupHandle {
    /// Gives the group a row link that a view server opened. Returns false if the group is
    /// stopped.
    pub(crate) fn attach(&self, hello: RowHello, link: RowServer) -> bool {
        self.inbox.send(Event::Attach(hello, link)).is_ok()
    }

    /// Stops the group. Its thread returns when its workers stop.
    pub(crate) fn stop(&self) {
        let _ = self.inbox.send(Event::Stop);
    }

    /// Returns the dictionaries of the group. A writer of source rows interns strings in them.
    pub(crate) fn dictionaries(&self) -> &Arc<Dictionaries> {
        &self.dictionaries
    }
}

enum Event {
    Attach(RowHello, RowServer),
    /// A dictionary request of the authority, for the cluster link.
    Ask(FromGroup),
    /// The workers of a generation stopped.
    Ended(Outcome),
    Stop,
}

/// Joins the cluster on `cluster` and starts the thread of the group.
///
/// # Errors
///
/// Returns an error if the coordinator is gone, or if the thread does not start.
pub(crate) fn spawn(
    mut config: GroupConfig,
    base: BaseNodes,
    cluster: ClusterClient,
) -> Result<(GroupHandle, JoinHandle<Result<(), GroupError>>), GroupError> {
    if config.workers == 0 {
        return Err(GroupError::NoWorkers);
    }
    let (mesh, timely_address) = match config.timely.take() {
        Some((listener, address)) => (Some(Arc::new(Mesh::listen(listener)?)), address),
        None => (None, String::new()),
    };
    let (events, inbox) = flume::unbounded();
    // The authority sends its requests through the group thread. So only that thread holds
    // the cluster link, and the link closes when the thread returns.
    let authority = Arc::new(Authority::new(events.clone()));
    let dictionaries = Arc::new(Dictionaries::new());
    let schemas = base.schemas();
    for (_, schema) in &schemas {
        for column in schema.columns() {
            for id in column.encoding.dictionaries() {
                let authority: Arc<dyn DictionaryAuthority> = authority.clone();
                dictionaries.get_or_insert_with(id, || Dictionary::with_authority(id, authority));
            }
        }
    }
    // Join before anything can send a dictionary request on the link.
    let member = Member {
        group: config.group,
        workers: config.workers,
        timely_address,
        row_address: config.row_address.clone(),
        base: schemas,
    };
    cluster
        .send(FromGroup::Join(member))
        .map_err(|_| GroupError::Disconnected)?;
    let handle = GroupHandle {
        inbox: events.clone(),
        dictionaries: Arc::clone(&dictionaries),
    };
    let runtime = Runtime {
        config,
        base,
        mesh,
        cluster: Some(cluster),
        inbox,
        events,
        dictionaries,
        authority,
        running: None,
        queued: None,
        early: Vec::new(),
        stopped: None,
        commands: None,
        stopping: None,
    };
    let thread = thread::Builder::new()
        .name("worker-group".into())
        .spawn(move || runtime.run())?;
    Ok((handle, thread))
}

/// A generation that the coordinator started, before its workers start.
struct Start {
    generation: Generation,
    members: Vec<Member>,
    tick: Duration,
    commands: Receiver<Numbered>,
}

/// A generation whose workers run.
struct Running {
    generation: Generation,
    /// The number of worker groups in the generation.
    members: usize,
    stop: Arc<StopSignal>,
    rows: Arc<RowSender>,
    /// The reports of worker 0, until the workers stop.
    reports: Option<Receiver<Report>>,
}

/// One message from one link. `None` means that the link closed.
enum Ready {
    Event(Event),
    Cluster(Option<ToGroup>),
    Report(Option<Report>),
}

struct Runtime {
    config: GroupConfig,
    base: BaseNodes,
    /// The timely connections to other worker groups, if this group can have any.
    mesh: Option<Arc<Mesh>>,
    /// The cluster link, until it closes.
    cluster: Option<ClusterClient>,
    inbox: Receiver<Event>,
    /// The sender of `inbox`, for the threads of generations.
    events: Sender<Event>,
    dictionaries: Arc<Dictionaries>,
    authority: Arc<Authority>,
    running: Option<Running>,
    /// A generation that starts when the workers of the last one stop.
    queued: Option<Start>,
    /// The row links for a generation that has not started here yet. The coordinator tells a
    /// view server about a generation when it tells the groups, so a row link can arrive
    /// before the generation starts.
    early: Vec<(RowHello, RowServer)>,
    /// The newest generation that stopped. A row link for it, or for an earlier one, closes.
    stopped: Option<Generation>,
    /// The commands of the newest generation, which go to its workers.
    commands: Option<(Generation, Sender<Numbered>)>,
    /// The result of the group, after a stop. The thread returns it when the workers stop.
    stopping: Option<Result<(), GroupError>>,
}

impl Runtime {
    fn run(mut self) -> Result<(), GroupError> {
        loop {
            if self.running.is_none()
                && let Some(result) = self.stopping.take()
            {
                return result;
            }
            match self.select() {
                Ready::Event(Event::Attach(hello, link)) => self.attach(hello, link),
                Ready::Event(Event::Ask(request)) => {
                    // After the link closes, the authority fails its requests itself.
                    self.send(request);
                }
                Ready::Event(Event::Ended(result)) => self.ended(result),
                Ready::Event(Event::Stop) => self.stop(Ok(())),
                Ready::Cluster(Some(message)) => self.cluster(message),
                Ready::Cluster(None) => {
                    self.close_cluster();
                    self.stop(Err(GroupError::Disconnected));
                }
                Ready::Report(Some(report)) => {
                    self.send(FromGroup::Report(report));
                }
                Ready::Report(None) => {
                    if let Some(running) = &mut self.running {
                        running.reports = None;
                    }
                }
            }
        }
    }

    fn select(&self) -> Ready {
        let mut selector = Selector::new().recv(&self.inbox, |m| {
            Ready::Event(m.expect("the runtime holds a sender of its inbox"))
        });
        if let Some(cluster) = &self.cluster {
            selector = selector.recv(cluster.receiver(), |m| Ready::Cluster(m.ok()));
        }
        if let Some(reports) = self.running.as_ref().and_then(|r| r.reports.as_ref()) {
            selector = selector.recv(reports, |m| Ready::Report(m.ok()));
        }
        selector.wait()
    }

    fn cluster(&mut self, message: ToGroup) {
        match message {
            ToGroup::Start {
                generation,
                members,
                tick,
            } => {
                let (commands, rx) = flume::unbounded();
                self.commands = Some((generation, commands));
                let start = Start {
                    generation,
                    members,
                    tick,
                    commands: rx,
                };
                if self.running.is_some() {
                    self.queued = Some(start);
                } else {
                    self.start(start);
                }
            }
            ToGroup::Stop { generation } => {
                self.stopped = self.stopped.max(Some(generation));
                self.early
                    .retain(|(hello, _)| hello.generation > generation);
                if self
                    .commands
                    .as_ref()
                    .is_some_and(|(g, _)| *g == generation)
                {
                    self.commands = None;
                }
                if self
                    .queued
                    .as_ref()
                    .is_some_and(|s| s.generation == generation)
                {
                    self.queued = None;
                }
                if let Some(running) = &self.running
                    && running.generation == generation
                {
                    running.stop.stop();
                }
            }
            ToGroup::Command { seq, command } => {
                if let Some((_, commands)) = &self.commands {
                    let _ = commands.send((seq, command));
                }
            }
            ToGroup::Interned { request, result } => {
                self.authority.answer(request, Answer::Interned(result));
            }
            ToGroup::LookedUp { request, text } => {
                self.authority.answer(request, Answer::LookedUp(text));
            }
        }
    }

    /// Gives a row link to the workers of its generation. A link for a later generation waits
    /// until that generation starts. A link for an earlier generation closes, and the view
    /// server opens a new session.
    fn attach(&mut self, hello: RowHello, link: RowServer) {
        match &self.running {
            Some(running) if running.generation == hello.generation => {
                running.rows.attach(hello, link);
            }
            Some(running) if running.generation > hello.generation => {}
            _ if self.stopped.is_some_and(|g| hello.generation <= g) => {}
            _ => self.early.push((hello, link)),
        }
    }

    fn start(&mut self, start: Start) {
        let generation = start.generation;
        if let Err(e) = self.try_start(start) {
            self.stop(Err(e));
        }
        // The links of an earlier generation close, and the links of this one attach.
        let early = std::mem::take(&mut self.early);
        for (hello, link) in early {
            if hello.generation >= generation {
                self.attach(hello, link);
            }
        }
    }

    fn try_start(&mut self, start: Start) -> Result<(), GroupError> {
        let members = &start.members;
        let place = members
            .iter()
            .position(|m| m.group == self.config.group)
            .ok_or_else(|| GroupError::Generation("the group is not a member".into()))?;
        let workers = members[place].workers;
        if members.iter().any(|m| m.workers != workers) {
            return Err(GroupError::Generation(
                "the worker groups have different numbers of workers".into(),
            ));
        }
        if members.len() > 1 && self.mesh.is_none() {
            return Err(GroupError::Generation(format!(
                "the generation has {} worker groups, and this group has no timely listener",
                members.len()
            )));
        }
        // Timely numbers the workers of the groups one group after another.
        let first = place * workers;
        let rows = Arc::new(RowSender::spawn(
            RowSenderConfig {
                generation: start.generation,
                workers: first..first + workers,
                outbox: self.config.outbox,
            },
            Arc::clone(&self.dictionaries),
        )?);
        let (reports, reports_rx) = flume::unbounded();
        let stop = Arc::new(StopSignal::new());
        let workers_run = Workers {
            generation: start.generation,
            place,
            addresses: members.iter().map(|m| m.timely_address.clone()).collect(),
            mesh: self.mesh.clone(),
            workers,
            tick: start.tick,
            link: Mutex::new(Some(CommandLink {
                commands: start.commands,
                reports,
            })),
            dictionaries: Arc::clone(&self.dictionaries),
            rows: Arc::clone(&rows),
            base: self.base.clone(),
            stop: Arc::clone(&stop),
        };
        let events = self.events.clone();
        thread::Builder::new()
            .name(format!("generation-{}", start.generation))
            .spawn(move || {
                let result = workers_run.run();
                let _ = events.send(Event::Ended(result));
            })?;
        tracing::info!(generation = %start.generation, workers, "the workers of a generation start");
        self.running = Some(Running {
            generation: start.generation,
            members: members.len(),
            stop,
            rows,
            reports: Some(reports_rx),
        });
        Ok(())
    }

    /// Releases the state of the running generation after its workers stop.
    fn ended(&mut self, outcome: Outcome) {
        let Some(running) = self.running.take() else {
            return;
        };
        for report in running.reports.iter().flat_map(Receiver::try_iter) {
            self.send(FromGroup::Report(report));
        }
        // The workers are gone, so this is the last handle of the row sender.
        match Arc::try_unwrap(running.rows) {
            Ok(rows) => rows.join(),
            Err(_) => tracing::warn!("the row sender of a generation has another owner"),
        }
        tracing::info!(generation = %running.generation, "the workers of a generation stopped");
        // The workers of a generation of many groups panic when they lose a connection to
        // another group. The mesh fails when a group stops before it connects. Both end the
        // generation, not the group.
        let (lost, result) = match outcome {
            Outcome::MeshFailed(e) => (Some(e.to_string()), Ok(())),
            Outcome::Done(Err(GroupError::Panic(reason)))
                if running.members > 1 && lost_peer(&reason) =>
            {
                (Some(reason.clone()), Err(GroupError::Panic(reason)))
            }
            Outcome::Done(result) => (None, result),
        };
        match (lost, result) {
            (Some(reason), _) => {
                tracing::warn!(generation = %running.generation, %reason, "the workers lost another worker group");
                if !running.stop.is_stopped() {
                    self.send(FromGroup::Ended {
                        generation: running.generation,
                        reason,
                    });
                }
                if let Some(start) = self.queued.take() {
                    self.start(start);
                }
            }
            (None, Err(e)) => self.stop(Err(e)),
            (None, Ok(())) => {
                if let Some(start) = self.queued.take() {
                    self.start(start);
                }
            }
        }
    }

    /// Sends a message on the cluster link, if it is open. If the link is closed, `select`
    /// reports it, so a failed send needs no action.
    fn send(&self, message: FromGroup) {
        if let Some(cluster) = &self.cluster {
            let _ = cluster.send(message);
        }
    }

    /// Closes the cluster link. The authority fails its requests from now on.
    fn close_cluster(&mut self) {
        self.cluster = None;
        self.authority.close();
    }

    /// Stops the group with `result`. The first result stays.
    fn stop(&mut self, result: Result<(), GroupError>) {
        if self.stopping.is_none() {
            self.stopping = Some(result);
        }
        // The workers of many groups stop together. So the group leaves the cluster first,
        // and the coordinator stops the generation in every group.
        if self.running.as_ref().is_some_and(|r| r.members > 1) {
            self.close_cluster();
        }
        self.queued = None;
        self.commands = None;
        if let Some(running) = &self.running {
            running.stop.stop();
        }
    }
}

/// Returns true if a panic of timely comes from a lost connection to another process. Timely
/// panics with "timely communication error:" in the thread of the connection, and then its
/// workers panic on the poisoned queues.
fn lost_peer(reason: &str) -> bool {
    reason.contains("timely communication error") || reason.contains("MergeQueue poisoned")
}

/// What the workers of one generation need.
struct Workers {
    generation: Generation,
    /// The place of this group in the members of the generation.
    place: usize,
    /// The timely address of each member.
    addresses: Vec<String>,
    mesh: Option<Arc<Mesh>>,
    workers: usize,
    tick: Duration,
    /// The command and report channels of worker 0, which it takes when it starts. The group
    /// thread relays them on the cluster link.
    link: Mutex<Option<CommandLink>>,
    dictionaries: Arc<Dictionaries>,
    rows: Arc<RowSender>,
    base: BaseNodes,
    stop: Arc<StopSignal>,
}

impl Workers {
    /// Connects to the other worker groups, and then runs the timely workers until they stop.
    fn run(self) -> Outcome {
        let sockets: Sockets = match &self.mesh {
            Some(mesh) if self.addresses.len() > 1 => {
                let connected =
                    match mesh.connect(self.generation, self.place, &self.addresses, &self.stop) {
                        Ok(connected) => connected,
                        Err(e) => return Outcome::MeshFailed(e),
                    };
                let Some(sockets) = connected else {
                    // The generation stopped before every group connected.
                    return Outcome::Done(Ok(()));
                };
                tracing::debug!(generation = %self.generation, place = self.place, "the timely connections are open");
                sockets
            }
            _ => vec![None],
        };
        Outcome::Done(self.execute(sockets))
    }

    /// Runs the timely workers on `sockets` until they stop, and returns the first error.
    fn execute(self, sockets: Sockets) -> Result<(), GroupError> {
        let workers = self.workers;
        // One group is a cluster of one: it takes the same path, with no sockets.
        let hooks = timely::communication::Hooks::default();
        let process = timely::communication::allocator::ProcessBuilder::new_typed_vector(
            workers,
            hooks.refill.clone(),
            hooks.spill.clone(),
        );
        let (builders, guard) =
            timely::communication::allocator::zero_copy::initialize::initialize_networking_from_sockets(
                process, sockets, self.place, workers, hooks,
            )
            .map_err(GroupError::Spawn)?;
        let builders = builders
            .into_iter()
            .map(timely::communication::AllocatorBuilder::Tcp)
            .collect();
        let guards = timely::execute::execute_from(
            builders,
            Box::new(guard),
            timely::WorkerConfig::default(),
            move |worker| {
                let link = (worker.index() == 0).then(|| {
                    self.link
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .take()
                        .expect("only worker 0 takes the link")
                });
                let mut host =
                    NodeHost::new(worker, link, Arc::clone(&self.dictionaries), &self.rows);
                host.add_base(worker, &self.base);
                host.run(worker, &self.stop, self.tick)
            },
        )
        .map_err(GroupError::Timely)?;
        let mut result = Ok(());
        for joined in guards.join() {
            let joined = match joined {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(GroupError::Source(e)),
                Err(panic) => Err(GroupError::Panic(panic)),
            };
            if result.is_ok() {
                result = joined;
            }
        }
        result
    }
}

/// How the workers of a generation ended.
#[derive(Debug)]
enum Outcome {
    /// The workers ran and stopped, with the first error if any.
    Done(Result<(), GroupError>),
    /// The timely connections to another group failed. This ends the generation, not the
    /// group.
    MeshFailed(io::Error),
}

/// The answer to a dictionary request.
#[derive(Debug)]
enum Answer {
    Interned(Result<u32, String>),
    LookedUp(Option<Arc<[u8]>>),
}

/// The dictionary authority of a worker group: it asks the coordinator through the group
/// thread, which gives it the answers.
struct Authority {
    group: Sender<Event>,
    state: Mutex<Waiting>,
}

#[derive(Debug, Default)]
struct Waiting {
    next: u64,
    answers: FxHashMap<RequestId, Sender<Answer>>,
    closed: bool,
}

impl Authority {
    fn new(group: Sender<Event>) -> Self {
        Self {
            group,
            state: Mutex::default(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Waiting> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Sends the request that `message` makes, and waits for its answer.
    fn ask(&self, message: impl FnOnce(RequestId) -> FromGroup) -> Result<Answer, DictionaryError> {
        let (answer, rx) = flume::bounded(1);
        let request = {
            let mut waiting = self.lock();
            if waiting.closed {
                return Err(gone());
            }
            let request = RequestId::new(waiting.next);
            waiting.next += 1;
            waiting.answers.insert(request, answer);
            request
        };
        self.group
            .send(Event::Ask(message(request)))
            .map_err(|_| gone())?;
        rx.recv().map_err(|_| gone())
    }

    fn answer(&self, request: RequestId, answer: Answer) {
        if let Some(waiting) = self.lock().answers.remove(&request) {
            let _ = waiting.send(answer);
        }
    }

    /// Fails the requests that wait, and every later request.
    fn close(&self) {
        let mut waiting = self.lock();
        waiting.closed = true;
        waiting.answers.clear();
    }
}

fn gone() -> DictionaryError {
    DictionaryError::Authority("the coordinator is not connected".into())
}

fn wrong() -> DictionaryError {
    DictionaryError::Authority("the coordinator sent an answer of the wrong kind".into())
}

impl std::fmt::Debug for Authority {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Authority").finish_non_exhaustive()
    }
}

impl DictionaryAuthority for Authority {
    fn intern(&self, dictionary: DictionaryId, text: &[u8]) -> Result<u32, DictionaryError> {
        let answer = self.ask(|request| FromGroup::Intern {
            request,
            dictionary,
            text: Arc::from(text),
        })?;
        match answer {
            Answer::Interned(result) => result.map_err(|e| DictionaryError::Authority(e.into())),
            Answer::LookedUp(_) => Err(wrong()),
        }
    }

    fn text(
        &self,
        dictionary: DictionaryId,
        id: u32,
    ) -> Result<Option<Arc<[u8]>>, DictionaryError> {
        match self.ask(|request| FromGroup::Lookup {
            request,
            dictionary,
            id,
        })? {
            Answer::LookedUp(text) => Ok(text),
            Answer::Interned(_) => Err(wrong()),
        }
    }
}

#[cfg(test)]
mod tests;
