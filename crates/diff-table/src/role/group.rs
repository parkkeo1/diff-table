//! The worker group thread.
//!
//! The thread joins the cluster on its cluster link. For each generation that the coordinator
//! starts, it starts the timely workers of the group with a row sender, and it passes on the
//! commands of the coordinator and the reports of the workers. It answers the dictionary
//! requests of the workers through the coordinator. View servers give it their row links.

use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use diff_table_compute::source::{SourceError, SourceFactory};
use diff_table_compute::{ControlLink, NodeHost, Numbered, RowSender, RowSenderConfig, StopSignal};
use diff_table_data::{
    Dictionaries, Dictionary, DictionaryAuthority, DictionaryError, DictionaryId,
};
use diff_table_link::channel::{ClusterClient, RowServer};
use diff_table_link::{
    FromGroup, Generation, GroupId, Member, NodeId, OutboxConfig, Report, RequestId, RowHello,
    ToGroup,
};
use flume::{Receiver, Selector, Sender};
use rustc_hash::FxHashMap;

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
    /// The coordinator started a generation of more than one worker group. Such a generation
    /// needs a transport between processes.
    #[error("a generation has {0} worker groups, and this process supports only one")]
    Members(usize),
    /// The coordinator closed the cluster link.
    #[error("the coordinator closed the cluster link")]
    Disconnected,
}

/// The settings of a worker group.
#[derive(Debug, Clone)]
pub(crate) struct GroupConfig {
    pub(crate) group: GroupId,
    pub(crate) workers: usize,
    /// The address where view servers open row links to the group.
    pub(crate) row_address: String,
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
    Ended(Result<(), GroupError>),
    Stop,
}

/// Joins the cluster on `cluster` and starts the thread of the group.
///
/// # Errors
///
/// Returns an error if the coordinator is gone, or if the thread does not start.
pub(crate) fn spawn(
    config: GroupConfig,
    sources: Vec<Arc<dyn SourceFactory>>,
    cluster: ClusterClient,
) -> Result<(GroupHandle, JoinHandle<Result<(), GroupError>>), GroupError> {
    let (events, inbox) = flume::unbounded();
    // The authority sends its requests through the group thread. So only that thread holds
    // the cluster link, and the link closes when the thread returns.
    let authority = Arc::new(Authority::new(events.clone()));
    let dictionaries = Arc::new(Dictionaries::new());
    for source in &sources {
        for column in source.schema().columns() {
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
        // Only a transport between processes connects the timely workers of many groups.
        timely_address: String::new(),
        row_address: config.row_address.clone(),
        sources: sources
            .iter()
            .map(|s| (s.name().to_owned(), s.schema().clone()))
            .collect(),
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
        sources,
        cluster,
        cluster_open: true,
        inbox,
        events,
        dictionaries,
        authority,
        running: None,
        queued: None,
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
    sources: Vec<Arc<dyn SourceFactory>>,
    cluster: ClusterClient,
    cluster_open: bool,
    inbox: Receiver<Event>,
    /// The sender of `inbox`, for the threads of generations.
    events: Sender<Event>,
    dictionaries: Arc<Dictionaries>,
    authority: Arc<Authority>,
    running: Option<Running>,
    /// A generation that starts when the workers of the last one stop.
    queued: Option<Start>,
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
                Ready::Event(Event::Attach(hello, link)) => {
                    // Without workers, the link closes, and the view server opens a new session.
                    if let Some(running) = &self.running {
                        running.rows.attach(hello, link);
                    }
                }
                Ready::Event(Event::Ask(request)) => {
                    // After the link closes, the authority fails its requests itself.
                    let _ = self.cluster.send(request);
                }
                Ready::Event(Event::Ended(result)) => self.ended(result),
                Ready::Event(Event::Stop) => self.stop(Ok(())),
                Ready::Cluster(Some(message)) => self.cluster(message),
                Ready::Cluster(None) => {
                    self.cluster_open = false;
                    self.authority.close();
                    self.stop(Err(GroupError::Disconnected));
                }
                Ready::Report(Some(report)) => {
                    let _ = self.cluster.send(FromGroup::Report(report));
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
        if self.cluster_open {
            selector = selector.recv(self.cluster.receiver(), |m| Ready::Cluster(m.ok()));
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

    fn start(&mut self, start: Start) {
        if let Err(e) = self.try_start(start) {
            self.stop(Err(e));
        }
    }

    fn try_start(&mut self, start: Start) -> Result<(), GroupError> {
        let [member] = &start.members[..] else {
            return Err(GroupError::Members(start.members.len()));
        };
        let workers = member.workers;
        let rows = Arc::new(RowSender::spawn(
            RowSenderConfig {
                generation: start.generation,
                workers: 0..workers,
                outbox: self.config.outbox,
            },
            Arc::clone(&self.dictionaries),
        )?);
        let (reports, reports_rx) = flume::unbounded();
        let stop = Arc::new(StopSignal::new());
        let workers_run = Workers {
            workers,
            tick: start.tick,
            link: Mutex::new(Some(ControlLink {
                commands: start.commands,
                reports,
            })),
            dictionaries: Arc::clone(&self.dictionaries),
            rows: Arc::clone(&rows),
            sources: self.sources.clone(),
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
            stop,
            rows,
            reports: Some(reports_rx),
        });
        Ok(())
    }

    /// Cleans up after the workers of the running generation stop.
    fn ended(&mut self, result: Result<(), GroupError>) {
        let Some(running) = self.running.take() else {
            return;
        };
        for report in running.reports.iter().flat_map(Receiver::try_iter) {
            let _ = self.cluster.send(FromGroup::Report(report));
        }
        // The workers are gone, so this is the last handle of the row sender.
        match Arc::try_unwrap(running.rows) {
            Ok(rows) => rows.join(),
            Err(_) => tracing::warn!("the row sender of a generation has another owner"),
        }
        tracing::info!(generation = %running.generation, "the workers of a generation stopped");
        match result {
            Err(e) => self.stop(Err(e)),
            Ok(()) => {
                if let Some(start) = self.queued.take() {
                    self.start(start);
                }
            }
        }
    }

    /// Stops the group with `result`. The first result stays.
    fn stop(&mut self, result: Result<(), GroupError>) {
        if self.stopping.is_none() {
            self.stopping = Some(result);
        }
        self.queued = None;
        self.commands = None;
        if let Some(running) = &self.running {
            running.stop.stop();
        }
    }
}

/// What the workers of one generation need.
struct Workers {
    workers: usize,
    tick: Duration,
    /// The cluster link of worker 0, which it takes when it starts.
    link: Mutex<Option<ControlLink>>,
    dictionaries: Arc<Dictionaries>,
    rows: Arc<RowSender>,
    sources: Vec<Arc<dyn SourceFactory>>,
    stop: Arc<StopSignal>,
}

impl Workers {
    /// Runs the timely workers until they stop, and returns the first error.
    fn run(self) -> Result<(), GroupError> {
        let workers = self.workers;
        let guards = diff_table_compute::timely::execute(
            diff_table_compute::timely::Config::process(workers),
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
                for (i, source) in self.sources.iter().enumerate() {
                    let node = NodeId::new(u64::try_from(i).expect("an index fits in u64"));
                    host.add_source(worker, node, &**source);
                }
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
