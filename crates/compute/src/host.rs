//! The node host: the dataflows of the nodes and exports on one worker, and the tick loop that
//! runs them.
//!
//! Each worker has one [`NodeHost`]. It builds the part of each source node on the worker. It
//! applies the commands of the coordinator, which come through the control dataflow: it builds
//! and drops view nodes and exports, and it changes bindings. At each tick, it runs every
//! dataflow to the end of the tick, and it reports the faults and the measures of each node.
//!
//! A [`StopSignal`] stops the workers of a worker group. It wakes a worker that waits, so a
//! worker sees the stop at once.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::Thread;
use std::time::{Duration, Instant};

use diff_table_data::{Dictionaries, Layout, Schema};
use diff_table_link::{
    Command, Dataflow, ExportId, ExportScope, NodeId, NodeSchema, Report, SessionId,
};
use diff_table_plan::{BindingId, BindingValues, Plan};
use differential_dataflow::input::{Input, InputSession};
use differential_dataflow::operators::arrange::ShutdownButton;
use differential_dataflow::trace::TraceReader;
use rustc_hash::FxHashMap;
use timely::dataflow::ProbeHandle;
use timely::dataflow::operators::{CapabilitySet, Probe};
use timely::progress::frontier::AntichainRef;
use timely::worker::Worker;

use crate::base::{Base, BaseNodes, BuildContext, BuiltinDataflow, BuiltinInput};
use crate::compiler::{CompileError, InputNode, Output, compile};
use crate::control::{Control, ControlLink};
use crate::export::{ExportSpec, export};
use crate::fault::Fault;
use crate::measure::Meter;
use crate::sender::{RowSender, ToSender};
use crate::source::{Source, SourceError, SourceFactory};
use crate::trace::{Diff, RowTrace, Time, arrange_rows};

/// Stops the workers of a worker group, and wakes the workers that wait.
///
/// # Examples
///
/// ```
/// use diff_table_compute::StopSignal;
///
/// let stop = StopSignal::new();
/// assert!(!stop.is_stopped());
/// stop.stop();
/// assert!(stop.is_stopped());
/// ```
#[derive(Debug, Default)]
pub struct StopSignal {
    stopped: AtomicBool,
    /// The threads of the workers, which a stop wakes.
    threads: Mutex<Vec<Thread>>,
}

impl StopSignal {
    /// Creates a signal that has not stopped.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Stops the workers. Each worker finishes its tick, if it can, and then stops.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        // A worker sets the flag before it registers, or it registers before the flag is set.
        // In both cases it sees the stop: by the flag, or by this wake.
        // This runs while a worker panics, so it must not panic on a poisoned lock.
        for thread in self
            .threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
        {
            thread.unpark();
        }
    }

    /// Returns true after [`StopSignal::stop`].
    #[must_use]
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Registers the current thread, so that a stop wakes it.
    fn register(&self) {
        self.threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(std::thread::current());
    }
}

/// Stops the worker group when its worker panics, so that the other workers do not wait for it.
struct StopOnPanic<'a>(&'a StopSignal);

impl Drop for StopOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.stop();
        }
    }
}

/// The bindings input of a view node with parameters.
type BindingInput = InputSession<Time, (BindingId, BindingValues), Diff>;

/// The arrangement of a node and how to read it.
struct NodeState {
    trace: RowTrace,
    schema: Schema,
    bound: bool,
}

/// A dataflow on this worker.
struct Hosted {
    /// The index of the timely dataflow.
    dataflow: usize,
    /// The progress of the dataflow. A source has none, because all the sources share one.
    probe: Option<ProbeHandle<Time>>,
    /// The arrangement of a node, which other dataflows import. An export has none.
    node: Option<NodeState>,
    /// The bindings of a view node with parameters.
    bindings: Option<BindingInput>,
    /// One button for each import of a trace. A drop presses them.
    imports: Vec<ShutdownButton<CapabilitySet<Time>>>,
    /// The fault of a view node, and true when this worker has reported it.
    fault: Option<(Fault, bool)>,
    /// True for a base node, which never drops.
    base: bool,
    /// True after a drop. The inputs of the dataflow are closed and its imports are shut down.
    /// It stays until it finishes, because other workers can drop it at a later tick and need
    /// its progress here until then.
    retiring: bool,
}

/// The nodes and exports of one worker, and the tick loop that runs them (see the
/// [module docs](self)).
pub struct NodeHost {
    index: usize,
    control: Control,
    meter: Meter,
    dictionaries: Arc<Dictionaries>,
    rows: flume::Sender<ToSender>,
    hosted: FxHashMap<Dataflow, Hosted>,
    sources: Vec<Box<dyn Source>>,
    /// The progress of the dataflows of the sources.
    source_probe: ProbeHandle<Time>,
}

impl std::fmt::Debug for NodeHost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeHost")
            .field("index", &self.index)
            .field("dataflows", &self.hosted.len())
            .field("sources", &self.sources.len())
            .finish_non_exhaustive()
    }
}

impl NodeHost {
    /// Creates the node host of `worker`.
    ///
    /// - `link` is the end of the cluster link on timely worker 0, and `None` on every other
    ///   worker.
    /// - `dictionaries` are the dictionaries of the process.
    /// - `rows` is the row sender of the worker group.
    ///
    /// Call it before the worker builds any dataflow, because it installs the loggers that
    /// measure the dataflows.
    ///
    /// # Panics
    ///
    /// Panics if worker 0 has no link, or if another worker has one.
    pub fn new(
        worker: &mut Worker,
        link: Option<ControlLink>,
        dictionaries: Arc<Dictionaries>,
        rows: &RowSender,
    ) -> Self {
        let meter = Meter::install(worker);
        let control = Control::build(worker, link);
        Self {
            index: worker.index(),
            control,
            meter,
            dictionaries,
            rows: rows.channel(),
            hosted: FxHashMap::default(),
            sources: Vec::new(),
            source_probe: ProbeHandle::new(),
        }
    }

    /// Builds the part of each base node on this worker, in order. Base node `i` is node `i`.
    /// Every worker must add the same base nodes before [`NodeHost::run`].
    pub fn add_base(&mut self, worker: &mut Worker, base: &BaseNodes) {
        for (node, b) in base.iter() {
            match b {
                Base::Source(factory) => self.add_source(worker, node, &**factory),
                Base::Dataflow(dataflow, inputs) => {
                    self.add_dataflow(worker, node, &**dataflow, inputs);
                }
            }
        }
    }

    fn add_source(&mut self, worker: &mut Worker, node: NodeId, factory: &dyn SourceFactory) {
        let context = BuildContext::new(worker.index(), worker.peers(), &self.dictionaries);
        let dataflow = worker.next_dataflow_index();
        let probe = &self.source_probe;
        let (source, trace) = worker.dataflow::<Time, _, _>(|scope| {
            let built = factory.build(scope, &context);
            built.arranged.stream.clone().probe_with(probe);
            (built.source, built.arranged.trace)
        });
        self.sources.push(source);
        let node_state = NodeState {
            trace,
            schema: factory.schema().clone(),
            bound: false,
        };
        self.hosted.insert(
            Dataflow::Node(node),
            Hosted {
                dataflow,
                probe: None,
                node: Some(node_state),
                bindings: None,
                imports: Vec::new(),
                fault: None,
                base: true,
                retiring: false,
            },
        );
    }

    /// Builds the part of the built-in dataflow `node` on this worker. It imports the
    /// arrangements of `inputs`, which are earlier base nodes.
    fn add_dataflow(
        &mut self,
        worker: &mut Worker,
        node: NodeId,
        builtin: &dyn BuiltinDataflow,
        inputs: &[NodeId],
    ) {
        let imports: Vec<(RowTrace, Schema)> = inputs
            .iter()
            .map(|input| {
                let state = self
                    .hosted
                    .get(&Dataflow::Node(*input))
                    .and_then(|h| h.node.as_ref())
                    .expect("base nodes come after their inputs");
                (state.trace.clone(), state.schema.clone())
            })
            .collect();
        let context = BuildContext::new(worker.index(), worker.peers(), &self.dictionaries);
        let dataflow = worker.next_dataflow_index();
        let probe = ProbeHandle::new();
        let (trace, buttons) = worker.dataflow::<Time, _, _>(|scope| {
            let mut buttons = Vec::with_capacity(imports.len());
            let mut inputs = Vec::with_capacity(imports.len());
            for ((mut trace, schema), name) in imports.into_iter().zip(builtin.inputs()) {
                let (arranged, button) = trace.import_core(scope, name);
                buttons.push(button);
                inputs.push(BuiltinInput { arranged, schema });
            }
            let arranged = builtin.build(scope, inputs, &context);
            arranged.stream.clone().probe_with(&probe);
            (arranged.trace, buttons)
        });
        self.hosted.insert(
            Dataflow::Node(node),
            Hosted {
                dataflow,
                probe: Some(probe),
                node: Some(NodeState {
                    trace,
                    schema: builtin.schema().clone(),
                    bound: false,
                }),
                bindings: None,
                imports: buttons,
                fault: None,
                base: true,
                retiring: false,
            },
        );
    }

    /// Runs the ticks of this worker until `stop`, or until a source fails. A tick starts
    /// every `tick`, or at once if the last tick took longer.
    ///
    /// The ticks have the times 0, 1, 2, and so on. At each tick with time `t`, the worker:
    ///
    /// 1. polls the sources,
    /// 2. applies the commands that have arrived,
    /// 3. commits the sources at `t`,
    /// 4. runs every dataflow until it passes `t`,
    /// 5. compacts the sources, and reports the faults, the measures, and the end of the tick.
    ///
    /// At the end, the worker applies the commands that are still on their way, because every
    /// worker must build the same dataflows. Then it closes all its inputs, and it runs until
    /// every dataflow finishes, because other workers can wait for it inside a tick.
    ///
    /// # Errors
    ///
    /// Returns the first error of a source. The error also stops `stop`, so that every worker
    /// of the group stops.
    pub fn run(
        &mut self,
        worker: &mut Worker,
        stop: &StopSignal,
        tick: Duration,
    ) -> Result<(), SourceError> {
        stop.register();
        let _stop_on_panic = StopOnPanic(stop);
        let mut result = Ok(());
        let mut time: Time = 0;
        let mut next = Instant::now();
        'ticks: while !stop.is_stopped() {
            let started = Instant::now();
            for source in &mut self.sources {
                if let Err(e) = source.poll() {
                    stop.stop();
                    result = Err(e);
                    break 'ticks;
                }
            }
            self.apply(worker, time);
            self.advance(time);
            for source in &mut self.sources {
                source.commit(time);
            }
            // The rest of a tick often waits for other workers. Timely wakes this worker when
            // their messages or their progress arrive, and a stop wakes it too.
            worker.step_or_park_while(None, || {
                !stop.is_stopped()
                    && (self.source_probe.less_than(&(time + 1)) || self.behind(time))
            });
            if stop.is_stopped() {
                break;
            }
            for source in &mut self.sources {
                source.compact(time);
            }
            self.done(time);
            metrics::histogram!("diff_table_tick_seconds").record(started.elapsed());
            time += 1;
            // Wait for the next tick, and serve the other workers while we wait.
            next += tick;
            loop {
                let now = Instant::now();
                if now >= next {
                    // A slow tick does not make the next ticks run back to back.
                    next = now;
                    break;
                }
                if stop.is_stopped() {
                    break;
                }
                worker.step_or_park(Some(next - now));
            }
        }
        self.apply_last(worker, time);
        self.close();
        for source in &mut self.sources {
            source.close();
        }
        while !(self.source_probe.done() && self.finished()) {
            worker.step();
        }
        result
    }

    /// Applies the commands that have arrived. `time` is the time of the inputs of this tick.
    fn apply(&mut self, worker: &mut Worker, time: Time) {
        let commands = self.control.commands();
        self.run_commands(worker, time, commands);
        self.retire(worker);
    }

    /// Applies the commands that are still on their way, when the worker stops. It steps the
    /// worker until every command of every worker has arrived.
    fn apply_last(&mut self, worker: &mut Worker, time: Time) {
        let commands = self.control.close_commands();
        self.run_commands(worker, time, commands);
        while !self.control.delivered() {
            worker.step();
            let commands = self.control.commands();
            self.run_commands(worker, time, commands);
        }
        self.retire(worker);
    }

    fn run_commands(&mut self, worker: &mut Worker, time: Time, commands: Vec<Command>) {
        for command in commands {
            match command {
                Command::Build { node, plan, inputs } => {
                    let result = self
                        .build(worker, time, node, &plan, &inputs)
                        .map_err(|e| e.to_string());
                    self.control.report(Report::NodeBuilt {
                        node,
                        worker: self.index,
                        result,
                    });
                }
                Command::Export {
                    export,
                    node,
                    session,
                    scope,
                } => {
                    let result = self.export(worker, export, node, session, scope);
                    self.control.report(Report::ExportBuilt {
                        export,
                        worker: self.index,
                        result,
                    });
                }
                Command::Bind { node, updates } => self.bind(time, node, updates),
                Command::Drop(id) => self.drop_dataflow(id),
                Command::EndSession { session } => {
                    let _ = self.rows.send(ToSender::EndSession(session));
                }
            }
        }
    }

    /// Builds the view node `node` from `plan`. `inputs` gives the node of each source name of
    /// the plan.
    fn build(
        &mut self,
        worker: &mut Worker,
        time: Time,
        node: NodeId,
        plan: &Plan,
        inputs: &[(String, NodeId)],
    ) -> Result<NodeSchema, CompileError> {
        let mut imports = Vec::with_capacity(inputs.len());
        for (name, id) in inputs {
            let state = self
                .hosted
                .get(&Dataflow::Node(*id))
                .and_then(|h| h.node.as_ref())
                .ok_or_else(|| CompileError::NotRunning(name.clone()))?;
            // The coordinator checks this too, but it cannot when it sends the build before
            // the input reports its schema.
            if state.bound {
                return Err(CompileError::ReadsBound(name.clone()));
            }
            imports.push((name.clone(), state.trace.clone(), state.schema.clone()));
        }
        let dataflow = worker.next_dataflow_index();
        let probe = ProbeHandle::new();
        let fault = Fault::default();
        let dictionaries = &self.dictionaries;
        let built = worker.dataflow::<Time, _, _>(|scope| {
            let mut sources = HashMap::with_capacity(imports.len());
            let mut buttons = Vec::with_capacity(imports.len());
            for (name, mut trace, schema) in imports {
                let (arranged, button) = trace.import_core(scope, &name);
                buttons.push(button);
                sources.insert(name, InputNode { arranged, schema });
            }
            let (bindings, binding_rows) = if plan.params.is_empty() {
                (None, None)
            } else {
                let (mut input, rows) = scope.new_collection();
                input.advance_to(time);
                (Some(input), Some(rows))
            };
            let compiled = compile(plan, &sources, binding_rows.as_ref(), dictionaries, &fault)?;
            let schema = compiled.schema();
            let arranged = match compiled.output {
                Output::Arranged(arranged) => arranged,
                Output::Rows(rows) => arrange_rows(rows, "Node"),
            };
            arranged.stream.clone().probe_with(&probe);
            let state = NodeState {
                trace: arranged.trace,
                schema,
                bound: compiled.bound,
            };
            Ok::<_, CompileError>((state, compiled.ty.ordered, bindings, buttons))
        });
        let (state, ordered, bindings, imports) = match built {
            Ok(built) => built,
            Err(e) => {
                // Every worker fails in the same way, so every worker drops the dataflow.
                worker.drop_dataflow(dataflow);
                return Err(e);
            }
        };
        let reply = NodeSchema {
            columns: state.schema.clone(),
            bound: state.bound,
            ordered,
            params: plan.params.clone(),
        };
        self.hosted.insert(
            Dataflow::Node(node),
            Hosted {
                dataflow,
                probe: Some(probe),
                node: Some(state),
                bindings,
                imports,
                fault: Some((fault, false)),
                base: false,
                retiring: false,
            },
        );
        Ok(reply)
    }

    /// Builds the part of the export `export` on this worker. It sends the rows of `node` to
    /// the compute session `session`.
    fn export(
        &mut self,
        worker: &mut Worker,
        export_id: ExportId,
        node: NodeId,
        session: SessionId,
        scope: ExportScope,
    ) -> Result<(), String> {
        let state = self
            .hosted
            .get(&Dataflow::Node(node))
            .and_then(|h| h.node.as_ref())
            .ok_or_else(|| format!("the node {node} does not run on this worker"))?;
        if scope == ExportScope::Bindings && !state.bound {
            return Err(format!("the node {node} has no bindings to export"));
        }
        let mut trace = state.trace.clone();
        let spec = ExportSpec {
            export: export_id,
            session,
            scope,
            layout: Layout::new(state.schema.encodings()),
            worker: self.index,
        };
        let dataflow = worker.next_dataflow_index();
        let probe = ProbeHandle::new();
        let sender = self.rows.clone();
        let button = worker.dataflow::<Time, _, _>(|scope| {
            let (arranged, button) = trace.import_core(scope, "Export");
            export(arranged, spec, sender, &probe);
            button
        });
        self.hosted.insert(
            Dataflow::Export(export_id),
            Hosted {
                dataflow,
                probe: Some(probe),
                node: None,
                bindings: None,
                imports: vec![button],
                fault: None,
                base: false,
                retiring: false,
            },
        );
        Ok(())
    }

    /// Changes the bindings of `node` at `time`. Only worker 0 gives them to the dataflow, and
    /// the dataflow sends them to every worker.
    fn bind(&mut self, time: Time, node: NodeId, updates: Vec<(BindingId, BindingValues, i64)>) {
        if self.index != 0 {
            return;
        }
        let Some(input) = self
            .hosted
            .get_mut(&Dataflow::Node(node))
            .and_then(|h| h.bindings.as_mut())
        else {
            return;
        };
        let added = updates
            .iter()
            .filter(|(_, _, diff)| *diff > 0)
            .map(|(id, _, _)| *id)
            .collect();
        for (id, values, diff) in updates {
            input.update((id, values), diff);
        }
        self.control.report(Report::Bound {
            node,
            bindings: added,
            time,
        });
    }

    /// Starts to drop a node or an export: it closes the inputs of the dataflow and shuts down
    /// its imports. The dataflow goes when it finishes.
    fn drop_dataflow(&mut self, id: Dataflow) {
        let Some(h) = self.hosted.get_mut(&id) else {
            return;
        };
        if h.base {
            tracing::warn!(?id, "a base node does not drop");
            return;
        }
        h.retiring = true;
        h.bindings = None;
        h.node = None;
        h.imports.iter_mut().for_each(ShutdownButton::press);
    }

    /// Removes the dropped dataflows that have finished.
    fn retire(&mut self, worker: &mut Worker) {
        let meter = &self.meter;
        self.hosted.retain(|_, h| {
            let finished = h.retiring && h.probe.as_ref().is_some_and(ProbeHandle::done);
            if finished {
                worker.drop_dataflow(h.dataflow);
                meter.forget(h.dataflow);
            }
            !finished
        });
    }

    /// Moves the bindings inputs past `time`.
    fn advance(&mut self, time: Time) {
        for input in self.hosted.values_mut().filter_map(|h| h.bindings.as_mut()) {
            input.advance_to(time + 1);
            input.flush();
        }
    }

    /// Returns true while a dataflow has not passed `time`. Dropped dataflows do not count.
    fn behind(&self, time: Time) -> bool {
        self.hosted
            .values()
            .filter(|h| !h.retiring)
            .filter_map(|h| h.probe.as_ref())
            .any(|p| p.less_than(&(time + 1)))
    }

    /// Reports the end of the tick `time`: first each view node that failed in this tick, then
    /// the measures of each node, and then the end itself. It also compacts the arrangements
    /// to `time`.
    fn done(&mut self, time: Time) {
        for (id, h) in &mut self.hosted {
            if let (Dataflow::Node(node), Some((fault, reported)), false) =
                (id, h.fault.as_mut(), h.retiring)
                && !*reported
                && let Some(reason) = fault.reason()
            {
                *reported = true;
                // The coordinator counts the failure once, for all the workers.
                tracing::warn!(%node, %reason, "a view node failed");
                self.control.report(Report::Failed {
                    node: *node,
                    worker: self.index,
                    reason,
                });
            }
        }
        let nodes: Vec<_> = self
            .hosted
            .iter()
            .filter(|(_, h)| !h.retiring)
            .filter_map(|(id, h)| match id {
                Dataflow::Node(node) => Some((*node, self.meter.take(h.dataflow))),
                Dataflow::Export(_) => None,
            })
            .collect();
        if !nodes.is_empty() {
            self.control.report(Report::Measured {
                worker: self.index,
                nodes,
            });
        }
        for state in self.hosted.values_mut().filter_map(|h| h.node.as_mut()) {
            state
                .trace
                .set_logical_compaction(AntichainRef::new(&[time]));
            state
                .trace
                .set_physical_compaction(AntichainRef::new(&[time]));
        }
        self.control.report(Report::Done {
            worker: self.index,
            time,
        });
        self.control.flush();
    }

    /// Closes the bindings inputs and shuts down the imports, so that every dataflow can
    /// finish.
    fn close(&mut self) {
        for h in self.hosted.values_mut() {
            h.bindings = None;
            h.imports.iter_mut().for_each(ShutdownButton::press);
        }
        self.control.close();
    }

    /// Returns true when every dataflow has finished.
    fn finished(&self) -> bool {
        self.hosted
            .values()
            .filter_map(|h| h.probe.as_ref())
            .all(ProbeHandle::done)
    }
}

#[cfg(test)]
mod tests;
