//! The control dataflow: it copies each command to every worker, in order, and brings the
//! reports of every worker back to worker 0.
//!
//! The coordinator sends its numbered commands only to the worker group of timely worker 0.
//! Every worker builds the control dataflow when it starts. Worker 0 gives each command to the
//! dataflow, which makes one copy for each worker and sends each copy to its worker. Each
//! worker keeps its copies in a queue, and the node host applies them in order. Reports go the
//! other way: each worker gives its reports to the dataflow, which sends them to worker 0, and
//! worker 0 sends them to the coordinator.
//!
//! Timely keeps the order of the messages from one worker to another. So the commands reach
//! each worker in the order of their numbers, and the reports of one worker reach the
//! coordinator in the order that the worker made them. The DDIR server in differential's
//! repository sends its commands in the same way.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt;
use std::rc::Rc;

use diff_table_link::{Command, Report};
use timely::container::CapacityContainerBuilder;
use timely::dataflow::ProbeHandle;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::core::unordered_input::UnorderedHandle;
use timely::dataflow::operators::core::{Map, UnorderedInput};
use timely::dataflow::operators::generic::Operator;
use timely::dataflow::operators::{ActivateCapability, Exchange, Probe};
use timely::worker::Worker;

use crate::trace::Time;

/// A command with its number.
pub type Numbered = (u64, Command);

/// The end of the cluster link that worker 0 holds: the commands of the coordinator, in the
/// order of their numbers, and the reports of all the workers.
///
/// The worker group bridges these channels to its cluster link.
#[derive(Debug)]
pub struct ControlLink {
    /// The commands, with their numbers.
    pub commands: flume::Receiver<Numbered>,
    /// The reports.
    pub reports: flume::Sender<Report>,
}

/// An input of the control dataflow, with its capability. The control dataflow never advances
/// its time, because its data needs only order, not progress.
type Input<D> = (
    UnorderedHandle<Time, CapacityContainerBuilder<Vec<D>>>,
    ActivateCapability<Time>,
);

/// The part of the control dataflow on one worker.
pub(crate) struct Control {
    /// The commands of the coordinator, on worker 0 only.
    link: Option<flume::Receiver<Numbered>>,
    /// The input of the commands. Only worker 0 gives to it.
    commands: Option<Input<Numbered>>,
    /// The commands that reached this worker and wait for the node host.
    queue: Rc<RefCell<VecDeque<Numbered>>>,
    /// Done when every worker has closed its command input and every command has arrived.
    delivered: ProbeHandle<Time>,
    /// The number of the next command.
    next: u64,
    /// The input of the reports of this worker.
    reports: Option<Input<Report>>,
    /// The reports that wait for the next [`Control::flush`].
    outgoing: Vec<Report>,
}

impl fmt::Debug for Control {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Control")
            .field("next", &self.next)
            .field("outgoing", &self.outgoing.len())
            .finish_non_exhaustive()
    }
}

impl Control {
    /// Builds the part of the control dataflow on `worker`. `link` is the end of the cluster
    /// link on worker 0, and `None` on every other worker.
    ///
    /// # Panics
    ///
    /// Panics if worker 0 has no link, or if another worker has one.
    pub(crate) fn build(worker: &mut Worker, link: Option<ControlLink>) -> Self {
        assert_eq!(
            link.is_some(),
            worker.index() == 0,
            "worker 0 holds the control link, and no other worker does"
        );
        let peers = worker.peers();
        let queue = Rc::new(RefCell::new(VecDeque::new()));
        let delivered = ProbeHandle::new();
        let (commands_in, reports_out) = match link {
            Some(ControlLink { commands, reports }) => (Some(commands), Some(reports)),
            None => (None, None),
        };
        let (commands, reports) = worker.dataflow::<Time, _, _>(|scope| {
            let (commands, stream) =
                scope.new_unordered_input::<CapacityContainerBuilder<Vec<Numbered>>>();
            let into = Rc::clone(&queue);
            stream
                .flat_map(move |c: Numbered| (0..peers).map(move |w| (w, c.clone())))
                .container::<Vec<(usize, Numbered)>>()
                .exchange(|(w, _)| u64::try_from(*w).expect("a worker index fits in u64"))
                .probe_with(&delivered)
                .sink(Pipeline, "Commands", move |(input, _)| {
                    input.for_each(|_, data| {
                        into.borrow_mut().extend(data.drain(..).map(|(_, c)| c));
                    });
                });
            let (reports, stream) =
                scope.new_unordered_input::<CapacityContainerBuilder<Vec<Report>>>();
            stream
                .exchange(|_| 0)
                .sink(Pipeline, "Reports", move |(input, _)| {
                    input.for_each(|_, data| {
                        for report in data.drain(..) {
                            // Only worker 0 gets reports. The coordinator may be gone, and
                            // then nobody reads them.
                            if let Some(out) = &reports_out {
                                let _ = out.send(report);
                            }
                        }
                    });
                });
            (commands, reports)
        });
        Self {
            link: commands_in,
            commands: Some(commands),
            queue,
            delivered,
            next: 0,
            reports: Some(reports),
            outgoing: Vec::new(),
        }
    }

    /// Gives the commands that wait on the link to the control dataflow (worker 0 only). Then
    /// returns the commands that have reached this worker, in order.
    ///
    /// # Panics
    ///
    /// Panics if a command is missing or out of order. Only a bug in the coordinator, the link,
    /// or this dataflow can cause it.
    pub(crate) fn commands(&mut self) -> Vec<Command> {
        if let (Some(link), Some((input, capability))) = (&self.link, &mut self.commands) {
            let mut waiting = link.try_iter().peekable();
            if waiting.peek().is_some() {
                let mut handle = input.activate();
                let mut session = handle.session(capability);
                for command in waiting {
                    session.give(command);
                }
            }
        }
        let mut queue = self.queue.borrow_mut();
        let mut out = Vec::with_capacity(queue.len());
        for (number, command) in queue.drain(..) {
            assert_eq!(
                number, self.next,
                "commands arrive in the order of their numbers"
            );
            self.next += 1;
            out.push(command);
        }
        out
    }

    /// Keeps a report until the next [`Control::flush`].
    pub(crate) fn report(&mut self, report: Report) {
        self.outgoing.push(report);
    }

    /// Gives the kept reports to the control dataflow, in the order of [`Control::report`].
    pub(crate) fn flush(&mut self) {
        if self.outgoing.is_empty() {
            return;
        }
        if let Some((input, capability)) = &mut self.reports {
            let mut handle = input.activate();
            let mut session = handle.session(capability);
            for report in self.outgoing.drain(..) {
                session.give(report);
            }
        }
    }

    /// Closes the command input, after worker 0 gives the last commands of the link. After
    /// this, step the worker and apply [`Control::commands`] until [`Control::delivered`].
    pub(crate) fn close_commands(&mut self) -> Vec<Command> {
        let commands = self.commands();
        self.commands = None;
        commands
    }

    /// Returns true when every worker has closed its command input and every command has
    /// arrived.
    pub(crate) fn delivered(&self) -> bool {
        self.delivered.done()
    }

    /// Sends the last reports and closes the inputs, so that the control dataflow can finish.
    pub(crate) fn close(&mut self) {
        self.flush();
        self.commands = None;
        self.reports = None;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};

    use diff_table_link::{Dataflow, NodeId, Report};

    use super::*;

    #[test]
    fn every_worker_gets_every_command_in_order_and_reports_reach_worker_0() {
        let workers = 3;
        let (commands_tx, commands) = flume::unbounded();
        let (reports, reports_rx) = flume::unbounded();
        let link = std::sync::Mutex::new(Some(ControlLink { commands, reports }));
        for seq in 0..5 {
            commands_tx
                .send((seq, Command::Drop(Dataflow::Node(NodeId::new(seq)))))
                .expect("the receiver is open");
        }
        let barrier = Arc::new(Barrier::new(workers));
        let guards = timely::execute(timely::Config::process(workers), move |worker| {
            let link = (worker.index() == 0).then(|| {
                link.lock()
                    .expect("no worker panics while it holds the lock")
                    .take()
                    .expect("only worker 0 takes the link")
            });
            let mut control = Control::build(worker, link);
            let mut got = Vec::new();
            while got.len() < 5 {
                worker.step();
                got.extend(control.commands());
            }
            for command in &got {
                let Command::Drop(Dataflow::Node(node)) = command else {
                    unreachable!("the test sends only drops");
                };
                control.report(Report::Done {
                    worker: worker.index(),
                    time: node.get(),
                });
            }
            control.flush();
            barrier.wait();
            control.close_commands();
            control.close();
            while !control.delivered() {
                worker.step();
            }
            while worker.step() {}
            got
        })
        .expect("the workers start");
        for got in guards.join() {
            let got = got.expect("no worker panics");
            let want: Vec<Command> = (0..5)
                .map(|n| Command::Drop(Dataflow::Node(NodeId::new(n))))
                .collect();
            assert_eq!(got, want);
        }
        let mut times: Vec<Vec<u64>> = vec![Vec::new(); workers];
        for report in reports_rx.try_iter() {
            let Report::Done { worker, time } = report else {
                unreachable!("the workers send only done reports");
            };
            times[worker].push(time);
        }
        // The reports of each worker come in the order that the worker made them.
        assert_eq!(times, vec![vec![0, 1, 2, 3, 4]; workers]);
    }
}
