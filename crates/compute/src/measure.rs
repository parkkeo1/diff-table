//! The measures of each dataflow on one worker: its busy time, and the records in its
//! arrangements.
//!
//! Timely logs an `OperatesEvent` for each operator, with its address, and a `ScheduleEvent`
//! when the root of a dataflow starts and stops. The roots of two dataflows never run at the
//! same time, and every operator of a dataflow runs inside its root. So the time between the
//! start and the stop of a root is the time of its dataflow. Differential logs the batches that
//! each arrangement adds, merges, and drops, so the records of each arrangement add up to the
//! dataflow that owns it.
//!
//! The loggers see each schedule of an operator and each batch of an arrangement, never a row.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use diff_table_link::Measure;
use differential_dataflow::logging::{DifferentialEvent, DifferentialEventBuilder};
use rustc_hash::FxHashMap;
use timely::logging::{StartStop, TimelyEvent, TimelyEventBuilder};
use timely::worker::Worker;

/// The measures of the dataflows of one worker. Clones share them.
///
/// The loggers of the worker and the node host both write to the measures, on the thread of
/// the worker. So they share them with an `Rc<RefCell<_>>`.
#[derive(Debug, Clone, Default)]
pub(crate) struct Meter(Rc<RefCell<Meters>>);

#[derive(Debug, Default)]
struct Meters {
    /// The dataflow of each operator.
    dataflow_of: FxHashMap<usize, usize>,
    /// The dataflow of each root operator.
    roots: FxHashMap<usize, usize>,
    /// The root that runs now, and when it started.
    running: Option<(usize, Duration)>,
    /// The busy time of each dataflow since the last [`Meter::take`].
    busy: FxHashMap<usize, Duration>,
    /// The records in the arrangements of each dataflow.
    records: FxHashMap<usize, i64>,
}

impl Meter {
    /// Installs the loggers on `worker`. Call it before the worker builds a dataflow, because a
    /// dataflow takes its loggers when the worker builds it.
    ///
    /// # Panics
    ///
    /// Panics if the worker has no log register. Every timely worker has one.
    pub(crate) fn install(worker: &mut Worker) -> Self {
        let meter = Self::default();
        let mut register = worker.log_register().expect("a worker has a log register");
        let m = meter.clone();
        register.insert::<TimelyEventBuilder, _>("timely", move |_, data| {
            let mut m = m.0.borrow_mut();
            for (time, event) in data.iter().flatten() {
                m.timely(*time, event);
            }
        });
        let m = meter.clone();
        register.insert::<DifferentialEventBuilder, _>("differential/arrange", move |_, data| {
            let mut m = m.0.borrow_mut();
            for (_, event) in data.iter().flatten() {
                m.differential(event);
            }
        });
        meter
    }

    /// Returns the measure of `dataflow`: its busy time since the last call, and its records
    /// now.
    pub(crate) fn take(&self, dataflow: usize) -> Measure {
        let mut m = self.0.borrow_mut();
        Measure {
            busy: m.busy.remove(&dataflow).unwrap_or_default(),
            records: m.records.get(&dataflow).copied().unwrap_or_default(),
        }
    }

    /// Forgets a dropped dataflow.
    pub(crate) fn forget(&self, dataflow: usize) {
        let mut m = self.0.borrow_mut();
        m.dataflow_of.retain(|_, d| *d != dataflow);
        m.roots.retain(|_, d| *d != dataflow);
        m.busy.remove(&dataflow);
        m.records.remove(&dataflow);
    }
}

impl Meters {
    fn timely(&mut self, time: Duration, event: &TimelyEvent) {
        match event {
            TimelyEvent::Operates(o) => {
                if let Some(&dataflow) = o.addr.first() {
                    self.dataflow_of.insert(o.id, dataflow);
                    if o.addr.len() == 1 {
                        self.roots.insert(o.id, dataflow);
                    }
                }
            }
            TimelyEvent::Schedule(s) => {
                let Some(&dataflow) = self.roots.get(&s.id) else {
                    return;
                };
                match s.start_stop {
                    StartStop::Start if self.running.is_none() => {
                        self.running = Some((s.id, time));
                    }
                    StartStop::Stop if self.running.is_some_and(|(id, _)| id == s.id) => {
                        let (_, start) = self.running.take().expect("a root runs");
                        *self.busy.entry(dataflow).or_default() += time.saturating_sub(start);
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }

    fn differential(&mut self, event: &DifferentialEvent) {
        let (operator, change) = match event {
            DifferentialEvent::Batch(b) => (b.operator, signed(b.length)),
            DifferentialEvent::Merge(m) => match m.complete {
                Some(done) => (
                    m.operator,
                    signed(done) - signed(m.length1) - signed(m.length2),
                ),
                None => return,
            },
            DifferentialEvent::Drop(d) => (d.operator, -signed(d.length)),
            _ => return,
        };
        if let Some(&dataflow) = self.dataflow_of.get(&operator) {
            *self.records.entry(dataflow).or_default() += change;
        }
    }
}

fn signed(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}
