//! The cross of the rows of a node with the bindings of its view, with no copy of the rows.
//!
//! A view whose filter or aggregation reads a parameter computes its rows once for each
//! binding. The [`cross`] operator does this on the arrangement that the rows already have, for
//! example the arrangement of a source node. Each worker keeps every binding, and it crosses
//! the rows of its own keys with them. There are two kinds of change:
//!
//! - A change to the rows at time `t` meets the bindings from before `t`.
//! - A new or removed binding at time `t` meets the rows at `t`, which the operator reads from
//!   the shared trace.
//!
//! Together, these give every change to the cross product once. The operator holds the batches
//! of the arrangement until the bindings pass their times, and then it reads them in place. So
//! it copies no key and no row, and its memory grows with the bindings, not with the rows.
//!
//! A **bound** input already has a binding ID at the start of each key, for example the rows
//! of an earlier cross. Each of its rows meets only that binding, and a binding reads only the
//! keys that start with its ID. The rows stay on their worker, and only the bindings move.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::rc::Rc;

use crate::data::DataType;
use crate::plan::{BindingId, BindingValues, Literal, ParamError};
use differential_dataflow::AsCollection;
use differential_dataflow::collection::VecCollection;
use differential_dataflow::consolidation::consolidate;
use differential_dataflow::operators::arrange::arrangement::Arranged;
use differential_dataflow::trace::{Cursor, Navigable, TraceReader};
use rustc_hash::FxHashMap;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::operator::Operator;
use timely::dataflow::operators::vec::Broadcast;
use timely::progress::frontier::{AntichainRef, MutableAntichain};

use super::eval::V;
use crate::compute::fault::Fault;
use crate::compute::trace::{Diff, RowBatch, RowTrace, Time};

/// The bindings of a view: `(id, values)` pairs that come and go over time.
pub type Bindings<'s> = VecCollection<'s, Time, (BindingId, BindingValues), Diff>;

/// The logic of a node that runs on each row, once for each binding of the row.
pub(crate) trait RowLogic: 'static {
    /// What the logic makes from one row.
    type Out: differential_dataflow::Data;

    /// Runs on the row `row` with the key `key` and the parameter values `params`. If `prefix`
    /// has a binding ID, the output key starts with it.
    fn apply(
        &mut self,
        prefix: Option<BindingId>,
        key: &[u8],
        row: &[u8],
        params: &[V<'static>],
    ) -> Option<Self::Out>;

    /// Runs on a row with no binding, and owns its key, so that it can move the key into the
    /// output.
    fn apply_owned(&mut self, key: Vec<u8>, row: &[u8]) -> Option<Self::Out> {
        self.apply(None, &key, row, &[])
    }
}

/// Row logic that runs inside the fault of its view: a panic gives no output and fails the
/// view.
pub(crate) struct Guarded<L> {
    pub(crate) logic: L,
    pub(crate) fault: Fault,
}

impl<L: RowLogic> RowLogic for Guarded<L> {
    type Out = L::Out;

    fn apply(
        &mut self,
        prefix: Option<BindingId>,
        key: &[u8],
        row: &[u8],
        params: &[V<'static>],
    ) -> Option<Self::Out> {
        let logic = &mut self.logic;
        self.fault
            .run(|| logic.apply(prefix, key, row, params))
            .flatten()
    }

    fn apply_owned(&mut self, key: Vec<u8>, row: &[u8]) -> Option<Self::Out> {
        let logic = &mut self.logic;
        self.fault.run(|| logic.apply_owned(key, row)).flatten()
    }
}

/// Returns the values of a binding, as the evaluator reads them. `types` are the types of the
/// parameters. An enum value becomes the index of its symbol, so a row never compares text.
///
/// # Errors
///
/// Returns an error if the bytes are not encoded values. Only a bad peer can send them.
pub(crate) fn decode_params(
    values: &BindingValues,
    types: &[DataType],
) -> Result<Vec<V<'static>>, ParamError> {
    let literals = values.decode()?;
    Ok(literals
        .into_iter()
        .zip(types)
        .map(|(l, t)| match (l, t) {
            (Literal::Null, _) => V::Null,
            (Literal::Boolean(b), _) => V::Bool(b),
            #[allow(clippy::cast_precision_loss)]
            (Literal::Int(i), t) if t.is_float() => V::Float(i as f64),
            (Literal::Int(i), _) => V::Int(i),
            (Literal::Float(f), _) => V::Float(f),
            (Literal::String(s), DataType::Enum(symbols)) => {
                symbols.iter().position(|x| *x == s).map_or(V::Null, |i| {
                    V::Int(i64::try_from(i).expect("an enum has fewer than 2^63 symbols"))
                })
            }
            (Literal::String(s), _) => V::Str(Cow::Owned(s.into_bytes())),
        })
        .collect())
}

/// One binding that a worker keeps: its count and its parameter values.
struct Binding {
    count: Diff,
    params: Vec<V<'static>>,
}

/// A batch of the input that waits for the bindings to pass its times.
struct Held {
    cap: Capability<Time>,
    batch: Rc<RowBatch>,
    /// The first time of the batch that the operator has not read yet.
    next: Time,
    /// The end of the times of the batch, or `Time::MAX` if the times have no end.
    upper: Time,
}

/// The changes to the bindings at one time.
type Changes = (Capability<Time>, Vec<((BindingId, BindingValues), Diff)>);

/// Returns the first time that `frontier` has not passed, or `Time::MAX` if it passed every
/// time. The operator uses `Time::MAX` for "no end", because no tick reaches it.
fn first(frontier: &MutableAntichain<Time>) -> Time {
    frontier
        .frontier()
        .iter()
        .copied()
        .min()
        .unwrap_or(Time::MAX)
}

/// Returns the binding ID at the start of a bound key.
fn binding_of(key: &[u8]) -> BindingId {
    let id = key
        .first_chunk::<8>()
        .expect("a bound key starts with a binding ID");
    BindingId::new(u64::from_be_bytes(*id))
}

/// Runs `logic` on each pair of a row of `arranged` and a binding of `bindings`, with the
/// parameter values of the binding. The output key starts with the binding ID. `types` are the
/// types of the parameters, in the order of the values of a binding.
///
/// If `bound`, the keys of `arranged` already start with a binding ID. Each row then meets only
/// that binding, and its output key is its own key.
pub(crate) fn cross<'s, L: RowLogic>(
    arranged: Arranged<'s, RowTrace>,
    bindings: &Bindings<'s>,
    types: Rc<[DataType]>,
    bound: bool,
    mut logic: L,
    fault: Fault,
) -> VecCollection<'s, Time, L::Out, Diff> {
    let prefix = move |id: BindingId| if bound { None } else { Some(id) };
    let bindings = bindings.inner.clone().broadcast();
    let mut trace = Some(arranged.trace);
    arranged
        .stream
        .binary_frontier(bindings, Pipeline, Pipeline, "Cross", move |_, _| {
            let mut held: Vec<Held> = Vec::new();
            let mut changes: BTreeMap<Time, Changes> = BTreeMap::new();
            let mut kept: FxHashMap<BindingId, Binding> = FxHashMap::default();
            let mut times: Vec<(Time, Diff)> = Vec::new();
            move |(rows_in, rows_frontier), (bindings_in, bindings_frontier), output| {
                rows_in.for_each(|cap, data| {
                    for span in data.drain(..) {
                        let next = span.lower().elements().iter().copied().min().unwrap_or(0);
                        let upper = span
                            .upper()
                            .elements()
                            .iter()
                            .copied()
                            .min()
                            .unwrap_or(Time::MAX);
                        let (Some(batch), Some(cap)) = (span.inner, cap.retain_least(0)) else {
                            continue;
                        };
                        held.push(Held {
                            cap,
                            batch,
                            next,
                            upper,
                        });
                    }
                });
                bindings_in.for_each(|cap, data| {
                    for (binding, t, diff) in data.drain(..) {
                        changes
                            .entry(t)
                            .or_insert_with(|| (cap.delayed(&t, 0), Vec::new()))
                            .1
                            .push((binding, diff));
                    }
                });

                // Both inputs have passed every time before `ready`.
                let ready = first(rows_frontier).min(first(bindings_frontier));
                loop {
                    // The next change to the bindings that is ready, if any. The rows up to and
                    // including its time meet the bindings from before it.
                    let next_change = changes
                        .first_key_value()
                        .map(|(t, _)| *t)
                        .filter(|t| *t < ready);
                    let end = next_change.map_or(ready, |t| t + 1);
                    for h in &mut held {
                        let stop = h.upper.min(end);
                        if stop <= h.next {
                            continue;
                        }
                        let mut session = output.session(&h.cap);
                        let batch = &*h.batch;
                        let mut cursor = batch.cursor();
                        while let Some(key) = cursor.get_key(batch) {
                            let only = bound.then(|| binding_of(key));
                            while let Some(row) = cursor.get_val(batch) {
                                times.clear();
                                cursor.map_times(batch, |&t, &d| {
                                    if h.next <= t && t < stop {
                                        times.push((t, d));
                                    }
                                });
                                if !times.is_empty() {
                                    let mut meet = |id: BindingId, b: &Binding| {
                                        let out = logic.apply(prefix(id), key, row, &b.params);
                                        // Usually one time changes, so the row moves into
                                        // the last give with no clone.
                                        if let Some(out) = out
                                            && let Some((&(t, d), rest)) = times.split_last()
                                        {
                                            for &(t, d) in rest {
                                                session.give((out.clone(), t, d * b.count));
                                            }
                                            session.give((out, t, d * b.count));
                                        }
                                    };
                                    match only {
                                        Some(id) => {
                                            if let Some(b) = kept.get(&id) {
                                                meet(id, b);
                                            }
                                        }
                                        None => kept.iter().for_each(|(id, b)| meet(*id, b)),
                                    }
                                }
                                cursor.step_val(batch);
                            }
                            cursor.step_key(batch);
                        }
                        h.next = stop;
                    }
                    held.retain(|h| h.next < h.upper);

                    let Some(t) = next_change else {
                        break;
                    };
                    let (cap, mut pending) = changes.remove(&t).expect("the first change exists");
                    // New and removed bindings meet the rows at `t`, which include the new
                    // rows.
                    consolidate(&mut pending);
                    let mut session = output.session(&cap);
                    for ((id, values), diff) in pending {
                        let params = match kept.get(&id) {
                            Some(b) => b.params.clone(),
                            None => match decode_params(&values, &types) {
                                Ok(params) => params,
                                Err(e) => {
                                    fault.fail(format!(
                                        "the values of binding {id} do not decode: {e}"
                                    ));
                                    continue;
                                }
                            },
                        };
                        if let Some(trace) = trace.as_mut() {
                            let mut batches = Vec::new();
                            trace.map_spans(|span| batches.extend(span.inner.clone()));
                            // A bound input has the keys of a binding together, in key order.
                            let start = id.get().to_be_bytes();
                            for batch in &batches {
                                let mut cursor = batch.cursor();
                                if bound {
                                    cursor.seek_key(batch, &start[..]);
                                }
                                while let Some(key) = cursor.get_key(batch) {
                                    if bound && !key.starts_with(&start) {
                                        break;
                                    }
                                    while let Some(row) = cursor.get_val(batch) {
                                        let mut count = 0;
                                        cursor.map_times(batch, |&u, &d| {
                                            if u <= t {
                                                count += d;
                                            }
                                        });
                                        if count != 0
                                            && let Some(out) =
                                                logic.apply(prefix(id), key, row, &params)
                                        {
                                            session.give((out, t, count * diff));
                                        }
                                        cursor.step_val(batch);
                                    }
                                    cursor.step_key(batch);
                                }
                            }
                        }
                        let b = kept.entry(id).or_insert(Binding { count: 0, params });
                        b.count += diff;
                        if b.count == 0 {
                            kept.remove(&id);
                        }
                    }
                }

                // A change to the bindings at time `t` reads the rows at `t`, so the trace keeps
                // the times from the first time that an input has not passed.
                if ready == Time::MAX {
                    trace = None;
                } else if let Some(trace) = trace.as_mut() {
                    trace.set_logical_compaction(AntichainRef::new(&[ready]));
                    trace.set_physical_compaction(AntichainRef::new(&[ready]));
                }
            }
        })
        .as_collection()
}
