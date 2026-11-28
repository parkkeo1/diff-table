//! Upserts into an arrangement of rows by key.
//!
//! An [`Upserter`] owns a differential input and its arrangement by key. A source pushes
//! `(key, Some(row))` to replace the row of a key, or `(key, None)` to delete the key. At the
//! end of a tick, [`Upserter::commit`] keeps only the latest record of each key, finds the
//! current row of the key in the arrangement, and sends the change from the old row to the new
//! row. Views read the same arrangement, so the rows have no second copy.
//!
//! The arrangement does not move rows between workers. Each worker holds the keys that its
//! part of the source reads, so all the records of a key must go to the same worker, as the
//! [source contract](super) requires.
//!
//! # Example
//!
//! ```
//! use diff_table_compute::source::Upserter;
//!
//! timely::execute_directly(|worker| {
//!     let mut up = worker.dataflow::<u64, _, _>(|scope| Upserter::build(scope, "events").0);
//!     up.push(b"k1", Some(b"row 1"));
//!     up.push(b"k1", Some(b"row 2")); // Only the latest record of a key counts.
//!     up.commit();
//!     assert_eq!(up.time(), 1);
//!     up.close();
//! });
//! ```

use differential_dataflow::operators::arrange::arrangement::{Arranged, arrange_core};
use differential_dataflow::trace::TraceReader;
use differential_dataflow::trace::cursor::{Cursor, cursor_list};
use timely::container::CapacityContainerBuilder;
use timely::dataflow::Scope;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::core::input::{Handle, Input};
use timely::progress::frontier::AntichainRef;

use crate::trace::{Row, RowBatcher, RowSpine, RowTrace, Time, Updates};

/// The input of row changes.
type RowInput = Handle<Time, CapacityContainerBuilder<Updates>>;

/// The records of one tick. The keys are in one buffer. Each new row is a [`Row`] at once,
/// because that is the form in which the arrangement keeps it.
#[derive(Debug, Default)]
struct Records {
    keys: Vec<u8>,
    /// For each record: where its key starts, where its key ends, and its row. A delete has
    /// no row.
    entries: Vec<(usize, usize, Option<Row>)>,
}

/// Returns the key of record `i`.
fn key_of<'a>(keys: &'a [u8], entries: &[(usize, usize, Option<Row>)], i: usize) -> &'a [u8] {
    let (start, end, _) = entries[i];
    &keys[start..end]
}

/// One worker's part of an upserted collection.
pub struct Upserter {
    input: Option<RowInput>,
    trace: RowTrace,
    records: Records,
    /// The positions of the records, sorted by key. It is kept between ticks for its memory.
    order: Vec<usize>,
    /// The changes of a tick. It is kept between ticks for its memory.
    changes: Updates,
}

impl std::fmt::Debug for Upserter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Upserter")
            .field("pending", &self.pending())
            .finish_non_exhaustive()
    }
}

impl Upserter {
    /// Builds the input and its arrangement in `scope`. Views read the returned arrangement.
    pub fn build<'scope>(
        scope: Scope<'scope, Time>,
        name: &str,
    ) -> (Self, Arranged<'scope, RowTrace>) {
        let (input, changes) = scope.new_input::<Updates>();
        let arranged =
            arrange_core::<_, _, RowBatcher, RowSpine>(changes, Pipeline, name, RowBatcher::new);
        let upserter = Self {
            input: Some(input),
            trace: arranged.trace.clone(),
            records: Records::default(),
            order: Vec::new(),
            changes: Updates::new(),
        };
        (upserter, arranged)
    }

    /// Adds a record to the current tick: a new row for `key`, or `None` to delete the key.
    /// The upserter copies the bytes, so the caller can reuse its buffers. The copy of the row
    /// is the one allocation for each record.
    pub fn push(&mut self, key: &[u8], row: Option<&[u8]>) {
        let r = &mut self.records;
        let start = r.keys.len();
        r.keys.extend_from_slice(key);
        r.entries.push((start, r.keys.len(), row.map(Row::from)));
    }

    /// Returns the number of records in the current tick.
    #[must_use]
    pub fn pending(&self) -> usize {
        self.records.entries.len()
    }

    /// Returns the time of the next commit.
    ///
    /// # Panics
    ///
    /// Panics after [`Upserter::close`].
    #[must_use]
    pub fn time(&self) -> Time {
        *self.input.as_ref().expect("the upserter is open").time()
    }

    /// Sends the changes of the current tick at the time of the input, and then moves the
    /// input to the next time.
    ///
    /// The arrangement must be complete up to the time of the input. So the caller must step
    /// the worker until a probe on the arrangement passes the time of the last commit.
    ///
    /// # Panics
    ///
    /// Panics after [`Upserter::close`], or if the arrangement is not complete up to the time
    /// of the input.
    pub fn commit(&mut self) {
        let input = self.input.as_mut().expect("the upserter is open");
        let time = *input.time();
        let Records { keys, entries } = &mut self.records;

        // The latest record of each key. The stable sort keeps the records of a key in order.
        self.order.clear();
        self.order.extend(0..entries.len());
        self.order
            .sort_by(|&a, &b| key_of(keys, entries, a).cmp(key_of(keys, entries, b)));
        self.order.dedup_by(|later, earlier| {
            let same = key_of(keys, entries, *later) == key_of(keys, entries, *earlier);
            if same {
                *earlier = *later;
            }
            same
        });

        // The old rows come from the arrangement. The keys are in order, so the cursor only
        // moves forward. The changes go out in order by key and row, so the batcher does not
        // sort them.
        let batches = self
            .trace
            .batches_through(AntichainRef::new(&[time]))
            .expect("the arrangement is complete up to the time of the input");
        let (mut cursor, storage) = cursor_list(batches);
        let changes = &mut self.changes;
        changes.clear();
        for &i in &self.order {
            let key = key_of(keys, entries, i);
            // The record moves its row into the changes, with no clone.
            let mut new = entries[i].2.take();
            cursor.seek_key(&storage, key);
            if cursor.get_key(&storage) == Some(key) {
                while let Some(old) = cursor.get_val(&storage) {
                    let mut count = 0;
                    cursor.map_times(&storage, |_, diff| count += *diff);
                    if let Some(row) = new.take_if(|row| row[..] <= old[..]) {
                        if row[..] == old[..] {
                            // The key keeps this row, so one copy stays.
                            count -= 1;
                        } else {
                            changes.push(key, row, time, 1);
                        }
                    }
                    if count != 0 {
                        // The retraction shares the old row.
                        changes.push(key, Row::clone(old), time, -count);
                    }
                    cursor.step_val(&storage);
                }
            }
            if let Some(row) = new {
                changes.push(key, row, time, 1);
            }
        }
        input.send_batch(changes);
        input.advance_to(time + 1);
        keys.clear();
        entries.clear();
    }

    /// Lets the arrangement forget the history before `time`. Call it after the probe passes
    /// the last commit, with the time of that commit.
    pub fn compact(&mut self, time: Time) {
        self.trace
            .set_logical_compaction(AntichainRef::new(&[time]));
        self.trace
            .set_physical_compaction(AntichainRef::new(&[time]));
    }

    /// Closes the input. The arrangement stays readable through [`Upserter::trace`].
    pub fn close(&mut self) {
        self.input.take();
    }

    /// Returns the arrangement of rows by key.
    pub fn trace(&mut self) -> &mut RowTrace {
        &mut self.trace
    }
}

#[cfg(test)]
mod tests {
    use differential_dataflow::trace::cursor::{Cursor, cursor_list};
    use timely::dataflow::ProbeHandle;
    use timely::dataflow::operators::Probe;
    use timely::progress::Antichain;

    use super::*;

    /// The rows of the arrangement with their counts, in order by key.
    pub(crate) fn contents(trace: &mut RowTrace) -> Vec<(Vec<u8>, Vec<u8>, i64)> {
        let mut upper = Antichain::new();
        trace.read_upper(&mut upper);
        let batches = trace.batches_through(upper.borrow()).expect("complete");
        let (mut cursor, storage) = cursor_list(batches);
        let mut out = Vec::new();
        while let Some(key) = cursor.get_key(&storage) {
            while let Some(row) = cursor.get_val(&storage) {
                let mut count = 0;
                cursor.map_times(&storage, |_, d| count += *d);
                if count != 0 {
                    out.push((key.to_vec(), row.to_vec(), count));
                }
                cursor.step_val(&storage);
            }
            cursor.step_key(&storage);
        }
        out
    }

    fn row(key: &str, v: &str) -> (Vec<u8>, Vec<u8>, i64) {
        (key.as_bytes().to_vec(), v.as_bytes().to_vec(), 1)
    }

    #[test]
    fn upserts_deletes_and_repeats_in_a_tick() {
        timely::execute_directly(|worker| {
            let probe = ProbeHandle::new();
            let mut up = worker.dataflow::<Time, _, _>(|scope| {
                let (up, arranged) = Upserter::build(scope, "Rows");
                arranged.stream.probe_with(&probe);
                up
            });
            let tick = |worker: &mut timely::worker::Worker,
                        up: &mut Upserter,
                        records: &[(&str, Option<&str>)]| {
                for (k, v) in records {
                    up.push(k.as_bytes(), v.map(str::as_bytes));
                }
                let t = up.time();
                up.commit();
                worker.step_while(|| probe.less_than(&(t + 1)));
                up.compact(t);
            };

            tick(
                worker,
                &mut up,
                &[("a", Some("a1")), ("b", Some("b1")), ("c", Some("c1"))],
            );
            assert_eq!(
                contents(up.trace()),
                [row("a", "a1"), row("b", "b1"), row("c", "c1")]
            );

            // Replace a, delete b, and delete a key that does not exist.
            tick(
                worker,
                &mut up,
                &[("a", Some("a2")), ("b", None), ("zz", None)],
            );
            assert_eq!(contents(up.trace()), [row("a", "a2"), row("c", "c1")]);

            // Repeats in one tick: only the latest record counts.
            tick(
                worker,
                &mut up,
                &[
                    ("c", Some("c2")),
                    ("c", Some("c3")),
                    ("a", None),
                    ("a", Some("a0")),
                    ("d", Some("d1")),
                    ("d", None),
                ],
            );
            assert_eq!(contents(up.trace()), [row("a", "a0"), row("c", "c3")]);

            // The same row again changes nothing, and an empty tick changes nothing.
            tick(worker, &mut up, &[("c", Some("c3"))]);
            tick(worker, &mut up, &[]);
            assert_eq!(contents(up.trace()), [row("a", "a0"), row("c", "c3")]);

            // A key comes back after a delete.
            tick(worker, &mut up, &[("b", Some("b2"))]);
            assert_eq!(
                contents(up.trace()),
                [row("a", "a0"), row("b", "b2"), row("c", "c3")]
            );

            up.close();
            while !probe.done() {
                worker.step();
            }
            assert_eq!(
                contents(up.trace()).len(),
                3,
                "the trace stays readable after close"
            );
        });
    }
}
