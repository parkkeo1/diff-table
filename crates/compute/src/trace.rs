//! The arrangement of rows by key.
//!
//! Every node keeps its output rows in a [`RowTrace`]. Other nodes read a node's trace by
//! import, with no copy. Keys and rows are byte strings in the row format of the data crate.
//!
//! A batch of the trace keeps all its keys in one buffer, with an offset for each key, so a
//! key costs no allocation. Each row is a [`Row`], an `Arc<[u8]>` that the batches share. The
//! spine merges its batches again and again, and a merge copies a pointer for each row, not
//! the bytes. The retraction of an old row also shares the row. We measured this choice with
//! the `upsert` benchmark. Rows in one flat buffer, as the keys are, needed up to 2.7 times
//! the peak memory and made updates 20% slower, because each merge copies every row.
//!
//! A source sends its changes in [`Updates`], and a [`RowBatcher`] turns them into batches.
//! Between a source and its trace, the only allocation for each change is its new row.

use std::rc::Rc;
use std::sync::Arc;

use differential_dataflow::batcher::merge::MergeBatcher;
use differential_dataflow::batcher::merge::chunker::ContainerChunker;
use differential_dataflow::batcher::merge::vec::VecMerger;
use differential_dataflow::batcher::{Batcher, Extract};
use differential_dataflow::collection::VecCollection;
use differential_dataflow::operators::arrange::TraceAgent;
use differential_dataflow::operators::arrange::arrangement::{Arranged, arrange_core};
use differential_dataflow::trace::Builder;
use differential_dataflow::trace::implementations::ord_neu::{
    BuilderInput, OrdValBatch, OrdValBuilder,
};
use differential_dataflow::trace::implementations::spine_fueled::Spine;
use differential_dataflow::trace::implementations::{BatchContainer, OffsetList};
use timely::container::{Accountable, DrainContainer, PushInto};
use timely::dataflow::channels::pact::Pipeline;
use timely::progress::Antichain;
use timely::progress::frontier::AntichainRef;

pub use diff_table_link::Time;

/// The type of the diffs: how many times a change adds or removes a row.
pub type Diff = i64;

/// A row in an arrangement. The batches of a trace share it, so a merge or a retraction
/// copies a pointer, not the bytes of the row.
pub type Row = Arc<[u8]>;

/// The layout of a row batch: keys, rows, times, diffs, and offsets.
pub type RowLayout = (ByteStrings, Vec<Row>, Vec<Time>, Vec<Diff>, OffsetList);
/// A batch of rows by key.
pub type RowBatch = OrdValBatch<RowLayout>;
/// The storage of rows by key.
pub type RowSpine = Spine<Rc<RowBatch>>;
/// A handle to an arrangement of rows by key.
pub type RowTrace = TraceAgent<RowSpine>;

/// Changes to rows by key, as differential collections: `((key, row), time, diff)`. Compiled
/// views make these, and [`arrange_rows`] keeps them in a trace.
pub type Rows<'s> = VecCollection<'s, Time, (Vec<u8>, Row), Diff>;

/// A chunk of row changes, as the merge batcher of differential keeps them.
type RowChunk = Vec<((Vec<u8>, Row), Time, Diff)>;

/// The batcher of [`Rows`]: differential's merge batcher, with batches in our layout.
pub type RowsBatcher = MergeBatcher<
    ContainerChunker<RowChunk>,
    VecMerger<(Vec<u8>, Row), Time, Diff>,
    OrdValBuilder<RowLayout, RowChunk>,
>;

/// Arranges `rows` by key on the worker that holds each row, with no exchange.
///
/// `arrange_by_key` would send each row to the worker of the hash of its key, and in a cluster
/// of many processes, that moves whole rows over the network. The rows of a node are already
/// split over the workers, by the parts of a source or by the exchange of an operator. No
/// reader of a node needs all the rows of a key on one worker. Readers map the rows in place,
/// or they exchange what they need.
pub fn arrange_rows<'s>(rows: Rows<'s>, name: &str) -> Arranged<'s, RowTrace> {
    arrange_core::<_, _, RowsBatcher, RowSpine>(rows.inner, Pipeline, name, RowsBatcher::new)
}

/// Byte strings in one buffer, with the end of each string in an offset list.
#[derive(Clone)]
pub struct ByteStrings {
    /// The offset of each string, and then the end of the last one.
    offsets: OffsetList,
    bytes: Vec<u8>,
}

impl ByteStrings {
    fn push_slice(&mut self, s: &[u8]) {
        self.bytes.extend_from_slice(s);
        self.offsets.push(self.bytes.len());
    }
}

impl Default for ByteStrings {
    fn default() -> Self {
        Self::with_capacity(0)
    }
}

impl std::fmt::Debug for ByteStrings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ByteStrings")
            .field("len", &self.len())
            .field("bytes", &self.bytes.len())
            .finish()
    }
}

impl PushInto<&[u8]> for ByteStrings {
    fn push_into(&mut self, item: &[u8]) {
        self.push_slice(item);
    }
}

impl PushInto<&Vec<u8>> for ByteStrings {
    fn push_into(&mut self, item: &Vec<u8>) {
        self.push_slice(item);
    }
}

impl PushInto<Vec<u8>> for ByteStrings {
    fn push_into(&mut self, item: Vec<u8>) {
        self.push_slice(&item);
    }
}

impl BatchContainer for ByteStrings {
    type Owned = Vec<u8>;
    type ReadItem<'a> = &'a [u8];

    #[inline]
    fn into_owned(item: &[u8]) -> Vec<u8> {
        item.to_vec()
    }

    #[inline]
    fn clone_onto(item: &[u8], other: &mut Vec<u8>) {
        other.clear();
        other.extend_from_slice(item);
    }

    #[inline]
    fn push_ref(&mut self, item: &[u8]) {
        self.push_slice(item);
    }

    #[inline]
    fn push_own(&mut self, item: &Vec<u8>) {
        self.push_slice(item);
    }

    fn clear(&mut self) {
        self.offsets.clear();
        self.offsets.push(0);
        self.bytes.clear();
    }

    fn with_capacity(size: usize) -> Self {
        let mut offsets = OffsetList::with_capacity(size + 1);
        offsets.push(0);
        Self {
            offsets,
            bytes: Vec::new(),
        }
    }

    fn merge_capacity(a: &Self, b: &Self) -> Self {
        let mut offsets = OffsetList::with_capacity(a.len() + b.len() + 1);
        offsets.push(0);
        Self {
            offsets,
            bytes: Vec::with_capacity(a.bytes.len() + b.bytes.len()),
        }
    }

    #[inline]
    fn reborrow<'b, 'a: 'b>(item: &'a [u8]) -> &'b [u8] {
        item
    }

    #[inline]
    fn index(&self, index: usize) -> &[u8] {
        &self.bytes[self.offsets.index(index)..self.offsets.index(index + 1)]
    }

    #[inline]
    fn len(&self) -> usize {
        self.offsets.len() - 1
    }
}

/// Changes to rows by key, with all keys in one buffer.
///
/// A source writes its changes into `Updates`, and the arrangement takes them with no
/// allocation for each key.
#[derive(Debug, Clone, Default)]
pub struct Updates {
    keys: Vec<u8>,
    entries: Vec<Entry>,
}

/// One change in [`Updates`]. The key ends at `key_end`, and it starts where the key of the
/// change before it ends.
#[derive(Debug, Clone)]
struct Entry {
    key_end: usize,
    row: Row,
    time: Time,
    diff: Diff,
}

impl Updates {
    /// Creates an empty set of changes.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `diff` copies of the row `row` of key `key` at time `time`.
    pub fn push(&mut self, key: &[u8], row: Row, time: Time, diff: Diff) {
        self.keys.extend_from_slice(key);
        self.entries.push(Entry {
            key_end: self.keys.len(),
            row,
            time,
            diff,
        });
    }

    /// Returns the number of changes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns true if there are no changes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns change `i`: its key, row, time, and diff.
    ///
    /// # Panics
    ///
    /// Panics if `i` is not less than [`len`](Self::len).
    #[inline]
    #[must_use]
    pub fn get(&self, i: usize) -> (&[u8], &Row, Time, Diff) {
        let e = &self.entries[i];
        let start = if i == 0 {
            0
        } else {
            self.entries[i - 1].key_end
        };
        (&self.keys[start..e.key_end], &e.row, e.time, e.diff)
    }

    /// Returns an iterator over the changes.
    pub fn iter(&self) -> Iter<'_> {
        Iter {
            updates: self,
            next: 0,
        }
    }

    /// Removes all changes, and keeps the memory.
    pub fn clear(&mut self) {
        self.keys.clear();
        self.entries.clear();
    }

    /// Returns true if the changes are in order by key, row, and time, with no two changes of
    /// the same key, row, and time.
    fn is_consolidated(&self) -> bool {
        (1..self.len()).all(|i| {
            let (k0, r0, t0, _) = self.get(i - 1);
            let (k1, r1, t1, _) = self.get(i);
            (k0, r0, t0) < (k1, r1, t1)
        })
    }
}

/// An iterator over [`Updates`].
#[derive(Debug, Clone)]
pub struct Iter<'a> {
    updates: &'a Updates,
    next: usize,
}

impl<'a> IntoIterator for &'a Updates {
    type Item = <Iter<'a> as Iterator>::Item;
    type IntoIter = Iter<'a>;

    fn into_iter(self) -> Iter<'a> {
        self.iter()
    }
}

impl<'a> Iterator for Iter<'a> {
    type Item = (&'a [u8], &'a Row, Time, Diff);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let i = self.next;
        (i < self.updates.len()).then(|| {
            self.next += 1;
            self.updates.get(i)
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.updates.len() - self.next;
        (n, Some(n))
    }
}

impl ExactSizeIterator for Iter<'_> {}

impl Accountable for Updates {
    fn record_count(&self) -> i64 {
        i64::try_from(self.len()).expect("a batch has fewer than 2^63 changes")
    }
}

impl DrainContainer for Updates {
    type Item<'a> = (&'a [u8], &'a Row, Time, Diff);
    type DrainIter<'a> = Iter<'a>;

    fn drain(&mut self) -> Iter<'_> {
        self.iter()
    }
}

impl BuilderInput<ByteStrings, Vec<Row>> for Updates {
    type Key<'a> = &'a [u8];
    type Val<'a> = &'a Row;
    type Time = Time;
    type Diff = Diff;

    #[inline]
    fn into_parts<'a>(item: Self::Item<'a>) -> (&'a [u8], &'a Row, Time, Diff) {
        item
    }

    #[inline]
    fn key_eq(this: &&[u8], other: &[u8]) -> bool {
        *this == other
    }

    #[inline]
    fn val_eq(this: &&Row, other: &Row) -> bool {
        Arc::ptr_eq(this, other) || *this == other
    }

    fn key_val_upd_counts(chain: &[Self]) -> (usize, usize, usize) {
        let (mut keys, mut vals, mut upds) = (0, 0, 0);
        let mut last: Option<(&[u8], &Row)> = None;
        for (key, row, _, _) in chain.iter().flat_map(Updates::iter) {
            match last {
                Some((k, r)) if k == key => vals += usize::from(r != row),
                _ => {
                    keys += 1;
                    vals += 1;
                }
            }
            upds += 1;
            last = Some((key, row));
        }
        (keys, vals, upds)
    }
}

/// Turns [`Updates`] into batches of a [`RowSpine`].
///
/// It keeps the changes that it receives, and at each new frontier it makes one batch from
/// the changes before the frontier. When the changes are already in order and consolidated,
/// as an upsert source sends them, it skips the sort.
#[derive(Debug, Default)]
pub struct RowBatcher {
    pending: Updates,
    frontier: Antichain<Time>,
}

impl RowBatcher {
    /// Creates an empty batcher. Its arguments match the batcher factory of `arrange_core`.
    #[must_use]
    pub fn new<L>(_logger: L, _operator: usize) -> Self {
        Self::default()
    }
}

impl Batcher<Updates> for RowBatcher {
    fn insert(&mut self, container: &mut Updates) {
        if self.pending.is_empty() {
            std::mem::swap(&mut self.pending, container);
        } else {
            for (k, r, t, d) in container.iter() {
                self.pending.push(k, Row::clone(r), t, d);
            }
        }
    }
}

impl Extract for RowBatcher {
    type Time = Time;
    type Output = RowBatch;

    fn extract<'a>(
        &'a mut self,
        upper: AntichainRef<'_, Time>,
    ) -> (Option<RowBatch>, AntichainRef<'a, Time>) {
        let ready = |t: Time| !upper.less_equal(&t);
        let pending = std::mem::take(&mut self.pending);
        let all_ready = pending.iter().all(|(_, _, t, _)| ready(t));
        let mut out = if all_ready && pending.is_consolidated() {
            pending
        } else {
            let mut kept = Updates::new();
            let mut index: Vec<usize> = Vec::with_capacity(pending.len());
            for (i, (k, r, t, d)) in pending.iter().enumerate() {
                if ready(t) {
                    index.push(i);
                } else {
                    kept.push(k, Row::clone(r), t, d);
                }
            }
            index.sort_unstable_by(|&a, &b| {
                let (ka, ra, ta, _) = pending.get(a);
                let (kb, rb, tb, _) = pending.get(b);
                (ka, ra, ta).cmp(&(kb, rb, tb))
            });
            let mut out = Updates::new();
            let mut at = 0;
            while at < index.len() {
                let (k, r, t, mut diff) = pending.get(index[at]);
                at += 1;
                while at < index.len() {
                    let (k2, r2, t2, d2) = pending.get(index[at]);
                    if (k2, r2, t2) != (k, r, t) {
                        break;
                    }
                    diff += d2;
                    at += 1;
                }
                if diff != 0 {
                    out.push(k, Row::clone(r), t, diff);
                }
            }
            self.pending = kept;
            out
        };

        self.frontier.clear();
        for (_, _, t, _) in self.pending.iter() {
            self.frontier.insert(t);
        }
        if out.is_empty() {
            return (None, self.frontier.borrow());
        }
        let (keys, vals, upds) = Updates::key_val_upd_counts(std::slice::from_ref(&out));
        let mut builder = OrdValBuilder::<RowLayout, Updates>::with_capacity(keys, vals, upds);
        builder.push(&mut out);
        (builder.done(), self.frontier.borrow())
    }
}

/// Returns the rows of a trace with their counts, in order by key and row. Rows whose
/// counts add up to zero are left out.
#[cfg(test)]
pub(crate) fn contents(trace: &mut RowTrace) -> Vec<(Vec<u8>, Vec<u8>, i64)> {
    use differential_dataflow::trace::TraceReader;
    use differential_dataflow::trace::cursor::{Cursor, cursor_list};

    let mut upper = Antichain::new();
    trace.read_upper(&mut upper);
    let batches = trace
        .batches_through(upper.borrow())
        .expect("the trace is complete up to its upper");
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

#[cfg(test)]
mod tests {
    use super::*;

    fn row(bytes: &[u8]) -> Row {
        Row::from(bytes)
    }

    #[test]
    fn byte_strings_hold_strings_in_one_buffer() {
        let mut s = ByteStrings::default();
        s.push_ref(b"abc");
        s.push_ref(b"");
        s.push_own(&b"de".to_vec());
        assert_eq!(s.len(), 3);
        assert_eq!(
            (s.index(0), s.index(1), s.index(2)),
            (&b"abc"[..], &b""[..], &b"de"[..])
        );
        s.clear();
        assert!(s.is_empty());
    }

    #[test]
    fn updates_read_back_what_was_pushed() {
        let mut u = Updates::new();
        u.push(b"k1", row(b"row"), 3, -1);
        u.push(b"", row(b""), 4, 2);
        let got: Vec<_> = u.iter().map(|(k, r, t, d)| (k, &r[..], t, d)).collect();
        assert_eq!(
            got,
            [(&b"k1"[..], &b"row"[..], 3, -1), (&b""[..], &b""[..], 4, 2)]
        );
        assert_eq!(
            Updates::key_val_upd_counts(std::slice::from_ref(&u)),
            (2, 2, 2)
        );
    }

    #[test]
    fn a_batcher_sorts_consolidates_and_keeps_later_changes() {
        let mut b = RowBatcher::default();
        let mut u = Updates::new();
        u.push(b"b", row(b"1"), 0, 1);
        u.push(b"a", row(b"1"), 0, 1);
        u.push(b"a", row(b"1"), 0, 1);
        u.push(b"c", row(b"1"), 0, 1);
        u.push(b"c", row(b"1"), 0, -1);
        u.push(b"d", row(b"1"), 5, 1);
        b.insert(&mut u);
        let (batch, lower) = b.extract(AntichainRef::new(&[1]));
        assert_eq!(lower.to_owned(), Antichain::from_elem(5));
        let batch = batch.expect("changes before time 1");
        assert_eq!(batch.updates, 2, "a has 2 copies, b has 1, and c cancels");
        let (batch, lower) = b.extract(AntichainRef::new(&[]));
        assert!(lower.is_empty());
        assert_eq!(batch.expect("the change at time 5").updates, 1);
    }
}
