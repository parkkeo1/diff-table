//! `sort(...).slice(offset, len)`: pages of a sorted table.
//!
//! The rows of a **partition** (the whole table, or the rows of one binding) are in a
//! [`Ranked`] list, in the order of a byte sort key. Each tick, the page applies the changes,
//! reads the page of each binding in O(log n + page size), and sends only the difference from
//! the page that it sent before.
//!
//! An output key is the sort key of the row. The sort key ends with the key of the row, so it
//! is unique. With bindings, the binding ID comes first. Clients order a page by its keys. A
//! rank is not part of the key, so a new row at the top of a page is one insert and one
//! removal at the end, not a change to every row below it.
//!
//! The page works in two stages:
//!
//! 1. Each worker ranks the rows of its own keys. It sends only the changes to its top
//!    `offset + len` rows of each partition, where `offset + len` is the largest of the
//!    bindings of the partition. It reads the batches of the input arrangement in place, so it
//!    copies no key, and it keeps a shared pointer to each row.
//! 2. The page of a partition is in the union of these tops. So one worker for each partition
//!    ranks at most `workers * (offset + len)` rows, and sends the page.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};
use std::rc::Rc;

use crate::data::{DataType, Layout};
use crate::plan::{BindingId, BindingValues};
use differential_dataflow::AsCollection;
use differential_dataflow::consolidation::consolidate;
use differential_dataflow::operators::arrange::arrangement::Arranged;
use differential_dataflow::trace::{Cursor, Navigable};
use rustc_hash::{FxHashMap, FxHasher};
use timely::dataflow::StreamVec;
use timely::dataflow::channels::pact::{Exchange, Pipeline};
use timely::dataflow::operators::generic::operator::Operator;
use timely::dataflow::operators::vec::Broadcast;
use timely::dataflow::operators::{Capability, ToStream};
use timely::progress::frontier::MutableAntichain;

use super::agg::{escape, invert, sort_key};
use super::cross::{Bindings, decode_params};
use super::dicts::DictCache;
use super::eval::{CExpr, Input, V, Write};
use crate::compute::fault::Fault;
use crate::compute::trace::{Diff, Row, RowBatch, RowTrace, Rows, Time};
use crate::plan::ParamError;

/// Entries in a chunk of a [`Ranked`] list before it splits in two.
const CHUNK: usize = 64;

/// One row in a [`Ranked`] list.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Entry {
    sort: Box<[u8]>,
    row: Row,
}

/// Rows in the order of their sort keys, with reads by rank: a B-tree of height 2. Chunks hold
/// up to `2 * CHUNK` entries, and a read by rank skips whole chunks by their lengths.
#[derive(Debug, Default)]
struct Ranked {
    chunks: Vec<Vec<Entry>>,
    len: usize,
}

impl Ranked {
    fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Returns the chunk where `sort` is or goes: the first whose last entry is not less than
    /// `sort`.
    fn chunk_of(&self, sort: &[u8]) -> usize {
        let i = self
            .chunks
            .partition_point(|c| c.last().is_some_and(|e| &*e.sort < sort));
        i.min(self.chunks.len().saturating_sub(1))
    }

    fn insert(&mut self, e: Entry) {
        if self.chunks.is_empty() {
            self.chunks.push(Vec::with_capacity(CHUNK));
        }
        let c = self.chunk_of(&e.sort);
        let chunk = &mut self.chunks[c];
        let at = chunk.partition_point(|x| x.sort < e.sort);
        if chunk.get(at).is_some_and(|x| x.sort == e.sort) {
            chunk[at] = e;
            return;
        }
        chunk.insert(at, e);
        self.len += 1;
        if chunk.len() > 2 * CHUNK {
            let tail = chunk.split_off(CHUNK);
            self.chunks.insert(c + 1, tail);
        }
    }

    fn remove(&mut self, sort: &[u8]) -> bool {
        if self.chunks.is_empty() {
            return false;
        }
        let c = self.chunk_of(sort);
        let chunk = &mut self.chunks[c];
        let Ok(at) = chunk.binary_search_by(|x| (*x.sort).cmp(sort)) else {
            return false;
        };
        chunk.remove(at);
        self.len -= 1;
        if chunk.is_empty() {
            self.chunks.remove(c);
        }
        true
    }

    /// Returns the entry at `rank`, if any. It skips whole chunks, so it costs
    /// O(rank / CHUNK).
    fn nth(&self, rank: usize) -> Option<&Entry> {
        let mut skip = rank;
        for c in &self.chunks {
            if skip < c.len() {
                return c.get(skip);
            }
            skip -= c.len();
        }
        None
    }

    /// Returns the rank of `sort`, the number of entries before it, if it is less than
    /// `limit`. It finds the chunk by binary search, and adds the lengths of the chunks before
    /// it only up to `limit`. So it costs O(log n + limit / CHUNK).
    fn rank_below(&self, sort: &[u8], limit: usize) -> Option<usize> {
        if self.chunks.is_empty() {
            return (limit > 0).then_some(0);
        }
        let c = self.chunk_of(sort);
        let mut before = 0;
        for chunk in &self.chunks[..c] {
            before += chunk.len();
            if before >= limit {
                return None;
            }
        }
        let rank = before + self.chunks[c].partition_point(|e| &*e.sort < sort);
        (rank < limit).then_some(rank)
    }

    /// Inserts the entry with the sort key `sort` and the row `row`, or removes the entry with
    /// the sort key `sort` if `row` is `None`. For each window of ranks `offset .. offset + len`
    /// in `windows`, it calls `emit` with the index of the window and each entry that enters
    /// it (+1) or leaves it (-1). So if the caller sent the entries of a window before, the
    /// sent entries stay equal to the window. A change moves at most one entry into and one
    /// entry out of each window.
    fn update(
        &mut self,
        sort: &[u8],
        row: Option<Row>,
        windows: &[(usize, usize)],
        emit: &mut impl FnMut(usize, &Entry, Diff),
    ) {
        let end = |&(offset, len): &(usize, usize)| {
            if len == 0 {
                0
            } else {
                offset.saturating_add(len)
            }
        };
        let limit = windows.iter().map(end).max().unwrap_or(0);
        let Some(r) = self.rank_below(sort, limit) else {
            // The entry is after every window, so no window changes.
            match row {
                None => {
                    self.remove(sort);
                }
                Some(row) => self.insert(Entry {
                    sort: sort.into(),
                    row,
                }),
            }
            return;
        };
        let present = self.nth(r).is_some_and(|e| &*e.sort == sort);
        match row {
            None => {
                if !present {
                    return;
                }
                // The entry leaves, or, before the window, the first entry of the window
                // leaves. A window that starts after the last entry has no entry to lose.
                for (i, w) in windows.iter().enumerate() {
                    if r < end(w)
                        && let Some(e) = self.nth(r.max(w.0))
                    {
                        emit(i, e, -1);
                    }
                }
                self.remove(sort);
                // The entry after the window moves into its last place.
                for (i, w) in windows.iter().enumerate() {
                    if r < end(w)
                        && let Some(e) = self.nth(end(w) - 1)
                    {
                        emit(i, e, 1);
                    }
                }
            }
            Some(row) => {
                if present {
                    self.update(sort, None, windows, emit);
                }
                self.insert(Entry {
                    sort: sort.into(),
                    row,
                });
                // The entry enters, or, before the window, the entry before the window moves
                // into its first place. The last entry of the window moves out.
                for (i, w) in windows.iter().enumerate() {
                    if r < end(w) {
                        if let Some(e) = self.nth(r.max(w.0)) {
                            emit(i, e, 1);
                        }
                        if let Some(e) = self.nth(end(w)) {
                            emit(i, e, -1);
                        }
                    }
                }
            }
        }
    }

    /// Returns the entries at the ranks `offset .. offset + len`.
    fn range(&self, offset: usize, len: usize) -> impl Iterator<Item = &Entry> {
        let mut skip = offset;
        let mut first = self.chunks.len();
        for (i, c) in self.chunks.iter().enumerate() {
            if skip < c.len() {
                first = i;
                break;
            }
            skip -= c.len();
        }
        self.chunks[first..].iter().flatten().skip(skip).take(len)
    }
}

/// One sort key of a page.
#[derive(Debug, Clone)]
pub(crate) struct SortSpec {
    /// The value, over the input row.
    pub(crate) expr: CExpr,
    /// How the value is written, which decides how its bytes sort.
    pub(crate) write: Write,
    pub(crate) descending: bool,
    pub(crate) nulls_last: bool,
}

/// How a page reads its rows.
#[derive(Debug, Clone)]
pub(crate) struct PageSpec {
    pub(crate) keys: Vec<SortSpec>,
    /// The filters that an input row must pass.
    pub(crate) filters: Vec<CExpr>,
    pub(crate) offset: CExpr,
    pub(crate) len: CExpr,
    pub(crate) layout: Layout,
    /// The columns that the filters and the sort keys read, for `Layout::spans_of`.
    pub(crate) cols: Vec<usize>,
    /// The types of the parameters of the view.
    pub(crate) types: Rc<[DataType]>,
    /// True if the input keys start with a binding ID, so each binding has its own rows.
    pub(crate) input_bound: bool,
    /// True if each binding has its own page, so the output is bound. Otherwise there is one
    /// page for all.
    pub(crate) per_binding: bool,
}

/// What a worker keeps to read rows: buffers and a dictionary cache.
#[derive(Debug)]
pub(crate) struct Reader {
    pub(crate) cache: DictCache,
    pub(crate) spans: Vec<Option<(usize, usize)>>,
}

impl PageSpec {
    /// Writes the sort key of a row into `out`, and returns true, or returns false if the row
    /// does not pass the filters. For each key, the sort key has a null marker and the value,
    /// with the bytes of the value inverted if the key is descending. The escaped row key
    /// comes last, so that each row has its own place.
    fn sort_key(&self, key: &[u8], row: &[u8], r: &mut Reader, out: &mut Vec<u8>) -> bool {
        let Reader { cache, spans } = r;
        self.layout.spans_of(row, &self.cols, spans);
        let input = Input {
            row,
            spans,
            slots: &[],
            params: &[],
        };
        if !self
            .filters
            .iter()
            .all(|f| f.eval(input, cache) == V::Bool(true))
        {
            return false;
        }
        out.clear();
        for k in &self.keys {
            match k.expr.eval(input, cache) {
                V::Null => out.push(if k.nulls_last { 2 } else { 0 }),
                v => {
                    out.push(1);
                    let at = out.len();
                    sort_key(&v, &k.write, cache, out);
                    if k.descending {
                        invert(&mut out[at..]);
                    }
                }
            }
        }
        escape(key, out);
        true
    }

    /// Returns `(offset, len)` of the page of a binding with the values `values`. A null or
    /// negative bound is 0.
    fn bounds(&self, values: &BindingValues, r: &mut Reader) -> Result<(usize, usize), ParamError> {
        let params = if self.types.is_empty() {
            Vec::new()
        } else {
            decode_params(values, &self.types)?
        };
        let input = Input {
            row: &[],
            spans: &[],
            slots: &[],
            params: &params,
        };
        let mut get = |e: &CExpr| match e.eval(input, &mut r.cache) {
            V::Int(i) => usize::try_from(i.max(0)).unwrap_or(usize::MAX),
            _ => 0,
        };
        Ok((get(&self.offset), get(&self.len)))
    }

    /// Returns the bounds of the binding `id`, as [`bounds`](Self::bounds) does. If they do
    /// not compute, the view fails, and the page is empty.
    fn bounds_or_fail(
        &self,
        id: BindingId,
        values: &BindingValues,
        r: &mut Reader,
        fault: &Fault,
    ) -> (usize, usize) {
        match fault.run(|| self.bounds(values, r)) {
            Some(Ok(b)) => b,
            Some(Err(e)) => {
                fault.fail(format!("the values of binding {id} do not decode: {e}"));
                (0, 0)
            }
            None => (0, 0),
        }
    }

    /// Returns the partition of an input key, and the key without its binding ID.
    fn split<'a>(&self, key: &'a [u8]) -> (u64, &'a [u8]) {
        if self.input_bound {
            let (id, rest) = key
                .split_first_chunk::<8>()
                .expect("a bound key starts with a binding ID");
            (u64::from_be_bytes(*id), rest)
        } else {
            (0, key)
        }
    }

    /// Returns the partition of a binding.
    fn part_of(&self, id: BindingId) -> u64 {
        if self.input_bound { id.get() } else { 0 }
    }
}

/// A change to a row: `((key, row), time, diff)`.
type Update = ((Vec<u8>, Row), Time, Diff);
/// A change to a binding.
type BindingUpdate = ((BindingId, BindingValues), Time, Diff);

/// Returns the first time that `frontier` has not passed, or `Time::MAX` if it passed every
/// time.
fn first(frontier: &MutableAntichain<Time>) -> Time {
    frontier
        .frontier()
        .iter()
        .copied()
        .min()
        .unwrap_or(Time::MAX)
}

/// The changes to the rows at one time, which wait for both inputs to pass it.
type Waiting = (Capability<Time>, Vec<((Vec<u8>, Row), Diff)>);

/// The changes to the bindings at one time.
type Changes = (Capability<Time>, Vec<((BindingId, BindingValues), Diff)>);

/// Returns the pages of `arranged` (see the module docs). Without `spec.per_binding`, the
/// bindings are not read and there is one page. `show` makes the row that a page shows from
/// an input row, for example the columns that a view selects. It runs only on the rows that
/// the first stage sends, so only the shown columns move to the worker of the page.
pub(crate) fn page<'s, S>(
    arranged: Arranged<'s, RowTrace>,
    bindings: Option<&Bindings<'s>>,
    spec: PageSpec,
    readers: [Reader; 2],
    show: S,
    fault: &Fault,
) -> Rows<'s>
where
    S: FnMut(&Row) -> Option<Row> + 'static,
{
    let scope = arranged.stream.scope();
    let bindings: StreamVec<'s, Time, BindingUpdate> = match (spec.per_binding, bindings) {
        (true, Some(b)) => b.inner.clone(),
        _ => {
            // One page for all: binding 0 with no values, from worker 0.
            let none = BindingValues::encode(&[], Vec::new()).expect("no values fit no parameters");
            let one: Vec<BindingUpdate> = if scope.index() == 0 {
                vec![((BindingId::new(0), none), 0, 1)]
            } else {
                Vec::new()
            };
            one.to_stream(scope)
        }
    };
    let [first_reader, second_reader] = readers;
    let tops = local_tops(
        arranged.stream,
        bindings.clone().broadcast(),
        spec.clone(),
        first_reader,
        show,
        fault.clone(),
    );
    ranks(
        tops,
        bindings,
        spec,
        second_reader,
        scope.addr(),
        fault.clone(),
    )
}

/// The second stage of [`page`]: the page of each binding, from the tops of all the workers.
fn ranks<'s>(
    tops: StreamVec<'s, Time, Update>,
    bindings: StreamVec<'s, Time, BindingUpdate>,
    spec: PageSpec,
    mut reader: Reader,
    addr: Rc<[usize]>,
    fault: Fault,
) -> Rows<'s> {
    // Without a binding in the key, the whole table is one partition, on one worker. The
    // address of the dataflow picks the worker, so the pages of different views run on
    // different workers. The address is the same on every worker.
    let worker = {
        let mut h = FxHasher::default();
        addr.hash(&mut h);
        h.finish()
    };
    let input_bound = spec.input_bound;
    let rows_pact = Exchange::new(move |((key, _), _, _): &Update| {
        if input_bound {
            u64::from_be_bytes(
                *key.first_chunk::<8>()
                    .expect("a bound key has a binding ID"),
            )
        } else {
            worker
        }
    });
    let bindings_pact = Exchange::new(
        move |((id, _), _, _): &BindingUpdate| {
            if input_bound { id.get() } else { worker }
        },
    );
    tops.binary_frontier(bindings, rows_pact, bindings_pact, "Page", move |_, _| {
        let mut rows_waiting: BTreeMap<Time, Waiting> = BTreeMap::new();
        let mut changes: BTreeMap<Time, Changes> = BTreeMap::new();
        let mut parts: FxHashMap<u64, Ranked> = FxHashMap::default();
        let mut windows: FxHashMap<u64, Windows> = FxHashMap::default();
        move |(rows_in, rows_frontier), (bindings_in, bindings_frontier), output| {
            rows_in.for_each(|cap, data| {
                for (update, t, diff) in data.drain(..) {
                    rows_waiting
                        .entry(t)
                        .or_insert_with(|| (cap.delayed(&t, 0), Vec::new()))
                        .1
                        .push((update, diff));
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
            let ready = first(rows_frontier).min(first(bindings_frontier));
            loop {
                let next_rows = rows_waiting.first_key_value().map(|(t, _)| *t);
                let next_bindings = changes.first_key_value().map(|(t, _)| *t);
                let Some(t) = next_rows.into_iter().chain(next_bindings).min() else {
                    break;
                };
                if t >= ready {
                    break;
                }
                let rows = rows_waiting.remove(&t);
                let binding_changes = changes.remove(&t);
                let cap = match (&rows, &binding_changes) {
                    (Some((cap, _)), _) | (None, Some((cap, _))) => cap.clone(),
                    (None, None) => unreachable!("one of the two has the time {t}"),
                };
                // A row can enter and leave a page in one tick, so the stage sends the sum of
                // the changes of the tick.
                let mut out: Vec<((Vec<u8>, Row), Diff)> = Vec::new();
                let mut give = |id: BindingId, e: &Entry, diff: Diff| {
                    let mut key = Vec::with_capacity(8 + e.sort.len());
                    if spec.per_binding {
                        key.extend_from_slice(&id.get().to_be_bytes());
                    }
                    key.extend_from_slice(&e.sort);
                    out.push(((key, Row::clone(&e.row)), diff));
                };
                if let Some((_, mut rows)) = rows {
                    consolidate(&mut rows);
                    // Removals first, so that the new row of a key takes the place of its old
                    // row.
                    rows.sort_by_key(|(_, d)| *d);
                    for ((key, row), diff) in rows {
                        // The first stage sent the sort key as the key.
                        let (part, sort) = spec.split(&key);
                        let w = windows.get(&part);
                        let bounds = w.map_or(&[][..], |w| &w.bounds);
                        let row = (diff > 0).then_some(row);
                        parts
                            .entry(part)
                            .or_default()
                            .update(sort, row, bounds, &mut |i, e, d| {
                                give(w.expect("a window").ids[i], e, d);
                            });
                    }
                }
                if let Some((_, mut bindings)) = binding_changes {
                    consolidate(&mut bindings);
                    // A removed binding takes back its page, and a new one gets it. Removals
                    // come first.
                    bindings.sort_by_key(|(_, d)| *d);
                    for ((id, values), diff) in bindings {
                        let part = spec.part_of(id);
                        let w = windows.entry(part).or_default();
                        let bounds = if diff > 0 {
                            let b = spec.bounds_or_fail(id, &values, &mut reader, &fault);
                            w.ids.push(id);
                            w.bounds.push(b);
                            b
                        } else {
                            let Some(i) = w.ids.iter().position(|x| *x == id) else {
                                continue;
                            };
                            w.ids.swap_remove(i);
                            w.bounds.swap_remove(i)
                        };
                        if w.ids.is_empty() {
                            windows.remove(&part);
                        }
                        if let Some(r) = parts.get(&part) {
                            for e in r.range(bounds.0, bounds.1) {
                                give(id, e, diff.signum());
                            }
                        }
                    }
                }
                consolidate(&mut out);
                output
                    .session(&cap)
                    .give_iterator(out.into_iter().map(|(u, d)| (u, t, d)));
                parts.retain(|_, r| !r.is_empty());
            }
        }
    })
    .as_collection()
}

/// The windows of the bindings of one partition: the ID of each binding, and its
/// `(offset, len)`.
#[derive(Debug, Default)]
struct Windows {
    ids: Vec<BindingId>,
    bounds: Vec<(usize, usize)>,
}

/// A batch of the input that waits for the bindings to pass its times.
struct Held {
    cap: Capability<Time>,
    batch: Rc<RowBatch>,
    /// The first time of the batch that the stage has not read yet. No update of the batch is
    /// earlier.
    next: Time,
    /// The end of the times of the batch, or `Time::MAX` if they have no end.
    upper: Time,
}

/// The first stage of [`page`]: the changes to the top rows of each partition on this worker.
///
/// It sends each row as `show` makes it, with its sort key as its key. Each change to a row
/// keeps the sent rows equal to the top `offset + len` rows. A row that enters the top
/// removes the last row, and a row that leaves lets the next one in. So a change costs
/// O(log n + (offset + len) / CHUNK), and the stage keeps no copy of what it sent.
/// `bindings` has all the bindings on every worker.
fn local_tops<'s, S>(
    rows: StreamVec<'s, Time, differential_dataflow::trace::SpanOf<RowTrace>>,
    bindings: StreamVec<'s, Time, BindingUpdate>,
    spec: PageSpec,
    mut reader: Reader,
    mut show: S,
    fault: Fault,
) -> StreamVec<'s, Time, Update>
where
    S: FnMut(&Row) -> Option<Row> + 'static,
{
    rows.binary_frontier(bindings, Pipeline, Pipeline, "PageTops", move |_, _| {
        let mut held: Vec<Held> = Vec::new();
        let mut changes: BTreeMap<Time, Changes> = BTreeMap::new();
        let mut parts: FxHashMap<u64, Ranked> = FxHashMap::default();
        // The partition and `offset + len` of each binding.
        let mut limits: FxHashMap<BindingId, (u64, usize)> = FxHashMap::default();
        // The rows that each partition sends: the largest `offset + len` of its bindings.
        let mut needs: FxHashMap<u64, usize> = FxHashMap::default();
        let mut sort = Vec::new();
        let mut out: Vec<Update> = Vec::new();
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
            let ready = first(rows_frontier).min(first(bindings_frontier));
            loop {
                // The next time with changes. The stage applies the times in order, so the tops
                // that it sends at each time are right for that time.
                let next_rows = held.iter().map(|h| h.next).min();
                let next_bindings = changes.first_key_value().map(|(t, _)| *t);
                let Some(t) = next_rows.into_iter().chain(next_bindings).min() else {
                    break;
                };
                if t >= ready {
                    break;
                }
                // One capability for the outputs of the tick.
                let cap = held
                    .iter()
                    .find(|h| h.next == t)
                    .map(|h| h.cap.delayed(&t))
                    .or_else(|| changes.get(&t).map(|(cap, _)| cap.clone()))
                    .expect("the time of a held batch or of a change");
                let pending = changes.remove(&t);
                let mut send = |e: &Entry, part: u64, diff: Diff| {
                    let Some(row) = fault.run(|| show(&e.row)).flatten() else {
                        return;
                    };
                    let mut key = Vec::with_capacity(8 + e.sort.len());
                    if spec.input_bound {
                        key.extend_from_slice(&part.to_be_bytes());
                    }
                    key.extend_from_slice(&e.sort);
                    out.push(((key, row), t, diff));
                };
                // Rows: each change keeps the sent rows equal to the top `need` rows.
                for h in held.iter_mut().filter(|h| h.next == t) {
                    let batch: &RowBatch = &h.batch;
                    let mut later = h.upper;
                    let mut cursor = batch.cursor();
                    while let Some(key) = cursor.get_key(batch) {
                        let (part, own) = spec.split(key);
                        let need = needs.get(&part).copied().unwrap_or(0);
                        // Removals first, so that the new row of a key takes the place of its
                        // old row.
                        for inserts in [false, true] {
                            cursor.rewind_vals(batch);
                            while let Some(row) = cursor.get_val(batch) {
                                let mut diff = 0;
                                cursor.map_times(batch, |&u, &d| {
                                    if u == t {
                                        diff += d;
                                    } else if u > t {
                                        later = later.min(u);
                                    }
                                });
                                if diff != 0 && (diff > 0) == inserts {
                                    let passes = fault
                                        .run(|| spec.sort_key(own, row, &mut reader, &mut sort));
                                    if passes == Some(true) {
                                        let row = inserts.then(|| Row::clone(row));
                                        parts.entry(part).or_default().update(
                                            &sort,
                                            row,
                                            &[(0, need)],
                                            &mut |_, e, d| send(e, part, d),
                                        );
                                    }
                                }
                                cursor.step_val(batch);
                            }
                        }
                        cursor.step_key(batch);
                    }
                    h.next = later;
                }
                held.retain(|h| h.next < h.upper);

                // Bindings: a partition sends the rows between its old and its new `need`.
                if let Some((_, mut pending)) = pending {
                    consolidate(&mut pending);
                    let mut changed = BTreeSet::new();
                    for ((id, values), diff) in pending {
                        let part = spec.part_of(id);
                        if diff > 0 {
                            let (offset, len) =
                                spec.bounds_or_fail(id, &values, &mut reader, &fault);
                            limits.insert(id, (part, offset.saturating_add(len)));
                        } else {
                            limits.remove(&id);
                        }
                        changed.insert(part);
                    }
                    for part in changed {
                        let need = limits
                            .values()
                            .filter(|(p, _)| *p == part)
                            .map(|(_, n)| *n)
                            .max()
                            .unwrap_or(0);
                        let old = needs.remove(&part).unwrap_or(0);
                        if need > 0 {
                            needs.insert(part, need);
                        }
                        if let Some(ranked) = parts.get(&part) {
                            let (from, to, diff) = if need > old {
                                (old, need, 1)
                            } else {
                                (need, old, -1)
                            };
                            for e in ranked.range(from, to - from) {
                                send(e, part, diff);
                            }
                        }
                    }
                }
                output.session(&cap).give_iterator(out.drain(..));
                parts.retain(|_, r| !r.is_empty());
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn sort_of(e: &Entry) -> u32 {
        u32::from_be_bytes(e.sort[..].try_into().expect("4 bytes"))
    }

    proptest::proptest! {
        /// After each insert, removal, or new row of a key, the entries that `update` sent for
        /// each window add up to the entries of the window. There are enough entries to split
        /// chunks.
        #[test]
        fn update_keeps_each_window_sent(
            ops in proptest::collection::vec((0u32..600, 0u8..3, proptest::bool::ANY), 1..800),
            windows in proptest::collection::vec((0usize..300, 0usize..200), 1..4),
        ) {
            type Sent = BTreeMap<(Box<[u8]>, Vec<u8>), Diff>;
            let mut ranked = Ranked::default();
            let mut sent: Vec<Sent> = vec![BTreeMap::new(); windows.len()];
            for (s, r, insert) in ops {
                let mut emit = |i: usize, e: &Entry, d: Diff| {
                    let key = (e.sort.clone(), e.row.to_vec());
                    let n = sent[i].entry(key.clone()).or_default();
                    *n += d;
                    if *n == 0 {
                        sent[i].remove(&key);
                    }
                };
                let row = insert.then(|| Row::from(vec![r]));
                ranked.update(&s.to_be_bytes(), row, &windows, &mut emit);
                for (i, &(o, l)) in windows.iter().enumerate() {
                    let want: Sent = ranked
                        .range(o, l)
                        .map(|e| ((e.sort.clone(), e.row.to_vec()), 1))
                        .collect();
                    proptest::prop_assert_eq!(&sent[i], &want, "window {:?}", (o, l));
                }
            }
        }
    }

    #[test]
    fn a_ranked_list_reads_ranges_across_chunks() {
        let mut r = Ranked::default();
        // Insert in a scrambled order, so that chunks split in the middle.
        for i in 0..10_000u32 {
            let sort = ((i * 7919) % 10_000).to_be_bytes();
            r.insert(Entry {
                sort: sort[..].into(),
                row: Row::from(Vec::new()),
            });
        }
        assert_eq!(r.len, 10_000);
        assert!(r.chunks.len() > 4);
        let got: Vec<u32> = r.range(4_990, 20).map(sort_of).collect();
        assert_eq!(got, (4_990..5_010).collect::<Vec<_>>());
        for i in (0..10_000u32).step_by(2) {
            assert!(r.remove(&i.to_be_bytes()));
        }
        assert!(!r.remove(&0u32.to_be_bytes()));
        let got: Vec<u32> = r.range(0, 3).map(sort_of).collect();
        assert_eq!(got, [1, 3, 5]);
        assert_eq!(r.range(4_999, 10).count(), 1);
        assert_eq!(r.range(9_000, 10).count(), 0);
    }
}
