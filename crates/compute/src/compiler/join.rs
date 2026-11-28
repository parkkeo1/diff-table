//! The lookup join: each left row meets the right row whose key is the value of its `on`
//! column.
//!
//! The left rows are arranged by their `on` value, and the right rows by their key, both on the
//! worker of the hash of the key. Then `join_core` meets them. The output row is the left row,
//! then the right row. A right table is keyed by its source, so a left row meets at most one
//! right row.
//!
//! Dictionary IDs are the same in every node, so the output keeps the dictionary columns of
//! both sides as they are. The prototype turned the dictionary columns of the right side into
//! bytes.
//!
//! The rows of every node keep one rule: all the changes to a key reach one worker. A join
//! makes each output row on the worker of its `on` value, so when the value of a left row
//! changes, its old and its new output rows are on different workers. So the join sends its
//! output rows to the worker of the hash of their keys.

use std::hash::Hasher;
use std::rc::Rc;

use diff_table_data::{Layout, RowWriter};
use differential_dataflow::AsCollection;
use differential_dataflow::batcher::merge::MergeBatcher;
use differential_dataflow::batcher::merge::chunker::ContainerChunker;
use differential_dataflow::batcher::merge::vec::VecMerger;
use differential_dataflow::collection::VecCollection;
use differential_dataflow::operators::arrange::TraceAgent;
use differential_dataflow::operators::arrange::arrangement::{Arranged, arrange_core};
use differential_dataflow::trace::implementations::OffsetList;
use differential_dataflow::trace::implementations::ord_neu::{OrdValBatch, OrdValBuilder};
use differential_dataflow::trace::implementations::spine_fueled::Spine;
use rustc_hash::FxHasher;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::operators::Exchange as _;

use super::dicts::DictCache;
use super::eval::{Read, V, read_col};
use crate::fault::Fault;
use crate::trace::{ByteStrings, Diff, Row, RowSpine, RowTrace, Rows, RowsBatcher, Time};

/// A left row by its `on` value: `(value, (key, row))`.
pub(crate) type ByValue<'s> = VecCollection<'s, Time, (Vec<u8>, (Vec<u8>, Row)), Diff>;

/// The layout of the left rows by value. The values share one buffer, as the keys of a
/// [`RowTrace`] do, so both sides of the join read keys as `&[u8]`.
type LeftLayout = (
    ByteStrings,
    Vec<(Vec<u8>, Row)>,
    Vec<Time>,
    Vec<Diff>,
    OffsetList,
);
/// A change to a left row by its `on` value.
type LeftUpdate = ((Vec<u8>, (Vec<u8>, Row)), Time, Diff);
type LeftChunk = Vec<LeftUpdate>;
type LeftBatcher = MergeBatcher<
    ContainerChunker<LeftChunk>,
    VecMerger<(Vec<u8>, (Vec<u8>, Row)), Time, Diff>,
    OrdValBuilder<LeftLayout, LeftChunk>,
>;
type LeftSpine = Spine<Rc<OrdValBatch<LeftLayout>>>;

/// Returns the hash that places a key on a worker. Both sides of a join use it.
fn hash_key(key: &[u8]) -> u64 {
    let mut h = FxHasher::default();
    h.write(key);
    h.finish()
}

/// Arranges `rows` by key, on the worker of the hash of the key.
fn arrange_by_hash<'s>(rows: Rows<'s>, name: &str) -> Arranged<'s, RowTrace> {
    let pact = Exchange::new(|((key, _), _, _): &((Vec<u8>, Row), Time, Diff)| hash_key(key));
    arrange_core::<_, _, RowsBatcher, RowSpine>(rows.inner, pact, name, RowsBatcher::new)
}

/// Reads the `on` value of a left row as bytes. Each worker has its own.
#[derive(Debug)]
pub(crate) struct OnValue {
    pub(crate) layout: Layout,
    pub(crate) col: usize,
    pub(crate) read: Read,
    pub(crate) cache: DictCache,
}

impl OnValue {
    /// Returns the `on` value of `row`, or `None` if it is null. A null value meets no right
    /// row.
    pub(crate) fn get(&mut self, row: &[u8]) -> Option<Vec<u8>> {
        match read_col(row, self.layout.span(row, self.col), &self.read) {
            V::Str(s) => Some(s.into_owned()),
            V::Dict(id, slot) => self.cache.text(slot, id).map(<[u8]>::to_vec),
            _ => None,
        }
    }
}

/// Writes an output row: the columns of a left row, then the columns of a right row, or nulls.
#[derive(Debug)]
pub(crate) struct Concat {
    left: Layout,
    right: Layout,
    spans: Vec<Option<(usize, usize)>>,
    writer: RowWriter,
}

impl Concat {
    pub(crate) fn new(left: Layout, right: Layout) -> Self {
        let width = left.encodings().len() + right.encodings().len();
        Self {
            left,
            right,
            spans: Vec::new(),
            writer: RowWriter::new(width),
        }
    }

    fn row(&mut self, l: &[u8], r: Option<&[u8]>) -> Row {
        let Concat {
            left,
            right,
            spans,
            writer,
        } = self;
        writer.clear();
        left.spans(l, left.encodings().len(), spans);
        for s in spans.iter() {
            match s {
                Some((a, b)) => writer.raw(&l[*a..*b]),
                None => writer.null(),
            }
        }
        match r {
            Some(r) => {
                right.spans(r, right.encodings().len(), spans);
                for s in spans.iter() {
                    match s {
                        Some((a, b)) => writer.raw(&r[*a..*b]),
                        None => writer.null(),
                    }
                }
            }
            None => (0..right.encodings().len()).for_each(|_| writer.null()),
        }
        Row::from(writer.finish())
    }
}

/// The kind of a join.
pub(crate) enum JoinKind<'s> {
    /// Only the left rows that meet a right row.
    Inner,
    /// Every left row. A left row that meets no right row gets nulls. `all` has all the left
    /// rows, by key.
    Left { all: Rows<'s> },
}

/// Joins the left rows `by_value` with the rows of `right`, by the keys of `right`. The
/// output keys are the left keys. `concat` writes the output rows, and it runs inside `fault`.
pub(crate) fn join<'s>(
    by_value: ByValue<'s>,
    kind: JoinKind<'s>,
    right: Rows<'s>,
    concat: [Concat; 2],
    fault: &Fault,
) -> Rows<'s> {
    let pact = Exchange::new(|((value, _), _, _): &LeftUpdate| hash_key(value));
    let left_arranged: Arranged<'s, TraceAgent<LeftSpine>> =
        arrange_core::<_, _, LeftBatcher, LeftSpine>(
            by_value.inner,
            pact,
            "JoinLeft",
            LeftBatcher::new,
        );
    let right_arranged = arrange_by_hash(right, "JoinRight");
    let [mut both, mut pad] = concat;
    let f = fault.clone();
    let rows = match kind {
        JoinKind::Inner => left_arranged.join_core(
            right_arranged,
            move |_value: &[u8], (key, l): &(Vec<u8>, Row), r: &Row| {
                f.run(|| (key.clone(), both.row(l, Some(r))))
            },
        ),
        JoinKind::Left { all } => {
            // Each output also carries its left row, so that the join can find the left rows
            // that meet no right row: all the left rows, less the ones that meet one. A right
            // key is unique, so a left row meets at most one right row.
            let joined = left_arranged.join_core(
                right_arranged,
                move |_value: &[u8], (key, l): &(Vec<u8>, Row), r: &Row| {
                    f.run(|| (key.clone(), Row::clone(l), both.row(l, Some(r))))
                },
            );
            let matched = joined.clone().map(|(key, l, _)| (key, l));
            let f = fault.clone();
            let unmatched = all
                .concat(matched.negate())
                .flat_map(move |(key, l)| f.run(|| (key, pad.row(&l, None))));
            joined.map(|(key, _, row)| (key, row)).concat(unmatched)
        }
    };
    rows.inner
        .exchange(|((key, _), _, _)| hash_key(key))
        .as_collection()
}
