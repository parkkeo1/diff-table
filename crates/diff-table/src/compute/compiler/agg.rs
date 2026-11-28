//! Aggregations for `group_by().agg()`.
//!
//! Each input row gives a **contribution** to its group, with no copy of the row. One
//! operator then keeps the state of each group and writes its output row. It works in two
//! parts:
//!
//! 1. Before the exchange, a [`Contributor`] reads each input row in place. It writes the key of
//!    the group of the row, and the contribution of the row as one byte string.
//! 2. After the exchange by group, the group operator applies the contributions of each tick to
//!    the state of their groups. Then it writes the new output row of each group that changed.
//!
//! The state of a group has the count of its rows, and one number for each `len`, `count`,
//! `sum`, and `mean`. A change costs O(1). The count of rows decides if the group exists, so a
//! group with no rows has no output, even if a float sum keeps a small rounding error.
//!
//! For `min`, `max`, `first`, and `last`, the state of a group has an ordered multiset of
//! entries for each slot, and the first entry wins. A change costs O(log n) in the entries of
//! the group. An entry starts with a sort key, whose bytes compare in the order of the
//! aggregation. For `max`, the bytes of the sort key are inverted. `first` and `last` use the
//! row key as the sort key, so they follow the order of the row keys. Rows with the same
//! minimum or maximum have the same entry, so a value that many rows share is one entry with
//! a count. Float sort keys follow `f64::total_cmp`, so NaN is above all numbers.
//!
//! Times are ticks, which have a total order. So the operator applies the changes of each tick
//! in order, when its input has passed the tick, and it keeps no history.

use std::collections::BTreeMap;
use std::hash::Hasher;

use crate::data::{Encoding, Layout, RowWriter};
use crate::plan::{AggFn, BindingId};
use differential_dataflow::AsCollection;
use differential_dataflow::collection::VecCollection;
use rustc_hash::{FxHashMap, FxHasher};
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::operators::{Capability, Operator};

use super::cross::RowLogic;
use super::dicts::DictCache;
use super::eval::{CExpr, Input, Read, V, Write, read_col, write};
use crate::compute::fault::Fault;
use crate::compute::trace::{Diff, Row, Rows, Time};

/// One slot of `agg()`: a value that the group operator computes for each group.
#[derive(Debug, Clone)]
pub(crate) enum Slot {
    /// `len()`: the number of rows.
    Len,
    /// An aggregation of an expression over the input row.
    Agg {
        func: AggFn,
        input: CExpr,
        /// True if the input is an integer or a boolean, so a sum is an integer.
        int: bool,
        /// The encoding of the input, which `min`, `max`, `first`, and `last` keep.
        encoding: Encoding,
        read: Read,
        write: Write,
    },
}

/// How a slot gets a number of the contribution of a row.
#[derive(Debug, Clone)]
enum Number {
    /// 1 if the value is not null.
    Count(CExpr),
    Int(CExpr),
    Float(CExpr),
    /// Two numbers: the float sum, and the count of values that are not null.
    Mean(CExpr),
}

/// A `min`, `max`, `first`, or `last` slot.
#[derive(Debug, Clone)]
struct Best {
    func: AggFn,
    input: CExpr,
    read: Read,
    write: Write,
    /// The layout of a row with only the value.
    layout: Layout,
}

/// Where the value of a slot comes from.
#[derive(Debug, Clone, Copy)]
enum From {
    Rows,
    Int(usize),
    Float(usize),
    Mean(usize),
    Best(usize),
}

/// How a `group_by` computes its slots.
#[derive(Debug, Clone)]
pub(crate) struct AggPlan {
    sums: Vec<Number>,
    best: Vec<Best>,
    from: Vec<From>,
    /// For each number of a contribution, true if it is an integer.
    ints: Vec<bool>,
}

impl AggPlan {
    pub(crate) fn new(slots: Vec<Slot>) -> Self {
        let (mut sums, mut best, mut from, mut ints) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for slot in slots {
            let Slot::Agg {
                func,
                input,
                int,
                encoding,
                read,
                write,
            } = slot
            else {
                from.push(From::Rows);
                continue;
            };
            let at = ints.len();
            match func {
                AggFn::Count => {
                    from.push(From::Int(at));
                    ints.push(true);
                    sums.push(Number::Count(input));
                }
                AggFn::Sum if int => {
                    from.push(From::Int(at));
                    ints.push(true);
                    sums.push(Number::Int(input));
                }
                AggFn::Sum => {
                    from.push(From::Float(at));
                    ints.push(false);
                    sums.push(Number::Float(input));
                }
                AggFn::Mean => {
                    from.push(From::Mean(at));
                    ints.extend([false, true]);
                    sums.push(Number::Mean(input));
                }
                AggFn::Min | AggFn::Max | AggFn::First | AggFn::Last => {
                    from.push(From::Best(best.len()));
                    best.push(Best {
                        func,
                        input,
                        read,
                        write,
                        layout: Layout::new(vec![encoding]),
                    });
                }
            }
        }
        Self {
            sums,
            best,
            from,
            ints,
        }
    }

    /// Returns the expressions that the slots read from the input row.
    pub(crate) fn inputs(&self) -> impl Iterator<Item = &CExpr> {
        let sums = self.sums.iter().map(|s| match s {
            Number::Count(e) | Number::Int(e) | Number::Float(e) | Number::Mean(e) => e,
        });
        sums.chain(self.best.iter().map(|b| &b.input))
    }

    /// Appends the contribution of one row to `out`: the numbers, as 8 little-endian bytes
    /// each, then the entry of each `min`, `max`, `first`, and `last` slot. An entry is its
    /// length as 4 little-endian bytes, then its bytes. A `min` or a `max` of a null value has
    /// no entry, and its length is `u32::MAX`.
    #[allow(clippy::cast_precision_loss)]
    fn contribute(
        &self,
        row_key: &[u8],
        input: Input<'_>,
        d: &mut DictCache,
        scratch: &mut RowWriter,
        out: &mut Vec<u8>,
    ) {
        let int = |out: &mut Vec<u8>, i: i64| out.extend_from_slice(&i.to_le_bytes());
        let float = |out: &mut Vec<u8>, f: f64| out.extend_from_slice(&f.to_le_bytes());
        for s in &self.sums {
            match s {
                Number::Count(e) => int(out, i64::from(e.eval(input, d) != V::Null)),
                Number::Int(e) => int(
                    out,
                    match e.eval(input, d) {
                        V::Int(i) => i,
                        V::Bool(b) => i64::from(b),
                        _ => 0,
                    },
                ),
                Number::Float(e) => float(
                    out,
                    match e.eval(input, d) {
                        V::Float(f) => f,
                        V::Int(i) => i as f64,
                        _ => 0.0,
                    },
                ),
                Number::Mean(e) => {
                    let v = match e.eval(input, d) {
                        V::Float(f) => Some(f),
                        V::Int(i) => Some(i as f64),
                        V::Bool(b) => Some(f64::from(u8::from(b))),
                        _ => None,
                    };
                    float(out, v.unwrap_or(0.0));
                    int(out, i64::from(v.is_some()));
                }
            }
        }
        for b in &self.best {
            let v = b.input.eval(input, d);
            let skip = matches!(b.func, AggFn::Min | AggFn::Max) && v == V::Null;
            if skip {
                out.extend_from_slice(&u32::MAX.to_le_bytes());
                continue;
            }
            let len_at = out.len();
            out.extend_from_slice(&[0; 4]);
            let start = out.len();
            match b.func {
                AggFn::Min => sort_key(&v, &b.write, d, out),
                AggFn::Max => {
                    sort_key(&v, &b.write, d, out);
                    invert(&mut out[start..]);
                }
                AggFn::First => escape(row_key, out),
                _ => {
                    escape(row_key, out);
                    invert(&mut out[start..]);
                }
            }
            scratch.clear();
            write(scratch, &v, &b.write, d);
            let value = scratch.finish();
            out.extend_from_slice(value);
            out.extend_from_slice(&length(value.len()).to_le_bytes());
            let len = length(out.len() - start);
            out[len_at..start].copy_from_slice(&len.to_le_bytes());
        }
    }
}

/// Returns `n` as the 4-byte length of an entry.
fn length(n: usize) -> u32 {
    u32::try_from(n).expect("an entry is shorter than 4 GiB")
}

/// Reads the input rows of a `group_by` before the exchange: it filters each row, and writes
/// the key of its group and its contribution. Each worker has its own.
#[derive(Debug)]
pub(crate) struct Contributor {
    pub(crate) layout: Layout,
    /// The columns that the filters, the keys, and the slots read.
    pub(crate) cols: Vec<usize>,
    pub(crate) filters: Vec<CExpr>,
    pub(crate) keys: Vec<(CExpr, Write)>,
    pub(crate) plan: AggPlan,
    pub(crate) cache: DictCache,
    pub(crate) spans: Vec<Option<(usize, usize)>>,
    pub(crate) key_writer: RowWriter,
    pub(crate) scratch: RowWriter,
    /// True if the keys of the input start with a binding ID.
    pub(crate) bound: bool,
}

impl RowLogic for Contributor {
    /// The key of the group of the row, and its contribution.
    type Out = (Vec<u8>, Vec<u8>);

    /// Returns `None` if the row does not pass the filters. The key of a group starts with the
    /// binding ID of the row, if it has one.
    fn apply(
        &mut self,
        prefix: Option<BindingId>,
        key: &[u8],
        row: &[u8],
        params: &[V<'static>],
    ) -> Option<Self::Out> {
        let Contributor {
            layout,
            cols,
            filters,
            keys,
            plan,
            cache,
            spans,
            key_writer,
            scratch,
            bound,
        } = self;
        layout.spans_of(row, cols, spans);
        let input = Input {
            row,
            spans,
            slots: &[],
            params,
        };
        if !filters
            .iter()
            .all(|f| f.eval(input, cache) == V::Bool(true))
        {
            return None;
        }
        key_writer.clear();
        for (e, w) in keys.iter() {
            let v = e.eval(input, cache);
            write(key_writer, &v, w, cache);
        }
        let encoded = key_writer.finish();
        let mut group = Vec::with_capacity(8 + encoded.len());
        match prefix {
            Some(id) => group.extend_from_slice(&id.get().to_be_bytes()),
            None if *bound => group.extend_from_slice(&key[..8]),
            None => {}
        }
        group.extend_from_slice(encoded);
        let mut contribution = Vec::with_capacity(8 * plan.ints.len() + 16 * plan.best.len());
        plan.contribute(key, input, cache, scratch, &mut contribution);
        Some((group, contribution))
    }
}

/// Writes the output row of a group: the key columns, then the values of the `agg()`
/// expressions. Each worker has its own.
#[derive(Debug)]
pub(crate) struct Finisher {
    /// The layout of a group key.
    pub(crate) key_layout: Layout,
    pub(crate) keys: usize,
    /// The `agg()` expressions over the slots.
    pub(crate) post: Vec<(CExpr, Write)>,
    pub(crate) cache: DictCache,
    pub(crate) writer: RowWriter,
    pub(crate) spans: Vec<Option<(usize, usize)>>,
    /// True if each group key starts with a binding ID.
    pub(crate) bound: bool,
}

impl Finisher {
    fn row(&mut self, group: &[u8], slots: &[V<'_>]) -> Row {
        let Finisher {
            key_layout,
            keys,
            post,
            cache,
            writer,
            spans,
            bound,
        } = self;
        let group = if *bound { &group[8..] } else { group };
        key_layout.spans(group, *keys, spans);
        writer.clear();
        for s in spans.iter() {
            match s {
                Some((a, b)) => writer.raw(&group[*a..*b]),
                None => writer.null(),
            }
        }
        let input = Input {
            row: &[],
            spans: &[],
            slots,
            params: &[],
        };
        for (e, w) in post.iter() {
            let v = e.eval(input, cache);
            write(writer, &v, w, cache);
        }
        Row::from(writer.finish())
    }
}

/// A number of the state of a group.
#[derive(Debug, Clone, Copy)]
enum Num {
    Int(i64),
    Float(f64),
}

/// The state of one group.
#[derive(Debug)]
struct Group {
    rows: Diff,
    nums: Vec<Num>,
    /// For each `min`, `max`, `first`, and `last` slot, the count of each entry.
    best: Vec<BTreeMap<Box<[u8]>, Diff>>,
    /// The output row that the operator sent last. It shares its bytes with the output, so it
    /// costs no copy.
    out: Option<Row>,
}

impl Group {
    fn new(plan: &AggPlan) -> Self {
        Self {
            rows: 0,
            nums: plan
                .ints
                .iter()
                .map(|&int| if int { Num::Int(0) } else { Num::Float(0.0) })
                .collect(),
            best: vec![BTreeMap::new(); plan.best.len()],
            out: None,
        }
    }

    /// Adds `diff` times the contribution `c` to the group.
    #[allow(clippy::cast_precision_loss)]
    fn apply(&mut self, c: &[u8], diff: Diff) {
        self.rows += diff;
        let (nums, mut rest) = c.split_at(8 * self.nums.len());
        for (n, bytes) in self.nums.iter_mut().zip(nums.as_chunks::<8>().0) {
            let bytes = *bytes;
            match n {
                Num::Int(x) => *x = x.wrapping_add(i64::from_le_bytes(bytes).wrapping_mul(diff)),
                Num::Float(x) => *x += f64::from_le_bytes(bytes) * diff as f64,
            }
        }
        for entries in &mut self.best {
            let (len, tail) = rest.split_at(4);
            let len = u32::from_le_bytes(len.try_into().expect("4 bytes"));
            rest = tail;
            if len == u32::MAX {
                continue;
            }
            let (entry, tail) = rest.split_at(len as usize);
            rest = tail;
            match entries.get_mut(entry) {
                Some(count) => {
                    *count += diff;
                    if *count == 0 {
                        entries.remove(entry);
                    }
                }
                None => {
                    entries.insert(entry.into(), diff);
                }
            }
        }
    }

    /// Returns the values of the slots, or `None` if the group has no rows.
    #[allow(clippy::cast_precision_loss)]
    fn slots<'a>(&'a self, plan: &'a AggPlan) -> Option<Vec<V<'a>>> {
        if self.rows <= 0 {
            return None;
        }
        let int = |at: usize| match self.nums[at] {
            Num::Int(i) => i,
            Num::Float(_) => 0,
        };
        let float = |at: usize| match self.nums[at] {
            Num::Float(f) => f,
            Num::Int(_) => 0.0,
        };
        let values = plan
            .from
            .iter()
            .map(|f| match *f {
                From::Rows => V::Int(self.rows),
                From::Int(at) => V::Int(int(at)),
                From::Float(at) => V::Float(float(at)),
                From::Mean(at) if int(at + 1) == 0 => V::Null,
                From::Mean(at) => V::Float(float(at) / int(at + 1) as f64),
                From::Best(j) => match self.best[j].first_key_value() {
                    None => V::Null,
                    Some((entry, _)) => {
                        let (rest, len) = entry.split_at(entry.len() - 4);
                        let len = u32::from_le_bytes(len.try_into().expect("4 bytes")) as usize;
                        let row = &rest[rest.len() - len..];
                        let b = &plan.best[j];
                        read_col(row, b.layout.span(row, 0), &b.read)
                    }
                },
            })
            .collect();
        Some(values)
    }
}

/// The changes of one tick, which wait until the input passes the tick.
type Pending = (Capability<Time>, Vec<((Vec<u8>, Vec<u8>), Diff)>);

/// Groups `contributions`, which are `(group key, contribution)` pairs, and returns the output
/// rows of the groups by group key. A panic in `finisher` fails the view.
pub(crate) fn aggregate<'s>(
    contributions: VecCollection<'s, Time, (Vec<u8>, Vec<u8>), Diff>,
    plan: AggPlan,
    mut finisher: Finisher,
    fault: Fault,
) -> Rows<'s> {
    let exchange = Exchange::new(|((group, _), _, _): &((Vec<u8>, Vec<u8>), Time, Diff)| {
        let mut h = FxHasher::default();
        h.write(group);
        h.finish()
    });
    contributions
        .inner
        .unary_frontier(exchange, "GroupBy", move |_, _| {
            let mut waiting: BTreeMap<Time, Pending> = BTreeMap::new();
            let mut groups: FxHashMap<Vec<u8>, Group> = FxHashMap::default();
            move |(input, frontier), output| {
                input.for_each(|cap, data| {
                    for (update, t, diff) in data.drain(..) {
                        waiting
                            .entry(t)
                            .or_insert_with(|| (cap.delayed(&t, 0), Vec::new()))
                            .1
                            .push((update, diff));
                    }
                });
                while let Some(first) = waiting.first_entry() {
                    if frontier.less_equal(first.key()) {
                        break;
                    }
                    let (cap, mut updates) = first.remove();
                    let t = *cap.time();
                    updates.sort_unstable_by(|a, b| a.0.0.cmp(&b.0.0));
                    let mut session = output.session(&cap);
                    for run in updates.chunk_by(|a, b| a.0.0 == b.0.0) {
                        let key = &run[0].0.0;
                        if !groups.contains_key(key) {
                            groups.insert(key.clone(), Group::new(&plan));
                        }
                        let group = groups.get_mut(key).expect("inserted above");
                        for ((_, c), diff) in run {
                            group.apply(c, *diff);
                        }
                        let new = fault.run(|| {
                            let slots = group.slots(&plan)?;
                            Some(finisher.row(key, &slots))
                        });
                        // A panic fails the view, so its output does not matter.
                        let Some(new) = new else {
                            continue;
                        };
                        let same = match (&group.out, &new) {
                            (Some(old), Some(new)) => old[..] == new[..],
                            (None, None) => true,
                            _ => false,
                        };
                        if !same {
                            if let Some(old) = group.out.take() {
                                session.give(((key.clone(), old), t, -1));
                            }
                            if let Some(new) = &new {
                                session.give(((key.clone(), Row::clone(new)), t, 1));
                            }
                            group.out = new;
                        }
                        if group.rows == 0 {
                            groups.remove(key);
                        }
                    }
                }
            }
        })
        .as_collection()
}

/// Appends a key whose bytes compare in the order of `v`, for a value written as `w`. The
/// keys of one slot are prefix-free, so the inverted keys have the reverse order.
#[allow(clippy::cast_precision_loss, clippy::cast_sign_loss)]
pub(crate) fn sort_key(v: &V<'_>, w: &Write, d: &mut DictCache, out: &mut Vec<u8>) {
    let int = |i: i64| ((i as u64) ^ (1 << 63)).to_be_bytes();
    match (w, v) {
        (Write::Float, V::Int(i)) => out.extend_from_slice(&float_key(*i as f64).to_be_bytes()),
        (_, V::Float(f)) => out.extend_from_slice(&float_key(*f).to_be_bytes()),
        (_, V::Int(i)) => out.extend_from_slice(&int(*i)),
        (_, V::Bool(b)) => out.extend_from_slice(&int(i64::from(*b))),
        (_, V::Str(s)) => escape(s, out),
        (_, V::Dict(id, slot)) => escape(d.text(*slot, *id).unwrap_or_default(), out),
        (_, V::Raw(r, _)) => escape(r, out),
        (_, V::Null) => {}
    }
}

/// Returns the order of `f64::total_cmp` as an unsigned integer.
fn float_key(f: f64) -> u64 {
    let b = f.to_bits();
    if b >> 63 == 1 { !b } else { b | (1 << 63) }
}

/// Appends `bytes` so that the result is prefix-free and keeps the byte order: 0x00 becomes
/// 0x00 0xFF, and 0x00 0x00 ends it.
pub(crate) fn escape(bytes: &[u8], out: &mut Vec<u8>) {
    for &b in bytes {
        out.push(b);
        if b == 0 {
            out.push(0xFF);
        }
    }
    out.extend_from_slice(&[0, 0]);
}

pub(crate) fn invert(bytes: &mut [u8]) {
    for b in bytes {
        *b = !*b;
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use super::*;
    use crate::compute::compiler::dicts::PlanDicts;

    fn key(v: &V<'_>, w: &Write, max: bool) -> Vec<u8> {
        let mut d = PlanDicts::default().cache();
        let mut out = Vec::new();
        sort_key(v, w, &mut d, &mut out);
        if max {
            invert(&mut out);
        }
        out
    }

    #[test]
    fn sort_keys_keep_the_order_of_values() {
        let floats = [
            f64::NEG_INFINITY,
            -2.5,
            -0.0,
            0.0,
            1e-300,
            3.0,
            f64::INFINITY,
            f64::NAN,
        ];
        for w in floats.windows(2) {
            let (a, b) = (V::Float(w[0]), V::Float(w[1]));
            assert!(
                key(&a, &Write::Float, false) < key(&b, &Write::Float, false),
                "{w:?}"
            );
            assert!(
                key(&a, &Write::Float, true) > key(&b, &Write::Float, true),
                "{w:?}"
            );
        }
        for w in [i64::MIN, -1, 0, 1, i64::MAX].windows(2) {
            assert!(
                key(&V::Int(w[0]), &Write::Int, false) < key(&V::Int(w[1]), &Write::Int, false)
            );
        }
        assert!(
            key(&V::Int(2), &Write::Float, false) < key(&V::Float(2.5), &Write::Float, false),
            "an integer in a float slot compares as a float"
        );
        let texts: [&[u8]; 5] = [b"", b"\0", b"\0\0", b"a", b"ab"];
        for w in texts.windows(2) {
            let (a, b) = (V::Str(Cow::Borrowed(w[0])), V::Str(Cow::Borrowed(w[1])));
            assert!(
                key(&a, &Write::Bytes, false) < key(&b, &Write::Bytes, false),
                "{w:?}"
            );
            assert!(
                key(&a, &Write::Bytes, true) > key(&b, &Write::Bytes, true),
                "{w:?}"
            );
        }
    }
}
