//! Compiled expressions over rows, and the values that they compute.
//!
//! The semantics follow Polars. Nulls propagate, `&` and `|` use three-valued logic, `//` and
//! `%` round toward negative infinity, and an integer `//` or `%` by zero is null.

use std::borrow::Cow;
use std::cmp::Ordering;

use diff_table_data::{
    DataType, Encoding, RowWriter, TimeUnit, read_bytes, read_dict, read_float, read_int,
};
use diff_table_plan::{BinaryOp, DtPart};

use super::dicts::{DictCache, DictSlot};

/// A value during evaluation.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum V<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(Cow<'a, [u8]>),
    /// A dictionary ID, and the slot of its dictionary.
    Dict(u32, DictSlot),
    /// An encoded list or map, with its encoding. It is copied as it is.
    Raw(&'a [u8], &'a Encoding),
}

impl V<'_> {
    /// Returns a copy that borrows from `self`.
    pub(crate) fn reborrow(&self) -> V<'_> {
        match self {
            V::Null => V::Null,
            V::Bool(b) => V::Bool(*b),
            V::Int(i) => V::Int(*i),
            V::Float(f) => V::Float(*f),
            V::Str(s) => V::Str(Cow::Borrowed(s.as_ref())),
            V::Dict(id, d) => V::Dict(*id, *d),
            V::Raw(r, e) => V::Raw(r, e),
        }
    }
}

/// How an expression reads a column: the encoding of the column, resolved once.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Read {
    Float,
    Int,
    /// An `Int` column of type `Boolean`.
    Bool,
    Dict(DictSlot),
    Bytes,
    /// A list or a map, which the expression only copies.
    Raw(Encoding),
}

/// How a row writes a column: the encoding of the column, resolved once.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Write {
    Float,
    Int,
    Bytes,
    Dict(DictSlot),
    Raw(Encoding),
}

/// A compiled expression.
#[derive(Debug, Clone)]
pub(crate) enum CExpr {
    /// Column `col` of the input row.
    Col {
        col: usize,
        read: Read,
    },
    Lit(V<'static>),
    /// `dict_column == "text"`, with the ID of the text found when the plan compiles.
    DictEq {
        col: usize,
        id: u32,
        negate: bool,
    },
    Binary {
        op: BinaryOp,
        left: Box<CExpr>,
        right: Box<CExpr>,
    },
    Not(Box<CExpr>),
    Neg(Box<CExpr>),
    /// The integer result of an `Int32` operation, wrapped to 32 bits. The evaluator computes
    /// with `i64`, and Polars wraps an `Int32` that overflows.
    Wrap32(Box<CExpr>),
    IsNull {
        expr: Box<CExpr>,
        negate: bool,
    },
    FillNull {
        expr: Box<CExpr>,
        value: Box<CExpr>,
    },
    When {
        predicate: Box<CExpr>,
        then: Box<CExpr>,
        otherwise: Box<CExpr>,
    },
    Cast {
        expr: Box<CExpr>,
        from: DataType,
        to: DataType,
    },
    Dt {
        expr: Box<CExpr>,
        from: DataType,
        part: DtPart,
    },
    /// The result of aggregation `i` of the group.
    Slot(usize),
    /// Parameter `i` of the plan, from the binding of the row.
    Param(usize),
}

/// What an expression reads.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Input<'a> {
    pub(crate) row: &'a [u8],
    /// The spans of the columns of the row, by column (see `Layout::spans_of`). Only the
    /// entries of the columns that the expressions read are current.
    pub(crate) spans: &'a [Option<(usize, usize)>],
    pub(crate) slots: &'a [V<'a>],
    /// The parameter values of the binding of the row.
    pub(crate) params: &'a [V<'a>],
}

impl CExpr {
    /// Calls `f` on each direct part of the expression.
    fn children(&self, mut f: impl FnMut(&CExpr)) {
        match self {
            CExpr::Col { .. }
            | CExpr::DictEq { .. }
            | CExpr::Lit(_)
            | CExpr::Slot(_)
            | CExpr::Param(_) => {}
            CExpr::Binary { left, right, .. }
            | CExpr::FillNull {
                expr: left,
                value: right,
            } => {
                f(left);
                f(right);
            }
            CExpr::Not(e)
            | CExpr::Neg(e)
            | CExpr::Wrap32(e)
            | CExpr::IsNull { expr: e, .. }
            | CExpr::Cast { expr: e, .. }
            | CExpr::Dt { expr: e, .. } => f(e),
            CExpr::When {
                predicate,
                then,
                otherwise,
            } => {
                f(predicate);
                f(then);
                f(otherwise);
            }
        }
    }

    /// Adds the input columns that the expression reads to `out`.
    pub(crate) fn cols(&self, out: &mut Vec<usize>) {
        match self {
            CExpr::Col { col, .. } | CExpr::DictEq { col, .. } => out.push(*col),
            e => e.children(|c| c.cols(out)),
        }
    }

    /// Returns the input columns that `exprs` read, in order, each once. This is the form that
    /// `Layout::spans_of` takes.
    pub(crate) fn cols_of<'a>(exprs: impl IntoIterator<Item = &'a CExpr>) -> Vec<usize> {
        let mut out = Vec::new();
        for e in exprs {
            e.cols(&mut out);
        }
        out.sort_unstable();
        out.dedup();
        out
    }

    /// Returns true if the expression reads a parameter.
    pub(crate) fn uses_params(&self) -> bool {
        match self {
            CExpr::Param(_) => true,
            e => {
                let mut any = false;
                e.children(|c| any |= c.uses_params());
                any
            }
        }
    }

    /// Computes the value of the expression for the input `r`.
    pub(crate) fn eval<'a>(&'a self, r: Input<'a>, d: &mut DictCache) -> V<'a> {
        match self {
            CExpr::Col { col, read } => read_col(r.row, r.spans.get(*col).copied().flatten(), read),
            CExpr::Lit(v) => v.reborrow(),
            CExpr::Slot(i) => r.slots[*i].reborrow(),
            CExpr::Param(i) => r.params.get(*i).map_or(V::Null, V::reborrow),
            CExpr::DictEq { col, id, negate } => match r.spans.get(*col).copied().flatten() {
                None => V::Null,
                Some((at, _)) => V::Bool((read_dict(r.row, at) == *id) != *negate),
            },
            CExpr::Binary { op, left, right } => {
                let l = left.eval(r, d);
                let rv = right.eval(r, d);
                binary(*op, l, rv, d)
            }
            CExpr::Not(e) => match e.eval(r, d) {
                V::Bool(b) => V::Bool(!b),
                _ => V::Null,
            },
            CExpr::Neg(e) => match e.eval(r, d) {
                V::Int(i) => V::Int(i.wrapping_neg()),
                V::Float(f) => V::Float(-f),
                _ => V::Null,
            },
            #[allow(clippy::cast_possible_truncation)]
            CExpr::Wrap32(e) => match e.eval(r, d) {
                V::Int(i) => V::Int(i64::from(i as i32)),
                v => v,
            },
            CExpr::IsNull { expr, negate } => V::Bool((expr.eval(r, d) == V::Null) != *negate),
            CExpr::FillNull { expr, value } => match expr.eval(r, d) {
                V::Null => value.eval(r, d),
                v => v,
            },
            CExpr::When {
                predicate,
                then,
                otherwise,
            } => match predicate.eval(r, d) {
                V::Bool(true) => then.eval(r, d),
                _ => otherwise.eval(r, d),
            },
            CExpr::Cast { expr, from, to } => {
                let v = expr.eval(r, d);
                cast(v, from, to, d)
            }
            CExpr::Dt { expr, from, part } => match expr.eval(r, d) {
                V::Int(x) => V::Int(dt_part(x, from, *part)),
                _ => V::Null,
            },
        }
    }
}

/// Reads the column at `span` of `row`, or null if the span is `None`.
pub(crate) fn read_col<'a>(row: &'a [u8], span: Option<(usize, usize)>, read: &'a Read) -> V<'a> {
    match span {
        None => V::Null,
        Some((at, end)) => match read {
            Read::Float => V::Float(read_float(row, at)),
            Read::Int => V::Int(read_int(row, at)),
            Read::Bool => V::Bool(read_int(row, at) != 0),
            Read::Dict(slot) => V::Dict(read_dict(row, at), *slot),
            Read::Bytes => V::Str(Cow::Borrowed(read_bytes(row, at))),
            Read::Raw(encoding) => V::Raw(&row[at..end], encoding),
        },
    }
}

/// Returns how to read a column with the encoding `encoding` and the type `dtype`. The
/// dictionary of a `Dict` column must have the slot `slot`.
pub(crate) fn read_of(encoding: &Encoding, dtype: &DataType, slot: Option<DictSlot>) -> Read {
    match encoding {
        Encoding::Float => Read::Float,
        Encoding::Int if *dtype == DataType::Boolean => Read::Bool,
        Encoding::Int => Read::Int,
        Encoding::Bytes => Read::Bytes,
        Encoding::Dict(_) => Read::Dict(slot.expect("a dictionary column has a slot")),
        e @ (Encoding::List(_) | Encoding::Map(..)) => Read::Raw(e.clone()),
    }
}

/// Returns how to write a column with the encoding `encoding`. The dictionary of a `Dict`
/// column must have the slot `slot`.
pub(crate) fn write_of(encoding: &Encoding, slot: Option<DictSlot>) -> Write {
    match encoding {
        Encoding::Float => Write::Float,
        Encoding::Int => Write::Int,
        Encoding::Bytes => Write::Bytes,
        Encoding::Dict(_) => Write::Dict(slot.expect("a dictionary column has a slot")),
        e @ (Encoding::List(_) | Encoding::Map(..)) => Write::Raw(e.clone()),
    }
}

/// Writes `v` as the next column of `w`, in the form `out`.
///
/// Bad data is data: a value that does not fit its column becomes a null, and the view goes
/// on.
pub(crate) fn write(w: &mut RowWriter, v: &V<'_>, out: &Write, d: &mut DictCache) {
    match (v, out) {
        (V::Float(f), Write::Float) => w.float(*f),
        #[allow(clippy::cast_precision_loss)]
        (V::Int(i), Write::Float) => w.float(*i as f64),
        (V::Int(i), Write::Int) => w.int(*i),
        (V::Bool(b), Write::Int) => w.int(i64::from(*b)),
        (V::Dict(id, s), Write::Dict(t)) if s == t => w.dict(*id),
        (V::Dict(id, s), Write::Dict(t)) => match d.text_shared(*s, *id) {
            // A value of another dictionary: its text gets an ID in this one.
            Some(text) => {
                let id = d.intern(*t, &text);
                w.dict(id);
            }
            None => w.null(),
        },
        (V::Dict(id, s), Write::Bytes) => match d.text(*s, *id) {
            Some(text) => w.bytes(text),
            None => w.null(),
        },
        (V::Str(s), Write::Bytes) => w.bytes(s),
        (V::Str(s), Write::Dict(t)) => {
            let id = d.intern(*t, s);
            w.dict(id);
        }
        (V::Raw(r, e), Write::Raw(t)) if *e == t => w.raw(r),
        _ => w.null(),
    }
}

/// Returns the text of a string value. The caller must [`fill`](DictCache::fill) the cache
/// for a dictionary value first.
fn text_of<'a>(v: &'a V<'_>, d: &'a DictCache) -> Option<&'a [u8]> {
    match v {
        V::Str(s) => Some(s),
        V::Dict(id, slot) => d.peek(*slot, *id),
        _ => None,
    }
}

/// Compares two floats as Polars does: NaN equals NaN and is larger than every other value,
/// and -0.0 equals 0.0.
fn float_cmp(x: f64, y: f64) -> Ordering {
    x.partial_cmp(&y)
        .unwrap_or_else(|| x.is_nan().cmp(&y.is_nan()))
}

/// Compares two values that the type checker lets a plan compare. Returns `None` only if a
/// dictionary ID has no text, which the dictionary authority does not allow.
#[allow(clippy::cast_precision_loss)]
pub(crate) fn compare(a: &V<'_>, b: &V<'_>, d: &mut DictCache) -> Option<Ordering> {
    match (a, b) {
        (V::Int(x), V::Int(y)) => Some(x.cmp(y)),
        (V::Int(x), V::Float(y)) => Some(float_cmp(*x as f64, *y)),
        (V::Float(x), V::Int(y)) => Some(float_cmp(*x, *y as f64)),
        (V::Float(x), V::Float(y)) => Some(float_cmp(*x, *y)),
        (V::Bool(x), V::Bool(y)) => Some(x.cmp(y)),
        (V::Dict(x, s), V::Dict(y, t)) if s == t && x == y => Some(Ordering::Equal),
        _ => {
            for v in [a, b] {
                if let V::Dict(id, slot) = v {
                    d.fill(*slot, *id);
                }
            }
            Some(text_of(a, d)?.cmp(text_of(b, d)?))
        }
    }
}

#[allow(clippy::cast_precision_loss)]
fn binary<'a>(op: BinaryOp, l: V<'a>, r: V<'a>, d: &mut DictCache) -> V<'a> {
    match op {
        BinaryOp::And => match (l, r) {
            (V::Bool(false), _) | (_, V::Bool(false)) => V::Bool(false),
            (V::Bool(true), V::Bool(true)) => V::Bool(true),
            _ => V::Null,
        },
        BinaryOp::Or => match (l, r) {
            (V::Bool(true), _) | (_, V::Bool(true)) => V::Bool(true),
            (V::Bool(false), V::Bool(false)) => V::Bool(false),
            _ => V::Null,
        },
        _ if l == V::Null || r == V::Null => V::Null,
        op if op.is_comparison() => {
            let Some(o) = compare(&l, &r, d) else {
                return V::Null;
            };
            V::Bool(match op {
                BinaryOp::Eq => o == Ordering::Equal,
                BinaryOp::NotEq => o != Ordering::Equal,
                BinaryOp::Lt => o == Ordering::Less,
                BinaryOp::LtEq => o != Ordering::Greater,
                BinaryOp::Gt => o == Ordering::Greater,
                _ => o != Ordering::Less,
            })
        }
        _ => match (l, r) {
            (V::Int(a), V::Int(b)) => int_arith(op, a, b),
            (V::Int(a), V::Float(b)) => float_arith(op, a as f64, b),
            (V::Float(a), V::Int(b)) => float_arith(op, a, b as f64),
            (V::Float(a), V::Float(b)) => float_arith(op, a, b),
            _ => V::Null,
        },
    }
}

#[allow(clippy::cast_precision_loss)]
fn int_arith(op: BinaryOp, a: i64, b: i64) -> V<'static> {
    match op {
        BinaryOp::Add => V::Int(a.wrapping_add(b)),
        BinaryOp::Sub => V::Int(a.wrapping_sub(b)),
        BinaryOp::Mul => V::Int(a.wrapping_mul(b)),
        BinaryOp::TrueDiv => V::Float(a as f64 / b as f64),
        BinaryOp::FloorDiv if b == 0 => V::Null,
        BinaryOp::FloorDiv => {
            let q = a.wrapping_div(b);
            V::Int(if a.wrapping_rem(b) != 0 && ((a < 0) != (b < 0)) {
                q - 1
            } else {
                q
            })
        }
        BinaryOp::Mod if b == 0 => V::Null,
        BinaryOp::Mod => {
            let m = a.wrapping_rem(b);
            V::Int(if m != 0 && ((m < 0) != (b < 0)) {
                m + b
            } else {
                m
            })
        }
        _ => V::Null,
    }
}

fn float_arith(op: BinaryOp, a: f64, b: f64) -> V<'static> {
    V::Float(match op {
        BinaryOp::Add => a + b,
        BinaryOp::Sub => a - b,
        BinaryOp::Mul => a * b,
        BinaryOp::TrueDiv => a / b,
        BinaryOp::FloorDiv => (a / b).floor(),
        BinaryOp::Mod => a - b * (a / b).floor(),
        _ => return V::Null,
    })
}

/// Returns the number of units of `unit` in one second.
pub(crate) fn per_second(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Milliseconds => 1_000,
        TimeUnit::Microseconds => 1_000_000,
        TimeUnit::Nanoseconds => 1_000_000_000,
    }
}

/// Returns the number of units of `unit` in one day.
pub(crate) fn per_day(unit: TimeUnit) -> i64 {
    per_second(unit) * 86_400
}

/// Returns the index of the symbol `text` in `symbols`.
fn symbol(symbols: &[String], text: &[u8]) -> V<'static> {
    symbols
        .iter()
        .position(|s| s.as_bytes() == text)
        .map_or(V::Null, |i| {
            V::Int(i64::try_from(i).expect("an enum has fewer than 2^63 symbols"))
        })
}

#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss
)]
fn cast<'a>(v: V<'a>, from: &'a DataType, to: &DataType, d: &mut DictCache) -> V<'a> {
    match (v, from, to) {
        (V::Null, _, _) => V::Null,
        // A row stores an enum as the index of its symbol.
        (V::Int(i), DataType::Enum(symbols), DataType::String) => usize::try_from(i)
            .ok()
            .and_then(|i| symbols.get(i))
            .map_or(V::Null, |s| V::Str(Cow::Borrowed(s.as_bytes()))),
        (V::Int(i), DataType::Enum(a), DataType::Enum(b)) => usize::try_from(i)
            .ok()
            .and_then(|i| a.get(i))
            .map_or(V::Null, |s| symbol(b, s.as_bytes())),
        (V::Str(s), _, DataType::Enum(symbols)) => symbol(symbols, &s),
        (V::Dict(id, slot), _, DataType::Enum(symbols)) => match d.text(slot, id) {
            Some(text) => symbol(symbols, text),
            None => V::Null,
        },
        (V::Bool(b), _, DataType::Boolean) => V::Bool(b),
        (V::Bool(b), _, t) if t.is_integer() => V::Int(i64::from(b)),
        (V::Bool(b), _, t) if t.is_float() => V::Float(f64::from(u8::from(b))),
        (V::Int(i), _, DataType::Boolean) => V::Bool(i != 0),
        (V::Int(i), _, DataType::Int32) => {
            i32::try_from(i).map_or(V::Null, |i| V::Int(i64::from(i)))
        }
        (V::Int(i), _, DataType::Int64) => V::Int(i),
        (V::Int(i), _, DataType::Float32) => V::Float(f64::from(i as f32)),
        (V::Int(i), _, DataType::Float64) => V::Float(i as f64),
        (V::Float(f), _, DataType::Boolean) => V::Bool(f != 0.0),
        (V::Float(f), _, DataType::Float32) => V::Float(f64::from(f as f32)),
        (V::Float(f), _, DataType::Float64) => V::Float(f),
        (V::Float(f), _, t) if t.is_integer() => {
            let (lo, hi) = if *t == DataType::Int32 {
                (f64::from(i32::MIN), f64::from(i32::MAX))
            } else {
                (-9.223_372_036_854_776e18, 9.223_372_036_854_775e18)
            };
            let f = f.trunc();
            if f.is_finite() && f >= lo && f <= hi {
                V::Int(f as i64)
            } else {
                V::Null
            }
        }
        (V::Int(t), DataType::Datetime { unit, .. }, DataType::Date) => {
            V::Int(t.div_euclid(per_day(*unit)))
        }
        // A date after the year 2262 does not fit a datetime of nanoseconds.
        (V::Int(days), DataType::Date, DataType::Datetime { unit, .. }) => {
            days.checked_mul(per_day(*unit)).map_or(V::Null, V::Int)
        }
        // The other casts that the checker allows keep the value: the type changes, and the
        // form of the value stays.
        (v, _, _) => v,
    }
}

/// Returns the year, month, and day of a count of days since 1970-01-01. It uses the
/// algorithm of Howard Hinnant.
pub(crate) fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

fn dt_part(x: i64, from: &DataType, part: DtPart) -> i64 {
    let (days, tod, unit) = match from {
        DataType::Date => (x, 0, TimeUnit::Microseconds),
        DataType::Datetime { unit, .. } => (
            x.div_euclid(per_day(*unit)),
            x.rem_euclid(per_day(*unit)),
            *unit,
        ),
        DataType::Time(unit) => (0, x, *unit),
        _ => (0, 0, TimeUnit::Microseconds),
    };
    let s = per_second(unit);
    match part {
        DtPart::Year => civil(days).0,
        DtPart::Month => civil(days).1,
        DtPart::Day => civil(days).2,
        DtPart::Weekday => (days + 3).rem_euclid(7) + 1,
        DtPart::Date => days,
        DtPart::Hour => tod / (s * 3600),
        DtPart::Minute => (tod / (s * 60)) % 60,
        DtPart::Second => (tod / s) % 60,
    }
}

#[cfg(test)]
mod tests {
    use diff_table_data::{Dictionaries, Dictionary, DictionaryId};

    use super::*;
    use crate::compiler::dicts::PlanDicts;

    fn cache() -> (DictCache, DictSlot) {
        let all = Dictionaries::new();
        all.get_or_insert_with(DictionaryId::new(0), || {
            Dictionary::new(DictionaryId::new(0))
        });
        let mut plan = PlanDicts::default();
        let slot = plan.slot(DictionaryId::new(0), &all).expect("added");
        (plan.cache(), slot)
    }

    #[test]
    fn arithmetic_and_logic_follow_polars() {
        assert_eq!(int_arith(BinaryOp::FloorDiv, -7, 2), V::Int(-4));
        assert_eq!(int_arith(BinaryOp::FloorDiv, 7, -2), V::Int(-4));
        assert_eq!(int_arith(BinaryOp::Mod, -7, 3), V::Int(2));
        assert_eq!(int_arith(BinaryOp::Mod, 7, -3), V::Int(-2));
        assert_eq!(int_arith(BinaryOp::FloorDiv, 1, 0), V::Null);
        assert_eq!(int_arith(BinaryOp::TrueDiv, 1, 2), V::Float(0.5));
        assert_eq!(float_arith(BinaryOp::Mod, -7.0, 3.0), V::Float(2.0));
        let (mut d, slot) = cache();
        let d = &mut d;
        assert_eq!(
            binary(BinaryOp::And, V::Bool(false), V::Null, d),
            V::Bool(false)
        );
        assert_eq!(binary(BinaryOp::And, V::Bool(true), V::Null, d), V::Null);
        assert_eq!(
            binary(BinaryOp::Or, V::Null, V::Bool(true), d),
            V::Bool(true)
        );
        assert_eq!(
            binary(BinaryOp::Gt, V::Int(3), V::Float(2.5), d),
            V::Bool(true)
        );
        assert_eq!(binary(BinaryOp::Eq, V::Int(3), V::Null, d), V::Null);
        // NaN equals NaN and is larger than every other value, as in Polars.
        let nan = V::Float(f64::NAN);
        assert_eq!(
            binary(BinaryOp::Eq, nan.clone(), nan.clone(), d),
            V::Bool(true)
        );
        assert_eq!(
            binary(BinaryOp::Gt, nan.clone(), V::Int(1), d),
            V::Bool(true)
        );
        assert_eq!(
            binary(BinaryOp::Lt, V::Float(f64::INFINITY), nan, d),
            V::Bool(true)
        );
        assert_eq!(
            binary(BinaryOp::Eq, V::Float(-0.0), V::Float(0.0), d),
            V::Bool(true)
        );
        let id = d.intern(slot, b"abc");
        assert_eq!(
            binary(
                BinaryOp::Lt,
                V::Dict(id, slot),
                V::Str(Cow::Borrowed(b"abd")),
                d
            ),
            V::Bool(true)
        );
        assert_eq!(
            binary(
                BinaryOp::Eq,
                V::Dict(99, slot),
                V::Str(Cow::Borrowed(b"abd")),
                d
            ),
            V::Null,
            "an ID with no text compares as null"
        );
    }

    #[test]
    fn casts_and_dates() {
        let (mut d, slot) = cache();
        let d = &mut d;
        let f64t = DataType::Float64;
        assert_eq!(cast(V::Float(3.9), &f64t, &DataType::Int64, d), V::Int(3));
        assert_eq!(cast(V::Float(-3.9), &f64t, &DataType::Int64, d), V::Int(-3));
        assert_eq!(cast(V::Float(1e300), &f64t, &DataType::Int64, d), V::Null);
        assert_eq!(
            cast(V::Float(f64::NAN), &f64t, &DataType::Int32, d),
            V::Null
        );
        assert_eq!(
            cast(V::Int(1 << 40), &DataType::Int64, &DataType::Int32, d),
            V::Null
        );
        let us = DataType::Datetime {
            unit: TimeUnit::Microseconds,
            time_zone: None,
        };
        assert_eq!(
            cast(V::Int(-1), &us, &DataType::Date, d),
            V::Int(-1),
            "a time before the epoch rounds down"
        );
        let ns = DataType::Datetime {
            unit: TimeUnit::Nanoseconds,
            time_zone: None,
        };
        let year_3000 = 376_200;
        assert_eq!(
            cast(V::Int(year_3000), &DataType::Date, &ns, d),
            V::Null,
            "a date after 2262 does not fit nanoseconds"
        );
        assert_eq!(
            cast(V::Int(year_3000), &DataType::Date, &us, d),
            V::Int(year_3000 * 86_400_000_000)
        );
        assert_eq!(civil(0), (1970, 1, 1));
        assert_eq!(civil(20_454), (2026, 1, 1));
        assert_eq!(civil(-1), (1969, 12, 31));
        assert_eq!(civil(11_016), (2000, 2, 29));
        assert_eq!(
            dt_part(0, &DataType::Date, DtPart::Weekday),
            4,
            "1970-01-01 was a Thursday"
        );
        let t = 20_454 * 86_400_000_000 + (13 * 3600 + 5 * 60 + 7) * 1_000_000;
        assert_eq!(
            [DtPart::Hour, DtPart::Minute, DtPart::Second].map(|p| dt_part(t, &us, p)),
            [13, 5, 7]
        );

        // Enums are indexes of their symbols.
        let side = DataType::Enum(vec!["buy".into(), "sell".into()]);
        assert_eq!(
            cast(V::Int(1), &side, &DataType::String, d),
            V::Str(Cow::Borrowed(b"sell"))
        );
        assert_eq!(cast(V::Int(7), &side, &DataType::String, d), V::Null);
        assert_eq!(
            cast(V::Str(Cow::Borrowed(b"buy")), &DataType::String, &side, d),
            V::Int(0)
        );
        let id = d.intern(slot, b"sell");
        assert_eq!(
            cast(V::Dict(id, slot), &DataType::String, &side, d),
            V::Int(1)
        );
    }

    #[test]
    fn values_that_do_not_fit_their_column_are_null() {
        let (mut d, slot) = cache();
        let mut w = RowWriter::new(4);
        write(&mut w, &V::Str(Cow::Borrowed(b"x")), &Write::Float, &mut d);
        write(
            &mut w,
            &V::Str(Cow::Borrowed(b"east")),
            &Write::Dict(slot),
            &mut d,
        );
        let east = d.intern(slot, b"east");
        write(&mut w, &V::Dict(east, slot), &Write::Bytes, &mut d);
        write(&mut w, &V::Int(2), &Write::Float, &mut d);
        let row = w.finish().to_vec();
        let layout = diff_table_data::Layout::new(vec![
            Encoding::Float,
            Encoding::Dict(DictionaryId::new(0)),
            Encoding::Bytes,
            Encoding::Float,
        ]);
        assert_eq!(layout.float(&row, 0), None);
        assert_eq!(layout.dict(&row, 1), Some(east));
        assert_eq!(layout.bytes(&row, 2), Some(&b"east"[..]));
        assert_eq!(layout.float(&row, 3), Some(2.0));
    }
}
