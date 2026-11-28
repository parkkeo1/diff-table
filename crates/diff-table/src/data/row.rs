//! The row format: one compact byte string for each row.
//!
//! A row has three parts:
//!
//! 1. A null bitmap, with one bit for each column in `ceil(columns / 8)` bytes. Bit `i` is 1 if
//!    column `i` has a value.
//! 2. A block index, for rows of more than [`BLOCK`] columns. The columns make blocks of
//!    [`BLOCK`] columns. For each block after the first, the index holds a 4-byte little-endian
//!    offset from the start of the row to the first value of the block.
//! 3. The values of the columns that are not null, in column order. [`Encoding`] describes the
//!    bytes of each value.
//!
//! A null costs one bit, and a row has no offset for each column. To find a column, a reader
//! jumps to its block through the block index. Then it walks the values before the column in
//! that block, so a read skips at most `BLOCK - 1` values.
//!
//! Readers trust the rows that they read: a row must match the encodings of its layout. A
//! reader panics if a row is shorter than its encodings say.

use crate::data::dict::DictionaryId;
use crate::data::schema::Encoding;

/// The number of columns in one block of the block index.
pub const BLOCK: usize = 32;

/// One decoded value, in the form that its [`Encoding`] stores.
///
/// Readers that need a whole row, and tests, use it. The hot paths read single columns with a
/// [`Layout`] and do not build values.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Value {
    /// A value of an [`Encoding::Float`] column.
    Float(f64),
    /// A value of an [`Encoding::Int`] column.
    Int(i64),
    /// A value of an [`Encoding::Bytes`] column.
    Bytes(Vec<u8>),
    /// A value of an [`Encoding::Dict`] column: the ID of the string.
    Dict(u32),
    /// A value of an [`Encoding::List`] column. `None` is a null element.
    List(Vec<Option<Value>>),
    /// A value of an [`Encoding::Map`] column. Each entry has a key and a value, which can be
    /// null.
    Map(Vec<(Value, Option<Value>)>),
}

impl Value {
    /// Returns true if a column with the encoding `encoding` can store this value.
    #[must_use]
    pub fn fits(&self, encoding: &Encoding) -> bool {
        match (self, encoding) {
            (Self::Float(_), Encoding::Float)
            | (Self::Int(_), Encoding::Int)
            | (Self::Bytes(_), Encoding::Bytes)
            | (Self::Dict(_), Encoding::Dict(_)) => true,
            (Self::List(items), Encoding::List(inner)) => {
                items.iter().flatten().all(|item| item.fits(inner))
            }
            (Self::Map(entries), Encoding::Map(key, value)) => entries
                .iter()
                .all(|(k, v)| k.fits(key) && v.as_ref().is_none_or(|v| v.fits(value))),
            _ => false,
        }
    }
}

/// Writes rows into one buffer that it keeps. Push exactly one value or null for each column, in
/// order. Then [`finish`](RowWriter::finish) lends you the row, and
/// [`clear`](RowWriter::clear) starts the next row in the same buffer.
///
/// So a loop that writes many rows allocates only when a row is longer than every row before
/// it. The caller decides where each row goes, for example into a batch container, and pays for
/// one copy at most.
///
/// A row must be smaller than 4 GiB, because the block index holds 4-byte offsets.
///
/// # Examples
///
/// ```
/// use diff_table::data::{Encoding, Layout, RowWriter, Value};
///
/// let mut w = RowWriter::new(3);
/// w.float(1.5);
/// w.null();
/// w.value(&Value::List(vec![Some(Value::Int(4)), None]));
/// let row = w.finish();
///
/// let layout = Layout::new(vec![
///     Encoding::Float,
///     Encoding::Int,
///     Encoding::List(Box::new(Encoding::Int)),
/// ]);
/// assert_eq!(layout.float(row, 0), Some(1.5));
/// assert_eq!(layout.int(row, 1), None);
/// assert_eq!(
///     layout.value(row, 2),
///     Some(Value::List(vec![Some(Value::Int(4)), None]))
/// );
/// ```
#[derive(Debug)]
pub struct RowWriter {
    buf: Vec<u8>,
    columns: usize,
    next: usize,
}

impl RowWriter {
    /// Creates a writer for rows of `columns` columns.
    #[must_use]
    pub fn new(columns: usize) -> Self {
        Self {
            buf: vec![0; values_start(columns)],
            columns,
            next: 0,
        }
    }

    /// Starts a new, empty row. The writer keeps its buffer, so the next row reuses the memory.
    pub fn clear(&mut self) {
        self.buf.clear();
        self.buf.resize(values_start(self.columns), 0);
        self.next = 0;
    }

    /// Starts the next column. At the start of a block, it writes the offset of the block to the
    /// index.
    fn enter(&mut self) {
        assert!(
            self.next < self.columns,
            "too many values for a row of {} columns",
            self.columns
        );
        if self.next > 0 && self.next.is_multiple_of(BLOCK) {
            let at = index_entry(self.columns, self.next / BLOCK);
            let offset = u32::try_from(self.buf.len()).expect("a row is smaller than 4 GiB");
            self.buf[at..at + 4].copy_from_slice(&offset.to_le_bytes());
        }
    }

    /// Starts the next column, and marks it as not null.
    fn mark(&mut self) {
        self.enter();
        self.buf[self.next / 8] |= 1 << (self.next % 8);
        self.next += 1;
    }

    /// Writes a null for the next column.
    ///
    /// # Panics
    ///
    /// Panics if the row already has a value for each column.
    pub fn null(&mut self) {
        self.enter();
        self.next += 1;
    }

    /// Writes a float for the next column.
    ///
    /// # Panics
    ///
    /// Panics if the row already has a value for each column.
    pub fn float(&mut self, v: f64) {
        self.mark();
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    /// Writes an integer for the next column.
    ///
    /// # Panics
    ///
    /// Panics if the row already has a value for each column.
    pub fn int(&mut self, v: i64) {
        self.mark();
        put_varint(&mut self.buf, zigzag(v));
    }

    /// Writes a dictionary ID for the next column.
    ///
    /// # Panics
    ///
    /// Panics if the row already has a value for each column.
    pub fn dict(&mut self, id: u32) {
        self.mark();
        put_varint(&mut self.buf, u64::from(id));
    }

    /// Writes bytes for the next column.
    ///
    /// # Panics
    ///
    /// Panics if the row already has a value for each column.
    pub fn bytes(&mut self, v: &[u8]) {
        self.mark();
        put_bytes(&mut self.buf, v);
    }

    /// Writes any value for the next column, such as a list or a map. The value must fit the
    /// encoding of the column (see [`Value::fits`]).
    ///
    /// # Panics
    ///
    /// Panics if the row already has a value for each column.
    pub fn value(&mut self, v: &Value) {
        self.mark();
        put_value(&mut self.buf, v);
    }

    /// Writes a value as its encoded bytes, as [`Layout::span`] finds them. This copies a column
    /// from one row to another without a decode.
    ///
    /// # Panics
    ///
    /// Panics if the row already has a value for each column.
    pub fn raw(&mut self, encoded: &[u8]) {
        self.mark();
        self.buf.extend_from_slice(encoded);
    }

    /// Returns the row. To keep it, copy it into a container, or call `to_vec` on it. Call
    /// [`clear`](RowWriter::clear) before you write the next row.
    ///
    /// # Panics
    ///
    /// Panics if the row has fewer values than columns.
    #[must_use]
    pub fn finish(&self) -> &[u8] {
        assert_eq!(self.next, self.columns, "the row is missing values");
        &self.buf
    }
}

/// Returns the number of bytes of the null bitmap of `columns` columns.
#[must_use]
pub const fn bitmap_len(columns: usize) -> usize {
    columns.div_ceil(8)
}

/// Returns the number of bytes before the values of a row of `columns` columns: the null bitmap
/// and the block index.
#[must_use]
pub const fn values_start(columns: usize) -> usize {
    bitmap_len(columns) + 4 * columns.div_ceil(BLOCK).saturating_sub(1)
}

/// Returns the position in the row of the index entry of block `block`, which is 1 or more.
const fn index_entry(columns: usize, block: usize) -> usize {
    bitmap_len(columns) + 4 * (block - 1)
}

/// Reads single columns of rows with known encodings.
///
/// To find column `j`, a layout jumps to the block of `j` through the block index. Then it walks
/// the values of the columns before `j` in that block that are not null. The walk skips each
/// value by its encoding, and it does not decode it.
///
/// The read methods panic if the column is out of range, or if the row does not match the
/// layout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    encodings: Vec<Encoding>,
    /// The columns whose values can hold dictionary IDs.
    dict_cols: Vec<usize>,
}

impl Layout {
    /// Creates a layout of columns with the encodings `encodings`.
    #[must_use]
    pub fn new(encodings: Vec<Encoding>) -> Self {
        let dict_cols = (0..encodings.len())
            .filter(|&c| has_dict(&encodings[c]))
            .collect();
        Self {
            encodings,
            dict_cols,
        }
    }

    /// Returns true if a row can hold dictionary IDs, in a column or inside a list or a map.
    #[must_use]
    pub fn has_dictionaries(&self) -> bool {
        !self.dict_cols.is_empty()
    }

    /// Calls `f` with the dictionary and the ID of each dictionary value in `row`. This covers
    /// the IDs inside lists and maps. An ID can come more than once.
    ///
    /// # Examples
    ///
    /// ```
    /// use diff_table::data::{DictionaryId, Encoding, Layout, RowWriter};
    ///
    /// let d = DictionaryId::new(7);
    /// let layout = Layout::new(vec![Encoding::Int, Encoding::Dict(d)]);
    /// let mut w = RowWriter::new(2);
    /// w.int(1);
    /// w.dict(42);
    /// let mut ids = Vec::new();
    /// layout.dict_ids(w.finish(), |dictionary, id| ids.push((dictionary, id)));
    /// assert_eq!(ids, [(d, 42)]);
    /// ```
    pub fn dict_ids(&self, row: &[u8], mut f: impl FnMut(DictionaryId, u32)) {
        for &col in &self.dict_cols {
            if let Some((at, _)) = self.span(row, col) {
                visit_dicts(row, at, &self.encodings[col], &mut f);
            }
        }
    }

    /// Returns the encodings of the columns.
    #[must_use]
    pub fn encodings(&self) -> &[Encoding] {
        &self.encodings
    }

    /// Returns the position of the first value of block `block`.
    fn block_start(&self, row: &[u8], block: usize) -> usize {
        if block == 0 {
            return values_start(self.encodings.len());
        }
        let at = index_entry(self.encodings.len(), block);
        let offset = u32::from_le_bytes(row[at..at + 4].try_into().expect("4 bytes"));
        usize::try_from(offset).expect("an offset fits in usize")
    }

    /// Returns the position after the values of columns `from..to`, where `at` is the position
    /// of the value of column `from`.
    fn walk(&self, row: &[u8], mut at: usize, from: usize, to: usize) -> usize {
        for (i, encoding) in self.encodings[from..to].iter().enumerate() {
            if is_set(row, from + i) {
                at = skip(row, at, encoding);
            }
        }
        at
    }

    /// Returns the byte range of the encoded value of column `col`, or `None` if it is null.
    ///
    /// # Panics
    ///
    /// Panics if `col` is out of range, or if the row does not match the layout.
    #[must_use]
    pub fn span(&self, row: &[u8], col: usize) -> Option<(usize, usize)> {
        assert!(col < self.encodings.len(), "column {col} is out of range");
        if !is_set(row, col) {
            return None;
        }
        let first = col - col % BLOCK;
        let at = self.walk(row, self.block_start(row, col / BLOCK), first, col);
        Some((at, skip(row, at, &self.encodings[col])))
    }

    /// Returns the value of a `Float` column.
    #[inline]
    #[must_use]
    pub fn float(&self, row: &[u8], col: usize) -> Option<f64> {
        debug_assert_eq!(self.encodings[col], Encoding::Float);
        self.span(row, col).map(|(at, _)| read_float(row, at))
    }

    /// Returns the value of an `Int` column.
    #[inline]
    #[must_use]
    pub fn int(&self, row: &[u8], col: usize) -> Option<i64> {
        debug_assert_eq!(self.encodings[col], Encoding::Int);
        self.span(row, col).map(|(at, _)| read_int(row, at))
    }

    /// Returns the dictionary ID of a `Dict` column.
    #[inline]
    #[must_use]
    pub fn dict(&self, row: &[u8], col: usize) -> Option<u32> {
        debug_assert!(matches!(self.encodings[col], Encoding::Dict(_)));
        self.span(row, col).map(|(at, _)| read_dict(row, at))
    }

    /// Returns the bytes of a `Bytes` column.
    #[inline]
    #[must_use]
    pub fn bytes<'a>(&self, row: &'a [u8], col: usize) -> Option<&'a [u8]> {
        debug_assert_eq!(self.encodings[col], Encoding::Bytes);
        self.span(row, col).map(|(at, _)| read_bytes(row, at))
    }

    /// Decodes the value of column `col`, of any encoding.
    #[must_use]
    pub fn value(&self, row: &[u8], col: usize) -> Option<Value> {
        self.span(row, col)
            .map(|(mut at, _)| decode_value(row, &mut at, &self.encodings[col]))
    }

    /// Finds the spans of columns `0..upto` in one walk over the row (see [`Layout::span`]). It
    /// replaces the contents of `out`.
    pub fn spans(&self, row: &[u8], upto: usize, out: &mut Vec<Option<(usize, usize)>>) {
        out.clear();
        let mut at = values_start(self.encodings.len());
        for (i, encoding) in self.encodings[..upto].iter().enumerate() {
            if is_set(row, i) {
                let end = skip(row, at, encoding);
                out.push(Some((at, end)));
                at = end;
            } else {
                out.push(None);
            }
        }
    }

    /// Finds the spans of the columns `cols` in one pass over the row (see [`Layout::span`]).
    ///
    /// `cols` must be in ascending order, with no column twice. Entry `c` of `out` gets the span
    /// of column `c`. The other entries keep their values, so a reader must read only the
    /// entries of `cols`. If `out` is shorter than the last column of `cols`, it grows.
    ///
    /// This costs much less than [`Layout::spans`] when a reader needs a few columns of a wide
    /// row, because it walks only the blocks of those columns.
    ///
    /// # Panics
    ///
    /// Panics if a column of `cols` is out of range, or if `cols` is not in ascending order.
    pub fn spans_of(&self, row: &[u8], cols: &[usize], out: &mut Vec<Option<(usize, usize)>>) {
        let Some(&last) = cols.last() else {
            return;
        };
        assert!(last < self.encodings.len(), "column {last} is out of range");
        if out.len() <= last {
            out.resize(last + 1, None);
        }
        // The next column to walk, and the position of its value.
        let (mut next, mut at) = (0, values_start(self.encodings.len()));
        for &col in cols {
            assert!(col >= next, "the columns are in ascending order");
            let first = col - col % BLOCK;
            if next < first {
                (next, at) = (first, self.block_start(row, col / BLOCK));
            }
            at = self.walk(row, at, next, col);
            if is_set(row, col) {
                let end = skip(row, at, &self.encodings[col]);
                out[col] = Some((at, end));
                at = end;
            } else {
                out[col] = None;
            }
            next = col + 1;
        }
    }

    /// Decodes every column of a row.
    ///
    /// # Panics
    ///
    /// Panics if the row does not match the layout, or if it has bytes after its last value.
    #[must_use]
    pub fn decode(&self, row: &[u8]) -> Vec<Option<Value>> {
        let mut at = values_start(self.encodings.len());
        let out = self
            .encodings
            .iter()
            .enumerate()
            .map(|(i, encoding)| is_set(row, i).then(|| decode_value(row, &mut at, encoding)))
            .collect();
        assert_eq!(at, row.len(), "the row has bytes after its last value");
        out
    }
}

/// Returns the `Float` value that starts at `at`.
///
/// # Panics
///
/// Panics if the row has fewer than 8 bytes from `at`.
#[inline]
#[must_use]
pub fn read_float(row: &[u8], at: usize) -> f64 {
    let bytes: [u8; 8] = row[at..at + 8].try_into().expect("8 bytes");
    f64::from_le_bytes(bytes)
}

/// Returns the `Int` value that starts at `at`.
#[inline]
#[must_use]
pub fn read_int(row: &[u8], at: usize) -> i64 {
    unzigzag(get_varint(row, at).0)
}

/// Returns the `Dict` value that starts at `at`.
///
/// # Panics
///
/// Panics if the value does not fit in `u32`.
#[inline]
#[must_use]
pub fn read_dict(row: &[u8], at: usize) -> u32 {
    u32::try_from(get_varint(row, at).0).expect("a dictionary ID fits in u32")
}

/// Returns the `Bytes` value that starts at `at`.
///
/// # Panics
///
/// Panics if the length does not fit in `usize`.
#[inline]
#[must_use]
pub fn read_bytes(row: &[u8], at: usize) -> &[u8] {
    let (len, start) = get_varint(row, at);
    &row[start..start + usize::try_from(len).expect("a length fits in usize")]
}

/// Calls `f` with the position of each element of the `List` value that starts at `at`, or
/// with `None` for a null element. `item` is the encoding of the elements. Returns the position
/// after the list.
///
/// A reader reads each element in place with [`read_float`] and the other `read_` functions, so
/// it builds no [`Value`].
///
/// # Examples
///
/// ```
/// use diff_table::data::{Encoding, Layout, RowWriter, Value, read_int, read_list};
///
/// let mut w = RowWriter::new(1);
/// w.value(&Value::List(vec![Some(Value::Int(4)), None, Some(Value::Int(6))]));
/// let row = w.finish();
/// let layout = Layout::new(vec![Encoding::List(Box::new(Encoding::Int))]);
/// let (at, _) = layout.span(row, 0).expect("not null");
/// let mut items = Vec::new();
/// read_list(row, at, &Encoding::Int, |item| items.push(item.map(|at| read_int(row, at))));
/// assert_eq!(items, [Some(4), None, Some(6)]);
/// ```
pub fn read_list(
    row: &[u8],
    at: usize,
    item: &Encoding,
    mut f: impl FnMut(Option<usize>),
) -> usize {
    let (n, bitmap, mut next) = get_collection(row, at);
    for i in 0..n {
        if is_set(&row[bitmap..], i) {
            f(Some(next));
            next = skip(row, next, item);
        } else {
            f(None);
        }
    }
    next
}

/// Calls `f` with the position of the key of each entry of the `Map` value that starts at `at`,
/// and the position of its value, or `None` for a null value. `key` and `value` are the
/// encodings of the keys and the values. Returns the position after the map.
pub fn read_map(
    row: &[u8],
    at: usize,
    key: &Encoding,
    value: &Encoding,
    mut f: impl FnMut(usize, Option<usize>),
) -> usize {
    let (n, bitmap, mut next) = get_collection(row, at);
    for i in 0..n {
        let k = next;
        next = skip(row, next, key);
        if is_set(&row[bitmap..], i) {
            f(k, Some(next));
            next = skip(row, next, value);
        } else {
            f(k, None);
        }
    }
    next
}

fn is_set(bitmap: &[u8], i: usize) -> bool {
    bitmap[i / 8] & (1 << (i % 8)) != 0
}

/// Returns the count of a list or a map that starts at `at`, the position of its bitmap, and the
/// position after its bitmap.
fn get_collection(row: &[u8], at: usize) -> (usize, usize, usize) {
    let (n, bitmap) = get_varint(row, at);
    let n = usize::try_from(n).expect("a count fits in usize");
    (n, bitmap, bitmap + bitmap_len(n))
}

/// Returns the position after the value with the encoding `encoding` that starts at `at`.
fn skip(row: &[u8], at: usize, encoding: &Encoding) -> usize {
    match encoding {
        Encoding::Float => at + 8,
        Encoding::Int | Encoding::Dict(_) => get_varint(row, at).1,
        Encoding::Bytes => {
            let (len, next) = get_varint(row, at);
            next + usize::try_from(len).expect("a length fits in usize")
        }
        Encoding::List(inner) => {
            let (n, bitmap, mut next) = get_collection(row, at);
            if **inner == Encoding::Float {
                // Each element that is not null takes 8 bytes, so count the bits.
                let set: u32 = row[bitmap..next].iter().map(|b| b.count_ones()).sum();
                return next + 8 * usize::try_from(set).expect("a count fits in usize");
            }
            for i in 0..n {
                if is_set(&row[bitmap..], i) {
                    next = skip(row, next, inner);
                }
            }
            next
        }
        Encoding::Map(key, value) => {
            let (n, bitmap, mut next) = get_collection(row, at);
            for i in 0..n {
                next = skip(row, next, key);
                if is_set(&row[bitmap..], i) {
                    next = skip(row, next, value);
                }
            }
            next
        }
    }
}

/// Returns true if a value with the encoding `encoding` can hold dictionary IDs.
fn has_dict(encoding: &Encoding) -> bool {
    match encoding {
        Encoding::Dict(_) => true,
        Encoding::Float | Encoding::Int | Encoding::Bytes => false,
        Encoding::List(inner) => has_dict(inner),
        Encoding::Map(key, value) => has_dict(key) || has_dict(value),
    }
}

/// Calls `f` with each dictionary ID in the value with the encoding `encoding` that starts at
/// `at`, and returns the position after the value.
fn visit_dicts(
    row: &[u8],
    at: usize,
    encoding: &Encoding,
    f: &mut impl FnMut(DictionaryId, u32),
) -> usize {
    match encoding {
        Encoding::Dict(d) => {
            let (id, next) = get_varint(row, at);
            f(*d, u32::try_from(id).expect("a dictionary ID fits in u32"));
            next
        }
        Encoding::List(inner) if has_dict(inner) => {
            let (n, bitmap, mut next) = get_collection(row, at);
            for i in 0..n {
                if is_set(&row[bitmap..], i) {
                    next = visit_dicts(row, next, inner, f);
                }
            }
            next
        }
        Encoding::Map(key, value) if has_dict(encoding) => {
            let (n, bitmap, mut next) = get_collection(row, at);
            for i in 0..n {
                next = visit_dicts(row, next, key, f);
                if is_set(&row[bitmap..], i) {
                    next = visit_dicts(row, next, value, f);
                }
            }
            next
        }
        _ => skip(row, at, encoding),
    }
}

/// Decodes the value with the encoding `encoding` that starts at `at`, and moves `at` past it.
fn decode_value(row: &[u8], at: &mut usize, encoding: &Encoding) -> Value {
    match encoding {
        Encoding::Float => {
            let v = read_float(row, *at);
            *at += 8;
            Value::Float(v)
        }
        Encoding::Int => {
            let (v, next) = get_varint(row, *at);
            *at = next;
            Value::Int(unzigzag(v))
        }
        Encoding::Dict(_) => {
            let (v, next) = get_varint(row, *at);
            *at = next;
            Value::Dict(u32::try_from(v).expect("a dictionary ID fits in u32"))
        }
        Encoding::Bytes => {
            let bytes = read_bytes(row, *at).to_vec();
            *at = skip(row, *at, encoding);
            Value::Bytes(bytes)
        }
        Encoding::List(inner) => {
            let (n, bitmap, next) = get_collection(row, *at);
            *at = next;
            let items = (0..n)
                .map(|i| is_set(&row[bitmap..], i).then(|| decode_value(row, at, inner)))
                .collect();
            Value::List(items)
        }
        Encoding::Map(key, value) => {
            let (n, bitmap, next) = get_collection(row, *at);
            *at = next;
            let entries = (0..n)
                .map(|i| {
                    let k = decode_value(row, at, key);
                    let v = is_set(&row[bitmap..], i).then(|| decode_value(row, at, value));
                    (k, v)
                })
                .collect();
            Value::Map(entries)
        }
    }
}

/// Writes the bytes of `v`, with no null bit.
fn put_value(buf: &mut Vec<u8>, v: &Value) {
    match v {
        Value::Float(x) => buf.extend_from_slice(&x.to_le_bytes()),
        Value::Int(i) => put_varint(buf, zigzag(*i)),
        Value::Dict(id) => put_varint(buf, u64::from(*id)),
        Value::Bytes(b) => put_bytes(buf, b),
        Value::List(items) => {
            put_bitmap(buf, items.iter().map(Option::is_some));
            for item in items.iter().flatten() {
                put_value(buf, item);
            }
        }
        Value::Map(entries) => {
            put_bitmap(buf, entries.iter().map(|(_, v)| v.is_some()));
            for (k, v) in entries {
                put_value(buf, k);
                if let Some(v) = v {
                    put_value(buf, v);
                }
            }
        }
    }
}

/// Writes a varint count of `present`, then a bitmap with a 1 for each true item.
fn put_bitmap(buf: &mut Vec<u8>, present: impl ExactSizeIterator<Item = bool>) {
    let n = present.len();
    put_varint(buf, n as u64);
    let start = buf.len();
    buf.resize(start + bitmap_len(n), 0);
    for (i, set) in present.enumerate() {
        if set {
            buf[start + i / 8] |= 1 << (i % 8);
        }
    }
}

fn put_bytes(buf: &mut Vec<u8>, v: &[u8]) {
    put_varint(buf, v.len() as u64);
    buf.extend_from_slice(v);
}

fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)).cast_unsigned()
}

fn unzigzag(v: u64) -> i64 {
    (v >> 1).cast_signed() ^ -(v & 1).cast_signed()
}

// Each byte takes the low 7 bits, so the truncation is the encoding.
#[allow(clippy::cast_possible_truncation)]
fn put_varint(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push((v as u8) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

fn get_varint(buf: &[u8], mut at: usize) -> (u64, usize) {
    let mut v = 0u64;
    let mut shift = 0;
    loop {
        let b = buf[at];
        at += 1;
        v |= u64::from(b & 0x7f) << shift;
        if b < 0x80 {
            return (v, at);
        }
        shift += 7;
        assert!(shift < 64, "a varint in a row has more than 10 bytes");
    }
}

#[cfg(test)]
mod tests;
