//! Rows of the row format to Arrow IPC, the format of rows for clients.
//!
//! An [`Encoder`] knows the columns of one node. It encodes rows, each a key and a row, to one
//! Arrow record batch in an IPC stream. The first column is [`KEY_COLUMN`], with the keys as
//! binary values. The columns of the node follow:
//!
//! | Logical type | Encoding | Arrow type |
//! |---|---|---|
//! | `Null` | `Int` | `Null` |
//! | `Boolean` | `Int` | `Boolean` |
//! | `Int32`, `Int64` | `Int` | `Int32`, `Int64` |
//! | `Float32`, `Float64` | `Float` | `Float32`, `Float64` |
//! | `String` | `Bytes` | `Utf8` |
//! | `String` | `Dict` | `Dictionary<UInt32, Utf8>`, with only the strings of the batch |
//! | `Enum` | `Int` | `Dictionary<UInt32, Utf8>`, with all the symbols |
//! | `Date` | `Int` | `Date32` |
//! | `Time` | `Int` | `Time32(ms)`, `Time64(us)`, `Time64(ns)` |
//! | `Datetime` | `Int` | `Timestamp(unit, time_zone)` |
//! | `List` | `List` | `List`, with the items in the form of their own type |
//! | `Map` | `Map` | `Map`, with `Utf8` keys |
//!
//! The encoder reads each value in place, so it builds no value for each row. It reads the
//! strings of dictionary columns from the dictionaries that the view server learned from its
//! row links, once for each distinct ID in a batch.
//!
//! Clients receive rows in **parts**. Each part is an IPC stream of at most [`PART_BYTES`], so
//! it fits in one message of the client protocol. [`Encoder::parts`] splits rows into parts,
//! and [`key_parts`] does the same for the keys of removed rows, which have only the key
//! column.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::builder::{
    ArrayBuilder, BinaryBuilder, BooleanBuilder, Date32Builder, Float32Builder, Float64Builder,
    Int32Builder, Int64Builder, StringBuilder, Time32MillisecondBuilder, Time64MicrosecondBuilder,
    Time64NanosecondBuilder, TimestampMicrosecondBuilder, TimestampMillisecondBuilder,
    TimestampNanosecondBuilder, UInt32Builder,
};
use arrow_array::types::UInt32Type;
use arrow_array::{
    Array, ArrayRef, DictionaryArray, ListArray, MapArray, NullArray, RecordBatch, StringArray,
    StructArray,
};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer, ScalarBuffer};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{ArrowError, Field, Fields, Schema as ArrowSchema};
use diff_table_data::{
    DataType, Dictionaries, Dictionary, DictionaryId, Encoding, Layout, Schema, TimeUnit,
    read_bytes, read_dict, read_float, read_int, read_list, read_map,
};
use rustc_hash::FxHashMap;

/// The name of the key column, the first column of each batch.
pub const KEY_COLUMN: &str = "__key";

/// The largest size of a part, in bytes. A message of the client protocol holds at most one
/// part of rows and one part of keys, whose sizes together are at most this size. So a message
/// stays below 4 MiB, the default message limit of gRPC and Connect clients.
pub const PART_BYTES: usize = 3 << 20;

/// Why rows do not encode.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EncodeError {
    /// An integer does not fit the Arrow type of its column, such as an `Int32` value out of
    /// range.
    #[error("the value {value} does not fit the type {dtype} of column {column:?}")]
    OutOfRange {
        /// The column.
        column: String,
        /// The type of the column.
        dtype: DataType,
        /// The value.
        value: i64,
    },
    /// Text is not UTF-8.
    #[error("column {column:?} has text that is not UTF-8")]
    Utf8 {
        /// The column.
        column: String,
    },
    /// A dictionary ID has no string in the view server.
    #[error("column {column:?} has the ID {id} of dictionary {dictionary}, which has no string")]
    UnknownString {
        /// The column.
        column: String,
        /// The dictionary.
        dictionary: DictionaryId,
        /// The ID.
        id: u32,
    },
    /// One row encodes to more than the limit of a part.
    #[error("a row encodes to {bytes} bytes, more than the limit of {limit} bytes for a part")]
    TooLarge {
        /// The size of the row in Arrow IPC.
        bytes: usize,
        /// The limit.
        limit: usize,
    },
    /// Arrow did not build the batch or the stream.
    #[error("the Arrow library did not build the batch or the stream")]
    Arrow(#[from] ArrowError),
}

/// A value that does not encode, before the encoder adds the name of its column.
#[derive(Debug)]
enum Fault {
    OutOfRange(i64),
    Utf8,
    UnknownString(DictionaryId, u32),
}

/// Encodes the rows of one node to Arrow. See the [module docs](self).
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
///
/// use arrow_array::cast::AsArray;
/// use arrow_array::types::Float64Type;
/// use diff_table_data::{Column, DataType, Field, RowWriter, Schema};
/// use diff_table_view::arrow::Encoder;
///
/// let schema = Schema::new(vec![Column::new(Field::new("price", DataType::Float64, true))])?;
/// let encoder = Encoder::new(schema, Arc::default());
/// let mut w = RowWriter::new(1);
/// w.float(2.5);
/// let batch = encoder.batch([(&b"k1"[..], w.finish())].into_iter())?;
///
/// let price = batch.column_by_name("price").expect("a column");
/// assert_eq!(price.as_primitive::<Float64Type>().value(0), 2.5);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub struct Encoder {
    schema: Schema,
    layout: Layout,
    dictionaries: Arc<Dictionaries>,
}

impl Encoder {
    /// Creates the encoder of the columns `schema`, which reads strings from `dictionaries`.
    #[must_use]
    pub fn new(schema: Schema, dictionaries: Arc<Dictionaries>) -> Self {
        let layout = Layout::new(schema.encodings());
        Self {
            schema,
            layout,
            dictionaries,
        }
    }

    /// Encodes `rows`, each a key and a row, to one record batch.
    ///
    /// # Errors
    ///
    /// Returns an error if a value does not fit the Arrow type of its column, if text is not
    /// UTF-8, or if a dictionary ID has no string.
    pub fn batch<'a>(
        &self,
        rows: impl ExactSizeIterator<Item = (&'a [u8], &'a [u8])>,
    ) -> Result<RecordBatch, EncodeError> {
        let mut keys = BinaryBuilder::with_capacity(rows.len(), 0);
        let mut columns: Vec<Col> = self
            .schema
            .columns()
            .iter()
            .map(|c| Col::new(c.dtype(), &c.encoding, &self.dictionaries, false))
            .collect();
        let mut spans = Vec::with_capacity(columns.len());
        for (key, row) in rows {
            keys.append_value(key);
            self.layout.spans(row, columns.len(), &mut spans);
            for (i, col) in columns.iter_mut().enumerate() {
                col.append(row, spans[i].map(|(at, _)| at))
                    .map_err(|fault| self.error(i, fault))?;
            }
        }
        let mut fields = vec![Field::new(
            KEY_COLUMN,
            arrow_schema::DataType::Binary,
            false,
        )];
        let mut arrays: Vec<ArrayRef> = vec![Arc::new(keys.finish())];
        for (column, col) in self.schema.columns().iter().zip(columns) {
            let array = col.finish()?;
            fields.push(Field::new(
                column.name(),
                array.data_type().clone(),
                column.field.nullable,
            ));
            arrays.push(array);
        }
        Ok(RecordBatch::try_new(
            Arc::new(ArrowSchema::new(fields)),
            arrays,
        )?)
    }

    /// Encodes `rows` to an Arrow IPC stream with one record batch.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Encoder::batch`].
    pub fn ipc<'a>(
        &self,
        rows: impl ExactSizeIterator<Item = (&'a [u8], &'a [u8])>,
    ) -> Result<Vec<u8>, EncodeError> {
        ipc(&self.batch(rows)?)
    }

    /// Encodes `rows`, each a key and a row, to IPC streams of at most [`PART_BYTES`] each.
    /// The parts keep the order of the rows. No rows give no parts.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Encoder::batch`], and [`EncodeError::TooLarge`] if one row
    /// does not fit in a part.
    pub fn parts<K, R>(&self, rows: &[(K, R)]) -> Result<Vec<Vec<u8>>, EncodeError>
    where
        K: AsRef<[u8]>,
        R: AsRef<[u8]>,
    {
        split(rows.len(), PART_BYTES, |range| {
            self.ipc(rows[range].iter().map(|(k, r)| (k.as_ref(), r.as_ref())))
        })
    }

    fn error(&self, col: usize, fault: Fault) -> EncodeError {
        let column = &self.schema.columns()[col];
        let name = column.name().to_string();
        match fault {
            Fault::OutOfRange(value) => EncodeError::OutOfRange {
                column: name,
                dtype: column.dtype().clone(),
                value,
            },
            Fault::Utf8 => EncodeError::Utf8 { column: name },
            Fault::UnknownString(dictionary, id) => EncodeError::UnknownString {
                column: name,
                dictionary,
                id,
            },
        }
    }
}

/// The strings of one dictionary that a batch uses, so the encoder reads each ID once.
#[derive(Debug)]
struct Strings {
    id: DictionaryId,
    dictionary: Option<Arc<Dictionary>>,
    cache: FxHashMap<u32, Arc<[u8]>>,
}

impl Strings {
    fn new(id: DictionaryId, dictionaries: &Dictionaries) -> Self {
        Self {
            id,
            dictionary: dictionaries.get(id),
            cache: FxHashMap::default(),
        }
    }

    fn text(&mut self, id: u32) -> Result<&str, Fault> {
        if !self.cache.contains_key(&id) {
            let text = self
                .dictionary
                .as_ref()
                .and_then(|d| d.known(id))
                .ok_or(Fault::UnknownString(self.id, id))?;
            self.cache.insert(id, text);
        }
        std::str::from_utf8(&self.cache[&id]).map_err(|_| Fault::Utf8)
    }
}

/// The builder of one Arrow column, or of the items of a list or a map.
#[derive(Debug)]
enum Col {
    Null(usize),
    Bool(BooleanBuilder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Date(Date32Builder),
    TimeMs(Time32MillisecondBuilder),
    TimeUs(Time64MicrosecondBuilder),
    TimeNs(Time64NanosecondBuilder),
    TimestampMs(TimestampMillisecondBuilder),
    TimestampUs(TimestampMicrosecondBuilder),
    TimestampNs(TimestampNanosecondBuilder),
    /// Text as `Utf8`, from `Bytes`, or from `Dict` with its strings.
    Text(StringBuilder, Option<Strings>),
    /// Dictionary text as `Dictionary<UInt32, Utf8>`, with the strings of the batch. `seen`
    /// gives the key in the batch of each dictionary ID.
    DictText {
        keys: UInt32Builder,
        values: StringBuilder,
        seen: FxHashMap<u32, u32>,
        strings: Strings,
    },
    Enum {
        keys: UInt32Builder,
        symbols: Arc<StringArray>,
    },
    List {
        item: Encoding,
        offsets: Vec<i32>,
        nulls: NullBufferBuilder,
        items: Box<Col>,
    },
    Map {
        key: Encoding,
        value: Encoding,
        offsets: Vec<i32>,
        nulls: NullBufferBuilder,
        keys: Box<Col>,
        values: Box<Col>,
    },
}

impl Col {
    /// Creates the builder of values of `dtype` that use `encoding`. With `plain`, text is
    /// `Utf8` also when it uses a dictionary, as the keys of a map are.
    fn new(dtype: &DataType, encoding: &Encoding, dicts: &Dictionaries, plain: bool) -> Self {
        match (dtype, encoding) {
            (DataType::Null, _) => Self::Null(0),
            (DataType::Boolean, _) => Self::Bool(BooleanBuilder::new()),
            (DataType::Int32, _) => Self::Int32(Int32Builder::new()),
            (DataType::Int64, _) => Self::Int64(Int64Builder::new()),
            (DataType::Float32, _) => Self::Float32(Float32Builder::new()),
            (DataType::Float64, _) => Self::Float64(Float64Builder::new()),
            (DataType::Date, _) => Self::Date(Date32Builder::new()),
            (DataType::Time(TimeUnit::Milliseconds), _) => {
                Self::TimeMs(Time32MillisecondBuilder::new())
            }
            (DataType::Time(TimeUnit::Microseconds), _) => {
                Self::TimeUs(Time64MicrosecondBuilder::new())
            }
            (DataType::Time(TimeUnit::Nanoseconds), _) => {
                Self::TimeNs(Time64NanosecondBuilder::new())
            }
            (DataType::Datetime { unit, time_zone }, _) => {
                let zone = time_zone.as_deref();
                match unit {
                    TimeUnit::Milliseconds => Self::TimestampMs(
                        TimestampMillisecondBuilder::new().with_timezone_opt(zone),
                    ),
                    TimeUnit::Microseconds => Self::TimestampUs(
                        TimestampMicrosecondBuilder::new().with_timezone_opt(zone),
                    ),
                    TimeUnit::Nanoseconds => {
                        Self::TimestampNs(TimestampNanosecondBuilder::new().with_timezone_opt(zone))
                    }
                }
            }
            (DataType::String, Encoding::Dict(id)) if !plain => Self::DictText {
                keys: UInt32Builder::new(),
                values: StringBuilder::new(),
                seen: FxHashMap::default(),
                strings: Strings::new(*id, dicts),
            },
            (DataType::String, Encoding::Dict(id)) => {
                Self::Text(StringBuilder::new(), Some(Strings::new(*id, dicts)))
            }
            (DataType::String, _) => Self::Text(StringBuilder::new(), None),
            (DataType::Enum(symbols), _) => Self::Enum {
                keys: UInt32Builder::new(),
                symbols: Arc::new(StringArray::from_iter_values(symbols)),
            },
            (DataType::List(inner), Encoding::List(item)) => Self::List {
                item: (**item).clone(),
                offsets: vec![0],
                nulls: NullBufferBuilder::new(0),
                items: Box::new(Self::new(inner, item, dicts, false)),
            },
            (DataType::Map(inner), Encoding::Map(key, value)) => Self::Map {
                key: (**key).clone(),
                value: (**value).clone(),
                offsets: vec![0],
                nulls: NullBufferBuilder::new(0),
                keys: Box::new(Self::new(&DataType::String, key, dicts, true)),
                values: Box::new(Self::new(inner, value, dicts, false)),
            },
            (DataType::List(_) | DataType::Map(_), _) => {
                unreachable!("a schema checks that each encoding fits its type")
            }
        }
    }

    /// Adds the value that starts at `at` in `row`, or a null for `None`.
    fn append(&mut self, row: &[u8], at: Option<usize>) -> Result<(), Fault> {
        let int = |at: usize| read_int(row, at);
        let narrow = |v: i64| i32::try_from(v).map_err(|_| Fault::OutOfRange(v));
        match self {
            Self::Null(n) => *n += 1,
            Self::Bool(b) => b.append_option(at.map(|at| int(at) != 0)),
            Self::Int32(b) => b.append_option(at.map(int).map(narrow).transpose()?),
            Self::Int64(b) => b.append_option(at.map(int)),
            #[allow(
                clippy::cast_possible_truncation,
                reason = "a Float32 column holds values that fit f32"
            )]
            Self::Float32(b) => b.append_option(at.map(|at| read_float(row, at) as f32)),
            Self::Float64(b) => b.append_option(at.map(|at| read_float(row, at))),
            Self::Date(b) => b.append_option(at.map(int).map(narrow).transpose()?),
            Self::TimeMs(b) => b.append_option(at.map(int).map(narrow).transpose()?),
            Self::TimeUs(b) => b.append_option(at.map(int)),
            Self::TimeNs(b) => b.append_option(at.map(int)),
            Self::TimestampMs(b) => b.append_option(at.map(int)),
            Self::TimestampUs(b) => b.append_option(at.map(int)),
            Self::TimestampNs(b) => b.append_option(at.map(int)),
            Self::Text(b, strings) => match (at, strings) {
                (None, _) => b.append_null(),
                (Some(at), None) => {
                    let text = std::str::from_utf8(read_bytes(row, at)).map_err(|_| Fault::Utf8)?;
                    b.append_value(text);
                }
                (Some(at), Some(strings)) => b.append_value(strings.text(read_dict(row, at))?),
            },
            Self::DictText {
                keys,
                values,
                seen,
                strings,
            } => match at {
                None => keys.append_null(),
                Some(at) => {
                    let id = read_dict(row, at);
                    let key = match seen.get(&id) {
                        Some(&key) => key,
                        None => {
                            values.append_value(strings.text(id)?);
                            let key = u32::try_from(seen.len())
                                .expect("a batch has fewer than 2^32 strings");
                            seen.insert(id, key);
                            key
                        }
                    };
                    keys.append_value(key);
                }
            },
            Self::Enum { keys, symbols } => match at {
                None => keys.append_null(),
                Some(at) => {
                    let v = int(at);
                    let index = u32::try_from(v)
                        .ok()
                        .filter(|&i| (i as usize) < symbols.len())
                        .ok_or(Fault::OutOfRange(v))?;
                    keys.append_value(index);
                }
            },
            Self::List {
                item,
                offsets,
                nulls,
                items,
            } => {
                let mut result = Ok(());
                if let Some(at) = at {
                    read_list(row, at, item, |item_at| {
                        if result.is_ok() {
                            result = items.append(row, item_at);
                        }
                    });
                }
                result?;
                offsets
                    .push(i32::try_from(items.len()).expect("a batch has fewer than 2^31 items"));
                nulls.append(at.is_some());
            }
            Self::Map {
                key,
                value,
                offsets,
                nulls,
                keys,
                values,
            } => {
                let mut result = Ok(());
                if let Some(at) = at {
                    read_map(row, at, key, value, |k, v| {
                        if result.is_ok() {
                            result = keys
                                .append(row, Some(k))
                                .and_then(|()| values.append(row, v));
                        }
                    });
                }
                result?;
                offsets
                    .push(i32::try_from(keys.len()).expect("a batch has fewer than 2^31 entries"));
                nulls.append(at.is_some());
            }
        }
        Ok(())
    }

    /// Returns the number of values so far.
    fn len(&self) -> usize {
        match self {
            Self::Null(n) => *n,
            Self::Bool(b) => b.len(),
            Self::Int32(b) => b.len(),
            Self::Date(b) => b.len(),
            Self::Int64(b) => b.len(),
            Self::Float32(b) => b.len(),
            Self::Float64(b) => b.len(),
            Self::TimeMs(b) => b.len(),
            Self::TimeUs(b) => b.len(),
            Self::TimeNs(b) => b.len(),
            Self::TimestampMs(b) => b.len(),
            Self::TimestampUs(b) => b.len(),
            Self::TimestampNs(b) => b.len(),
            Self::Text(b, _) => b.len(),
            Self::DictText { keys, .. } | Self::Enum { keys, .. } => keys.len(),
            Self::List { offsets, .. } | Self::Map { offsets, .. } => offsets.len() - 1,
        }
    }

    /// Returns the Arrow array of the values.
    fn finish(self) -> Result<ArrayRef, ArrowError> {
        Ok(match self {
            Self::Null(n) => Arc::new(NullArray::new(n)),
            Self::Bool(mut b) => Arc::new(b.finish()),
            Self::Int32(mut b) => Arc::new(b.finish()),
            Self::Int64(mut b) => Arc::new(b.finish()),
            Self::Float32(mut b) => Arc::new(b.finish()),
            Self::Float64(mut b) => Arc::new(b.finish()),
            Self::Date(mut b) => Arc::new(b.finish()),
            Self::TimeMs(mut b) => Arc::new(b.finish()),
            Self::TimeUs(mut b) => Arc::new(b.finish()),
            Self::TimeNs(mut b) => Arc::new(b.finish()),
            Self::TimestampMs(mut b) => Arc::new(b.finish()),
            Self::TimestampUs(mut b) => Arc::new(b.finish()),
            Self::TimestampNs(mut b) => Arc::new(b.finish()),
            Self::Text(mut b, _) => Arc::new(b.finish()),
            Self::DictText {
                mut keys,
                mut values,
                ..
            } => Arc::new(DictionaryArray::<UInt32Type>::try_new(
                keys.finish(),
                Arc::new(values.finish()),
            )?),
            Self::Enum { mut keys, symbols } => Arc::new(DictionaryArray::<UInt32Type>::try_new(
                keys.finish(),
                symbols,
            )?),
            Self::List {
                offsets,
                mut nulls,
                items,
                ..
            } => {
                let items = items.finish()?;
                let field = Arc::new(Field::new("item", items.data_type().clone(), true));
                Arc::new(ListArray::try_new(
                    field,
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    items,
                    nulls.finish(),
                )?)
            }
            Self::Map {
                offsets,
                mut nulls,
                keys,
                values,
                ..
            } => {
                let (keys, values) = (keys.finish()?, values.finish()?);
                let fields = Fields::from(vec![
                    Field::new("keys", keys.data_type().clone(), false),
                    Field::new("values", values.data_type().clone(), true),
                ]);
                let entries = StructArray::try_new(fields.clone(), vec![keys, values], None)?;
                let field = Arc::new(Field::new(
                    "entries",
                    arrow_schema::DataType::Struct(fields),
                    false,
                ));
                Arc::new(MapArray::try_new(
                    field,
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    entries,
                    nulls.finish(),
                    false,
                )?)
            }
        })
    }
}

/// Encodes the keys of removed rows to IPC streams of at most [`PART_BYTES`] each. Each
/// stream has one record batch with only the key column. No keys give no parts.
///
/// # Errors
///
/// Returns an error if Arrow does not build a stream, and [`EncodeError::TooLarge`] if one key
/// does not fit in a part.
pub fn key_parts<K: AsRef<[u8]>>(keys: &[K]) -> Result<Vec<Vec<u8>>, EncodeError> {
    split(keys.len(), PART_BYTES, |range| {
        let keys = &keys[range];
        let mut builder = BinaryBuilder::with_capacity(keys.len(), 0);
        for key in keys {
            builder.append_value(key);
        }
        let schema = ArrowSchema::new(vec![Field::new(
            KEY_COLUMN,
            arrow_schema::DataType::Binary,
            false,
        )]);
        let array: ArrayRef = Arc::new(builder.finish());
        ipc(&RecordBatch::try_new(Arc::new(schema), vec![array])?)
    })
}

fn ipc(batch: &RecordBatch) -> Result<Vec<u8>, EncodeError> {
    let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema())?;
    writer.write(batch)?;
    writer.finish()?;
    Ok(writer.into_inner()?)
}

/// The most items that the first try of [`split`] encodes.
const PROBE: usize = 4096;

/// Splits `len` items into parts of at most `limit` bytes. `encode` encodes a range of the
/// items.
///
/// Most changes are small, so the first try encodes them all at once. A larger change first
/// encodes [`PROBE`] items, and their size gives the number of items for each part. So a large
/// snapshot never encodes in one piece. Each part aims at 3/4 of the limit, and a part that is
/// still too large splits in half.
fn split(
    len: usize,
    limit: usize,
    encode: impl Fn(Range<usize>) -> Result<Vec<u8>, EncodeError>,
) -> Result<Vec<Vec<u8>>, EncodeError> {
    if len == 0 {
        return Ok(Vec::new());
    }
    let probe_len = len.min(PROBE);
    let probe = encode(0..probe_len)?;
    if probe_len == len && probe.len() <= limit {
        return Ok(vec![probe]);
    }
    let target = limit / 4 * 3;
    // A product that saturates gives parts that are too large, and they split in half.
    let per_part = (probe_len.saturating_mul(target) / probe.len().max(1)).max(1);
    drop(probe);
    let mut parts = Vec::new();
    // The ranges still to encode, last range first.
    let mut todo: Vec<Range<usize>> = (0..len)
        .step_by(per_part)
        .map(|start| start..len.min(start + per_part))
        .rev()
        .collect();
    while let Some(range) = todo.pop() {
        let bytes = encode(range.clone())?;
        if bytes.len() <= limit {
            parts.push(bytes);
        } else if range.len() == 1 {
            return Err(EncodeError::TooLarge {
                bytes: bytes.len(),
                limit,
            });
        } else {
            let mid = range.start + range.len() / 2;
            todo.push(mid..range.end);
            todo.push(range.start..mid);
        }
    }
    Ok(parts)
}

#[cfg(test)]
mod tests;
