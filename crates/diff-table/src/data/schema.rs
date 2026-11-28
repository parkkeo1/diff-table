//! How a row stores each column: encodings, columns, and schemas.

use rustc_hash::FxHashSet;
use serde::{Deserialize, Serialize};

use crate::data::dict::DictionaryId;
use crate::data::dtype::{DataType, Field};

/// How a row stores the values of a column. Each [`DataType`] has a default encoding, which
/// [`Encoding::of`] gives. Text can also go into a dictionary, as
/// [`Encoding::with_dictionary`] gives.
///
/// | Encoding | Bytes | Logical types |
/// |---|---|---|
/// | `Float` | 8 bytes, little-endian IEEE 754 | `Float32`, `Float64` |
/// | `Int` | A zigzag LEB128 varint | `Boolean`, the integers, `Enum` (the index of the symbol), and the temporal types |
/// | `Bytes` | A varint length, then the bytes | `String` |
/// | `Dict` | A varint dictionary ID | `String` |
/// | `List` | A varint count, a null bitmap of the elements, then the elements that are not null | `List` |
/// | `Map` | A varint count, a null bitmap of the values, then each key and the value if it is not null | `Map` |
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Encoding {
    /// An `f64`.
    Float,
    /// An `i64`.
    Int,
    /// Bytes with a length.
    Bytes,
    /// The ID of a string in a dictionary.
    Dict(DictionaryId),
    /// A list. The elements use the inner encoding.
    List(Box<Encoding>),
    /// A map. The keys use the first encoding, which is `Bytes` or `Dict`. The values use the
    /// second.
    Map(Box<Encoding>, Box<Encoding>),
}

impl Encoding {
    /// Returns the default encoding of `dtype`. Text uses `Bytes`.
    #[must_use]
    pub fn of(dtype: &DataType) -> Self {
        Self::build(dtype, None)
    }

    /// Returns the encoding of `dtype` with each text value in the dictionary `dictionary`. This
    /// covers a `String`, the text elements of a list, and the keys and text values of a map.
    #[must_use]
    pub fn with_dictionary(dtype: &DataType, dictionary: DictionaryId) -> Self {
        Self::build(dtype, Some(dictionary))
    }

    fn build(dtype: &DataType, dictionary: Option<DictionaryId>) -> Self {
        let text = || dictionary.map_or(Self::Bytes, Self::Dict);
        match dtype {
            DataType::Float32 | DataType::Float64 => Self::Float,
            DataType::Null
            | DataType::Boolean
            | DataType::Int32
            | DataType::Int64
            | DataType::Enum(_)
            | DataType::Date
            | DataType::Time(_)
            | DataType::Datetime { .. } => Self::Int,
            DataType::String => text(),
            DataType::List(inner) => Self::List(Box::new(Self::build(inner, dictionary))),
            DataType::Map(inner) => {
                Self::Map(Box::new(text()), Box::new(Self::build(inner, dictionary)))
            }
        }
    }

    /// Returns true if a column of type `dtype` can use this encoding.
    #[must_use]
    pub fn fits(&self, dtype: &DataType) -> bool {
        match (self, dtype) {
            (Self::Bytes | Self::Dict(_), DataType::String)
            | (Self::Float, DataType::Float32 | DataType::Float64) => true,
            (Self::Int, t) => {
                t.is_integer()
                    || t.is_temporal()
                    || matches!(t, DataType::Null | DataType::Boolean | DataType::Enum(_))
            }
            (Self::List(inner), DataType::List(t)) => inner.fits(t),
            (Self::Map(key, value), DataType::Map(t)) => {
                matches!(**key, Self::Bytes | Self::Dict(_)) && value.fits(t)
            }
            _ => false,
        }
    }

    /// Returns the dictionaries that this encoding uses, in the order that they first appear.
    #[must_use]
    pub fn dictionaries(&self) -> Vec<DictionaryId> {
        let mut out = Vec::new();
        self.collect_dictionaries(&mut out);
        out
    }

    fn collect_dictionaries(&self, out: &mut Vec<DictionaryId>) {
        match self {
            Self::Dict(id) if !out.contains(id) => out.push(*id),
            Self::List(inner) => inner.collect_dictionaries(out),
            Self::Map(key, value) => {
                key.collect_dictionaries(out);
                value.collect_dictionaries(out);
            }
            _ => {}
        }
    }
}

/// One column of a table: its field and the encoding of its values.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Column {
    /// The name and the logical type.
    pub field: Field,
    /// How a row stores the values.
    pub encoding: Encoding,
}

impl Column {
    /// Creates a column with the default encoding of its type.
    #[must_use]
    pub fn new(field: Field) -> Self {
        let encoding = Encoding::of(&field.dtype);
        Self { field, encoding }
    }

    /// Creates a column whose text values go into the dictionary `dictionary`.
    #[must_use]
    pub fn with_dictionary(field: Field, dictionary: DictionaryId) -> Self {
        let encoding = Encoding::with_dictionary(&field.dtype, dictionary);
        Self { field, encoding }
    }

    /// Returns the name of the column.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.field.name
    }

    /// Returns the logical type of the column.
    #[must_use]
    pub fn dtype(&self) -> &DataType {
        &self.field.dtype
    }
}

/// The columns of a row, in order.
///
/// A schema that arrives from another process goes through the checks of [`Schema::new`]
/// too, so every schema is valid.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "SchemaColumns")]
pub struct Schema {
    columns: Vec<Column>,
}

/// The form of a [`Schema`] on the wire, before its checks.
#[derive(Deserialize)]
struct SchemaColumns {
    columns: Vec<Column>,
}

impl TryFrom<SchemaColumns> for Schema {
    type Error = SchemaError;

    fn try_from(raw: SchemaColumns) -> Result<Self, SchemaError> {
        Self::new(raw.columns)
    }
}

impl Schema {
    /// Creates a schema.
    ///
    /// # Errors
    ///
    /// Returns an error if two columns have the same name, or if an encoding does not fit the
    /// type of its column.
    pub fn new(columns: Vec<Column>) -> Result<Self, SchemaError> {
        let mut names = FxHashSet::default();
        for column in &columns {
            if !column.encoding.fits(&column.field.dtype) {
                return Err(SchemaError::Encoding {
                    column: column.field.name.clone(),
                    dtype: column.field.dtype.clone(),
                });
            }
            if !names.insert(column.field.name.as_str()) {
                return Err(SchemaError::Duplicate(column.field.name.clone()));
            }
        }
        Ok(Self { columns })
    }

    /// Returns the columns, in order.
    #[must_use]
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    /// Returns the number of columns.
    #[must_use]
    pub fn len(&self) -> usize {
        self.columns.len()
    }

    /// Returns true if the schema has no columns.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// Returns the position and the column with the name `name`.
    #[must_use]
    pub fn find(&self, name: &str) -> Option<(usize, &Column)> {
        self.columns
            .iter()
            .enumerate()
            .find(|(_, c)| c.field.name == name)
    }

    /// Returns the encodings of the columns, in order, for a [`Layout`](crate::data::Layout).
    #[must_use]
    pub fn encodings(&self) -> Vec<Encoding> {
        self.columns.iter().map(|c| c.encoding.clone()).collect()
    }
}

/// The error of [`Schema::new`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SchemaError {
    /// Two columns have the same name.
    #[error("two columns have the name {0:?}")]
    Duplicate(String),
    /// An encoding does not fit the type of its column.
    #[error("the encoding of column {column:?} does not fit its type {dtype}")]
    Encoding {
        /// The name of the column.
        column: String,
        /// The type of the column.
        dtype: DataType,
    },
}

#[cfg(test)]
mod tests {
    use super::{Column, Encoding, Schema, SchemaError};
    use crate::data::{DataType, DictionaryId, Field};

    #[test]
    fn a_dictionary_covers_every_text_position() {
        let id = DictionaryId::new(7);
        let dtype = DataType::Map(Box::new(DataType::List(Box::new(DataType::String))));
        let encoding = Encoding::with_dictionary(&dtype, id);
        assert_eq!(
            encoding,
            Encoding::Map(
                Box::new(Encoding::Dict(id)),
                Box::new(Encoding::List(Box::new(Encoding::Dict(id))))
            )
        );
        assert!(encoding.fits(&dtype));
        assert_eq!(encoding.dictionaries(), vec![id]);
        assert_eq!(Encoding::of(&dtype).dictionaries(), Vec::new());
    }

    #[test]
    fn a_schema_rejects_bad_columns() {
        let price = Field::new("price", DataType::Float64, true);
        let bad = Column {
            field: price.clone(),
            encoding: Encoding::Int,
        };
        assert!(matches!(
            Schema::new(vec![bad]),
            Err(SchemaError::Encoding { .. })
        ));
        let twice = vec![Column::new(price.clone()), Column::new(price)];
        // Postcard writes a struct of one field as the field, so these bytes are a schema.
        let bytes = postcard::to_allocvec(&twice).expect("encodes");
        assert!(
            postcard::from_bytes::<Schema>(&bytes).is_err(),
            "a schema from the wire gets the same checks"
        );
        assert_eq!(
            Schema::new(twice),
            Err(SchemaError::Duplicate("price".to_string()))
        );
    }

    #[test]
    fn a_schema_finds_columns_by_name() {
        let schema = Schema::new(vec![
            Column::new(Field::new("id", DataType::Int64, false)),
            Column::with_dictionary(
                Field::new("region", DataType::String, true),
                DictionaryId::new(0),
            ),
        ])
        .expect("valid schema");
        let (at, column) = schema.find("region").expect("a column");
        assert_eq!(at, 1);
        assert_eq!(column.encoding, Encoding::Dict(DictionaryId::new(0)));
        assert!(schema.find("missing").is_none());
    }
}
