//! The logical types of columns, and the fields of a table.

use std::fmt;

use serde::{Deserialize, Serialize};

/// The unit of a [`DataType::Time`] or a [`DataType::Datetime`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TimeUnit {
    /// Milliseconds.
    Milliseconds,
    /// Microseconds.
    Microseconds,
    /// Nanoseconds.
    Nanoseconds,
}

impl fmt::Display for TimeUnit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Milliseconds => "ms",
            Self::Microseconds => "us",
            Self::Nanoseconds => "ns",
        })
    }
}

/// The logical type of a column or an expression. The names follow Polars.
///
/// A logical type says what the values mean. Its [`Encoding`](crate::data::Encoding) says how a row
/// stores them.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum DataType {
    /// The type of a null literal. It fits any type.
    Null,
    /// True or false.
    Boolean,
    /// A signed 32-bit integer.
    Int32,
    /// A signed 64-bit integer.
    Int64,
    /// A 32-bit float.
    Float32,
    /// A 64-bit float.
    Float64,
    /// UTF-8 text.
    String,
    /// Text from a fixed list of symbols. The order of the list is the sort order.
    Enum(Vec<String>),
    /// Days since 1970-01-01.
    Date,
    /// The time after midnight.
    Time(TimeUnit),
    /// The time since the Unix epoch.
    Datetime {
        /// The unit.
        unit: TimeUnit,
        /// The time zone, such as `UTC`, or `None` for a local time.
        time_zone: Option<String>,
    },
    /// A list of values of one type.
    List(Box<DataType>),
    /// Text keys, each with a value of one type.
    Map(Box<DataType>),
}

impl DataType {
    /// Returns true for the integer types.
    #[must_use]
    pub fn is_integer(&self) -> bool {
        matches!(self, Self::Int32 | Self::Int64)
    }

    /// Returns true for the float types.
    #[must_use]
    pub fn is_float(&self) -> bool {
        matches!(self, Self::Float32 | Self::Float64)
    }

    /// Returns true for the integer and float types.
    #[must_use]
    pub fn is_numeric(&self) -> bool {
        self.is_integer() || self.is_float()
    }

    /// Returns true for dates, times, and datetimes.
    #[must_use]
    pub fn is_temporal(&self) -> bool {
        matches!(self, Self::Date | Self::Time(_) | Self::Datetime { .. })
    }

    /// Returns true if the values of the type have an order, so that a plan can sort them and
    /// compare them with `<`.
    #[must_use]
    pub fn is_orderable(&self) -> bool {
        self.is_numeric()
            || self.is_temporal()
            || matches!(
                self,
                Self::Null | Self::Boolean | Self::String | Self::Enum(_)
            )
    }
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("null"),
            Self::Boolean => f.write_str("boolean"),
            Self::Int32 => f.write_str("int32"),
            Self::Int64 => f.write_str("int64"),
            Self::Float32 => f.write_str("float32"),
            Self::Float64 => f.write_str("float64"),
            Self::String => f.write_str("string"),
            Self::Enum(symbols) => write!(f, "enum[{}]", symbols.join(", ")),
            Self::Date => f.write_str("date"),
            Self::Time(unit) => write!(f, "time[{unit}]"),
            Self::Datetime {
                unit,
                time_zone: Some(zone),
            } => write!(f, "datetime[{unit}, {zone}]"),
            Self::Datetime {
                unit,
                time_zone: None,
            } => write!(f, "datetime[{unit}]"),
            Self::List(inner) => write!(f, "list[{inner}]"),
            Self::Map(inner) => write!(f, "map[{inner}]"),
        }
    }
}

/// A named column of a table, with its logical type.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Field {
    /// The name of the column.
    pub name: String,
    /// The logical type of the values.
    pub dtype: DataType,
    /// Whether the column can hold nulls.
    pub nullable: bool,
}

impl Field {
    /// Creates a field.
    #[must_use]
    pub fn new(name: impl Into<String>, dtype: DataType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            dtype,
            nullable,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{DataType, TimeUnit};

    #[test]
    fn display_names_follow_polars() {
        let t = DataType::Datetime {
            unit: TimeUnit::Microseconds,
            time_zone: Some("UTC".to_string()),
        };
        assert_eq!(t.to_string(), "datetime[us, UTC]");
        let list = DataType::List(Box::new(DataType::Map(Box::new(DataType::Float64))));
        assert_eq!(list.to_string(), "list[map[float64]]");
        let e = DataType::Enum(vec!["low".to_string(), "high".to_string()]);
        assert_eq!(e.to_string(), "enum[low, high]");
    }

    #[test]
    fn lists_and_maps_have_no_order() {
        assert!(DataType::Enum(Vec::new()).is_orderable());
        assert!(!DataType::List(Box::new(DataType::Int64)).is_orderable());
        assert!(!DataType::Map(Box::new(DataType::Int64)).is_orderable());
    }
}
