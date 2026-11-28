//! The data model of diff-table: column types, the row format, and dictionaries.
//!
//! - [`DataType`] is the logical type of a column, with names that follow Polars. A [`Field`]
//!   is a named column of a logical type.
//! - [`Encoding`] says how a row stores the values of a column. A [`Column`] is a field and its
//!   encoding, and a [`Schema`] is the columns of a row.
//! - [`RowWriter`] writes a row, and [`Layout`] reads its columns. A row is one compact byte
//!   string, for wide rows with mixed types. Lists and maps can nest.
//! - A [`Dictionary`] holds the strings of columns with few distinct values, so a row stores a
//!   4-byte ID in place of the text. Every process of a cluster gives the same ID to the same
//!   string, through a [`DictionaryAuthority`].
//!
//! This module does not depend on timely or differential dataflow, so every role can use it,
//! and so can a client.
//!
//! # Example
//!
//! ```
//! use diff_table::data::{Column, DataType, DictionaryId, Field, Layout, RowWriter, Schema};
//!
//! let schema = Schema::new(vec![
//!     Column::new(Field::new("price", DataType::Float64, true)),
//!     Column::with_dictionary(
//!         Field::new("region", DataType::String, true),
//!         DictionaryId::new(0),
//!     ),
//! ])?;
//!
//! let mut w = RowWriter::new(schema.len());
//! w.float(101.25);
//! w.dict(3);
//! let row = w.finish();
//!
//! let layout = Layout::new(schema.encodings());
//! assert_eq!(layout.float(row, 0), Some(101.25));
//! assert_eq!(layout.dict(row, 1), Some(3));
//! # Ok::<(), diff_table::data::SchemaError>(())
//! ```

mod dict;
mod dtype;
mod row;
mod schema;

pub use dict::{Dictionaries, Dictionary, DictionaryAuthority, DictionaryError, DictionaryId};
pub use dtype::{DataType, Field, TimeUnit};
pub use row::{
    BLOCK, Layout, RowWriter, Value, bitmap_len, read_bytes, read_dict, read_float, read_int,
    read_list, read_map, values_start,
};
pub use schema::{Column, Encoding, Schema, SchemaError};

// C-SEND-SYNC: all the workers of a process share these types.
const _: () = {
    const fn send_sync<T: Send + Sync>() {}
    send_sync::<Dictionary>();
    send_sync::<Dictionaries>();
    send_sync::<Schema>();
    send_sync::<Layout>();
    send_sync::<DictionaryError>();
};
