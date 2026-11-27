//! diff-table: live, ticking tables as incremental views, built on timely and differential
//! dataflow in Rust.
//!
//! This crate is the facade of diff-table. It re-exports the library crates as modules.
//!
//! | Module | Crate | Contents |
//! |---|---|---|
//! | [`data`] | `diff-table-data` | Column types, the row format, and dictionaries |

pub use diff_table_data as data;
