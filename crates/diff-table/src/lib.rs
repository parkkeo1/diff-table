//! diff-table: live, ticking tables as incremental views, built on timely and differential
//! dataflow in Rust.
//!
//! This crate is the facade of diff-table. It re-exports the library crates as modules.
//!
//! | Module | Crate | Contents |
//! |---|---|---|
//! | [`data`] | `diff-table-data` | Column types, the row format, and dictionaries |
//! | [`plan`] | `diff-table-plan` | Plans of views: tables, expressions, parameters, and the type checker |

pub use diff_table_data as data;
pub use diff_table_plan as plan;
