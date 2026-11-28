//! diff-table: live, ticking tables as incremental views, built on timely and differential
//! dataflow in Rust.
//!
//! This crate is the facade of diff-table. It re-exports the library crates as modules.
//!
//! | Module | Crate | Contents |
//! |---|---|---|
//! | [`compute`] | `diff-table-compute` | The worker side: sources, upsert, the compiler, and the node host |
//! | [`coordinator`] | `diff-table-coordinator` | The coordinator: the catalog, plan reuse, sessions, generations, and dictionaries |
//! | [`data`] | `diff-table-data` | Column types, the row format, and dictionaries |
//! | [`link`] | `diff-table-link` | Links between the roles: messages, flat batches, frames, and the outbox |
//! | [`plan`] | `diff-table-plan` | Plans of views: tables, expressions, parameters, and the type checker |
//! | [`view`] | `diff-table-view` | The view server: client sessions, viewports, bindings, and stores |

pub use diff_table_compute as compute;
pub use diff_table_coordinator as coordinator;
pub use diff_table_data as data;
pub use diff_table_link as link;
pub use diff_table_plan as plan;
pub use diff_table_view as view;
