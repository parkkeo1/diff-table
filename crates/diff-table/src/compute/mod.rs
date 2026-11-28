//! The worker side of diff-table: sources, the compiler of plans to differential dataflow, and
//! the node host.
//!
//! A source kind or a built-in dataflow uses timely and differential dataflow through
//! [`crate::timely`] and [`crate::differential_dataflow`], so it builds with the same versions
//! as diff-table.

pub mod base;
mod compiler;
mod control;
mod export;
mod fault;
mod host;
mod measure;
mod sender;
pub mod source;
pub mod trace;

pub use control::{CommandLink, Numbered};
pub use host::{NodeHost, StopSignal};
pub use sender::{RowSender, RowSenderConfig};
