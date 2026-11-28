//! The worker side of diff-table: sources, the compiler of plans to differential dataflow, and
//! the node host.
//!
//! The crate re-exports [`timely`] and [`differential_dataflow`], so a source kind uses the
//! same versions as the crate.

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

pub use control::{ControlLink, Numbered};
pub use host::{NodeHost, StopSignal};
pub use sender::{RowSender, RowSenderConfig};

pub use differential_dataflow;
pub use timely;
