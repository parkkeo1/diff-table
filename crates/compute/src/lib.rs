//! The worker side of diff-table: sources, the compiler of plans to differential dataflow, and
//! the node host.
//!
//! The crate re-exports [`timely`] and [`differential_dataflow`], so a source kind uses the
//! same versions as the crate.

pub mod compiler;
mod fault;
pub mod source;
pub mod trace;

pub use differential_dataflow;
pub use timely;
