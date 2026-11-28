//! Source nodes: the nodes that get their rows from outside the graph.
//!
//! An [`Upserter`] keeps the rows of one worker's part of a source, by key.

mod upsert;

pub use upsert::Upserter;
