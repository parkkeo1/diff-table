//! Compiles checked plans to differential dataflow.

mod agg;
mod compile;
mod cross;
mod dicts;
mod eval;
mod join;
mod page;
#[cfg(test)]
mod tests;

pub(crate) use compile::{CompileError, InputNode, Output, compile};
