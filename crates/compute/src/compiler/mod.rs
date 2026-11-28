//! Compiles checked plans to differential dataflow.

// The compiler is ported in parts. The parts that later steps use are not read yet.
#![allow(dead_code)]

mod agg;
mod compile;
mod cross;
mod dicts;
mod eval;
mod join;
mod page;
#[cfg(test)]
mod tests;

pub use compile::CompileError;
#[allow(unused_imports)]
pub(crate) use compile::{Compiled, InputNode, Output, compile};
pub use cross::Bindings;
