//! The client protocol of diff-table: the protobuf messages, the Connect service, and the
//! conversions between the plan IR and its messages.
//!
//! The `.proto` files are in the `proto/diff_table/v1` folder of the crate. The Rust code
//! generated from them is committed in `src/protocol/generated`, so a build needs no protobuf
//! compiler. Clients in other languages generate their code from the same files.

pub mod convert;

pub use convert::ConvertError;

/// The generated messages and Connect code.
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::all,
    clippy::pedantic,
    reason = "generated code"
)]
pub mod proto {
    include!("generated/mod.rs");
}
