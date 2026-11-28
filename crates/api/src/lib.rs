//! The client protocol of diff-table: the protobuf messages, the Connect service, and the
//! conversions between the plan IR and its messages.
//!
//! The `.proto` files are in the `diff_table/v1` folder of this crate. The build generates the
//! messages and the Connect code with the Buf CLI, so `buf` must be on `PATH`. Clients in other
//! languages generate their code from the same files.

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
    connectrpc::include_generated!();
}
