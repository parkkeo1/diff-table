//! Compiles the code samples of the diff-table book. The build script makes one module for each
//! chapter, with the chapter as the module's doc comment, so `cargo test` checks every sample.
//! The crate has no API.

include!(concat!(env!("OUT_DIR"), "/chapters.rs"));
