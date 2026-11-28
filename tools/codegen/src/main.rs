//! Generates the Rust code of the client protocol from its `.proto` files.
//!
//! We commit the generated code in `crates/diff-table/src/protocol/generated`, so a build of
//! diff-table needs no protobuf compiler. After you change a file in
//! `crates/diff-table/proto/diff_table`, run
//! `cargo run -p diff-table-codegen` to write the code again. It needs the Buf CLI on `PATH`.
//! CI runs it too, and fails if the result differs from the committed code.

use std::fs;
use std::path::Path;

use connectrpc_build::CodeGenConfig;

fn main() {
    let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../crates/diff-table");
    // `buf build` reads `buf.yaml` from the current directory.
    std::env::set_current_dir(crate_dir.join("proto"))
        .expect("the proto files are in crates/diff-table/proto");
    // Remove the old files first, so a file that codegen no longer writes doesn't stay behind.
    let out = Path::new("../src/protocol/generated");
    if out.exists() {
        fs::remove_dir_all(out).expect("the old generated code can be removed");
    }

    let mut buffa = CodeGenConfig::default();
    // The default of connectrpc. Messages with serde derives compile whether or not another
    // crate enables the `json` feature of connectrpc.
    buffa.generate_json = true;
    // `bytes` fields are `bytes::Bytes`, so the rows of one change go to many clients with
    // no copy.
    buffa.bytes_fields = vec![(".".into(), buffa_codegen::BytesRepr::Bytes)];
    connectrpc_build::Config::new()
        .files(&["diff_table/v1/plan.proto", "diff_table/v1/view.proto"])
        .use_buf()
        .buffa_config(buffa)
        // One file for each proto package, and `include!` paths relative to the files, not
        // to `OUT_DIR`.
        .file_per_package(true)
        .out_dir(out)
        .emit_rerun_directives(false)
        .include_file("mod.rs")
        .compile()
        .expect("the protos compile");
}
