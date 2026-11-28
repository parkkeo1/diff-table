//! Generates the messages and the Connect code of the client protocol with the Buf CLI.

use connectrpc_build::CodeGenConfig;

fn main() {
    // Cargo runs this script again when a proto file or the Buf config changes.
    println!("cargo:rerun-if-changed=diff_table");
    println!("cargo:rerun-if-changed=buf.yaml");
    let mut buffa = CodeGenConfig::default();
    // The default of connectrpc. Messages with serde derives compile whether or not another
    // crate turns on the `json` feature of connectrpc.
    buffa.generate_json = true;
    // `bytes` fields are `bytes::Bytes`, so the rows of one change go to many clients with
    // no copy.
    buffa.bytes_fields = vec![(".".into(), buffa_codegen::BytesRepr::Bytes)];
    connectrpc_build::Config::new()
        .files(&["diff_table/v1/plan.proto", "diff_table/v1/view.proto"])
        .use_buf()
        .buffa_config(buffa)
        .include_file("_connectrpc.rs")
        .compile()
        .expect("the protos compile");
}
