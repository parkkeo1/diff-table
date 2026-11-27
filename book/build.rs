//! Makes one module for each chapter of the book. Each module has the chapter as its doc
//! comment, so `cargo test` compiles and runs the Rust code samples of every chapter. Timely
//! and differential dataflow test their books in the same way.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::{env, fs, io};

/// Finds every Markdown file below `dir`, in a stable order.
fn chapters(dir: &Path, out: &mut Vec<PathBuf>) -> io::Result<()> {
    let mut entries = fs::read_dir(dir)?
        .map(|entry| entry.map(|e| e.path()))
        .collect::<io::Result<Vec<_>>>()?;
    entries.sort();
    for path in entries {
        if path.is_dir() {
            chapters(&path, out)?;
        } else if path.extension().is_some_and(|ext| ext == "md") {
            out.push(path);
        }
    }
    Ok(())
}

fn main() -> io::Result<()> {
    let root = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("Cargo sets this"));
    let mut paths = Vec::new();
    chapters(&root.join("src"), &mut paths)?;

    let mut modules = String::new();
    for path in paths {
        let relative = path
            .strip_prefix(&root)
            .expect("each chapter is below the manifest directory");
        let name: String = relative
            .to_string_lossy()
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() {
                    c.to_ascii_lowercase()
                } else {
                    '_'
                }
            })
            .collect();
        println!("cargo::rerun-if-changed={}", path.display());
        writeln!(
            modules,
            "#[doc = include_str!({:?})] mod {name} {{}}",
            path.display().to_string()
        )
        .expect("writing to a String does not fail");
    }
    println!("cargo::rerun-if-changed=src");

    let out = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo sets this"));
    fs::write(out.join("chapters.rs"), modules)
}
