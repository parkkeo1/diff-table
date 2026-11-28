# AGENTS.md

diff-table is a Rust library for live, ticking tables: incremental views built on timely and differential dataflow. The book in `book/` documents the design, rustdoc documents the API, and [STATUS.md](STATUS.md) lists the open questions, measured costs, and next steps.

## Checks

Start with the narrowest test, such as `cargo test -p diff-table <name>`. Before each commit, run these from the repo root. Each one must pass.

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

`cargo test` also runs every Rust sample in the book.

## Rules

- The protocol code in `src/protocol/generated` is generated and committed. Edit the `.proto` files, then run `cargo run -p diff-table-codegen` (it needs the Buf CLI).
- Treat new `pub` items, re-exports, features, and dependencies as API decisions. diff-table is on crates.io, so they're part of its semver promise.
- Extend existing helpers and test harnesses instead of adding parallel ones.
- Code that runs once for each row must not allocate, clone an `Arc`, take a lock, or make a `dyn` call. Do that work once per batch.
- Prefer borrows to clones, and plain ownership to smart pointers. When the reason for a lock or an `Arc` isn't obvious, say why in a comment.
- Prefer the simple design. Fix root causes, not symptoms. If the real fix is out of scope, record the limit in the book's Limits page.
- Measure before you optimize, and record the result in STATUS.md. Keep STATUS.md under 40 lines and about the current state.
- Update the book in the same commit as a design change. Keep it general: no specific connectors and no benchmark results.
- Follow the [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/) for public APIs.
- Write docs, comments, and commit messages in plain, natural prose, like the Rust Book. Describe current behavior, not the history of a change.
- Never publish to crates.io without the maintainer's approval.
