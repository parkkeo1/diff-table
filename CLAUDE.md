# Agent Instructions

diff-table is a library for building, orchestrating, and running live, ticking tables as incremental views, built on timely and differential dataflow in Rust.

Read [`STATUS.md`](STATUS.md) for the goals, the approach, and the order of the work. Do the steps of its plan in order. When you finish a step, check it off, and update the file when a decision changes.

## Docs

The book in `book/` is the documentation of diff-table: its features, concepts, and design. Rustdoc is the API reference. Use the terms of the book with the meanings there, and define each new term in bold where it first appears. When a design changes, update the book in the same commit.

- Build it with `mdbook build book`, or read it locally with `mdbook serve book`.
- `cargo test` compiles every Rust sample in the book, through the crate `diff-table-book`. Use `text` code blocks for diagrams and other text that is not Rust.
- Keep the book general. Do not name a particular connector, such as Kafka, and do not copy the motivation text of the prototype.

## References

A local copy of the Rust API Guidelines is in `refs/` as a git submodule. Read it before you go to the network. Do not edit it.

Jane Street's [Incremental](https://github.com/janestreet/incremental) library is a reference for ideas, but not a submodule. We do not copy its design or its API.

## Design principles

We use Rust for its speed and for the guarantees of ownership and borrowing. So we write the code to work with the borrow checker, not around it.

- Give each piece of data one clear owner. Lend it with `&T` and `&mut T`, and return borrows such as `&[u8]` when the caller does not need to own the result.
- Let the caller own buffers. A writer keeps one buffer and reuses it, and a reader works on slices with no copy.
- Code that runs once for each row must not allocate, clone an `Arc`, take a lock, or make a `dyn` call. Do that work once for each batch, or keep state local to each worker thread.
- Use a smart pointer, a cell, or a lock only when plain ownership cannot express the design. Say why in a comment if the reason is not clear.
- Measure before you optimize, and record the result in STATUS.md.

## Skills

- **Rust:** Follow [`rust-skills`](.claude/skills/rust-skills/SKILL.md) when you write, review, or refactor Rust code. For public APIs (names, traits, docs, crate layout), follow the Rust API Guidelines in `refs/api-guidelines/src` (start at `checklist.md`). To choose between `Box`, `Rc`, `Arc`, cells, locks, and atomics, follow [`rust-smart-pointers`](.claude/skills/rust-smart-pointers/SKILL.md).
- **Writing:** Write plain, natural prose, like the Rust Book and the Rust API Guidelines. Use full sentences that a person would say, and use "we" and "you" where they read well. Do not write clipped fragments, glossary-style definitions, or strings of short claims.
  - For docs, code comments, commit messages, and conversation, use the STE-flavored mode of [`asd-ste100`](.claude/skills/asd-ste100/SKILL.md). Apply its structural rules in full: active voice, simple tenses, no phrasal verbs, no semicolons, sentences of 25 words or fewer, one topic per paragraph, and lists for three or more steps. Treat its word-choice rules as advice only.
  - For log and error messages, use its strict mode.

## Checks

Before each commit, run these from the repo root. Each one must pass.

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
