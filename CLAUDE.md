# Agent Instructions

diff-table is a library for building, orchestrating, and running live, ticking tables as incremental views, built on timely and differential dataflow in Rust.

Read [`STATUS.md`](STATUS.md) for the goals, the approach, and the order of the work. Do the steps of its plan in order. When you finish a step, check it off, and update the file when a decision changes.

Keep STATUS.md at 40 lines or fewer. It holds where things stand, the open questions, the measured costs, and the next steps. Put goals, decisions, and limits in the book or the code docs, but keep measurements out of the book. Write each entry as one or two sentences. Do not tell the story of a step, and do not record a decision that is clear from the code. When a step is done, check it off, and remove its notes unless a later step needs them. Put the design in the book, not in STATUS.md.

## Docs

The book in `book/` is the documentation of diff-table: its features, concepts, and design. Rustdoc is the API reference. Use the terms of the book with the meanings there. When a design changes, update the book in the same commit.

- Build it with `mdbook build book`, or read it locally with `mdbook serve book`.
- `cargo test` compiles every Rust sample in the book, through the crate `diff-table-book`. Use `mermaid` code blocks for diagrams, and `text` code blocks for other text that is not Rust.
- Keep the book general. Do not name a particular connector, such as Kafka, and do not copy the motivation text of the prototype.

## References

A local copy of the Rust API Guidelines is in `refs/` as a git submodule. Read it before you go to the network. Do not edit it.

Jane Street's [Incremental](https://github.com/janestreet/incremental) library is a reference for ideas, but not a submodule. We do not copy its design or its API.

## Design principles

We use Rust for its speed and for the guarantees of ownership and borrowing. So we write the code to work with the borrow checker, not around it. These principles apply two skills: [`rust-skills`](.claude/skills/rust-skills/SKILL.md) for Rust in general, and [`rust-smart-pointers`](.claude/skills/rust-smart-pointers/SKILL.md) for heap data, shared data, and the cost of each pointer type. Read both before you design a crate, and check the code against both before each commit.

- Give each piece of data one clear owner. Lend it with `&T` and `&mut T`, and return borrows such as `&[u8]` when the caller does not need to own the result. See [`own-borrow-over-clone`](.claude/skills/rust-skills/rules/own-borrow-over-clone.md), [`own-slice-over-vec`](.claude/skills/rust-skills/rules/own-slice-over-vec.md), and [`own-lifetime-elision`](.claude/skills/rust-skills/rules/own-lifetime-elision.md).
- Let the caller own buffers. A writer keeps one buffer and reuses it, and a reader works on slices with no copy. See [`mem-reuse-collections`](.claude/skills/rust-skills/rules/mem-reuse-collections.md), [`mem-with-capacity`](.claude/skills/rust-skills/rules/mem-with-capacity.md), and [`mem-zero-copy`](.claude/skills/rust-skills/rules/mem-zero-copy.md).
- Code that runs once for each row must not allocate, clone an `Arc`, take a lock, or make a `dyn` call. Do that work once for each batch, or keep state local to each worker thread. See "What each type costs" in [`rust-smart-pointers`](.claude/skills/rust-smart-pointers/SKILL.md), and [`trait-dyn-vs-generic`](.claude/skills/rust-skills/rules/trait-dyn-vs-generic.md).
- Use a smart pointer, a cell, or a lock only when plain ownership cannot express the design. Pick the type with the table in [`rust-smart-pointers`](.claude/skills/rust-smart-pointers/SKILL.md), and say why in a comment if the reason is not clear. See also [`own-arc-shared`](.claude/skills/rust-skills/rules/own-arc-shared.md), [`own-rwlock-readers`](.claude/skills/rust-skills/rules/own-rwlock-readers.md), and [`conc-scoped-threads`](.claude/skills/rust-skills/rules/conc-scoped-threads.md).
- Measure before you optimize, and record the result in STATUS.md. See [`perf-profile-first`](.claude/skills/rust-skills/rules/perf-profile-first.md), [`anti-premature-optimize`](.claude/skills/rust-skills/rules/anti-premature-optimize.md), and [`test-criterion-bench`](.claude/skills/rust-skills/rules/test-criterion-bench.md).
- Prefer the simple design. Build what the current requirements need, and keep the behavior of the parts consistent. Do not add state, options, or guarantees for cases that may never happen (YAGNI). When a design needs extra machinery for one promise, ask whether the promise is worth it.
- Fix the root cause of a problem, such as a bug, a limit, or slowness. Find why it happens first. Do not add a workaround, a special case, a timer, a retry, or a tuned constant only to improve one measure or hide one behavior. If the real fix is out of scope, record the limit in STATUS.md.

## Skills

- **Rust:** Follow [`rust-skills`](.claude/skills/rust-skills/SKILL.md) when you write, review, or refactor Rust code. For public APIs (names, traits, docs, crate layout), follow the Rust API Guidelines in `refs/api-guidelines/src` (start at `checklist.md`). To choose between `Box`, `Rc`, `Arc`, cells, locks, and atomics, follow [`rust-smart-pointers`](.claude/skills/rust-smart-pointers/SKILL.md).
- **Writing:** Write plain, natural prose, like the Rust Book and the Rust API Guidelines. Use full sentences that a person would say, and use "we" and "you" where they read well. Do not write clipped fragments, glossary-style definitions, or strings of short claims.
  - For code comments, commit messages, and conversation, use the STE-flavored mode of [`asd-ste100`](.claude/skills/asd-ste100/SKILL.md). Apply its structural rules in full: active voice, simple tenses, no phrasal verbs, no semicolons, sentences of 25 words or fewer, one topic per paragraph, and lists for three or more steps. Treat its word-choice rules as advice only.
  - For log and error messages, use its strict mode.

## Checks

Before each commit, run these from the repo root. Each one must pass.

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
