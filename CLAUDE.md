# Agent Instructions

diff-table is a Rust library for live, ticking tables: incremental views built on timely and differential dataflow.

Read [`STATUS.md`](STATUS.md) for the open questions, the measured costs, and the next steps. Publish a new version to crates.io only when the user approves it.

Keep STATUS.md at 40 lines or fewer. It holds the open questions, the measured costs, and the next steps. Describe the current state, not past work, and remove a next step once it's done. Put goals, decisions, limits, and the design in the book or the code docs, but keep measurements out of the book.

## Docs

The book in `book/` documents diff-table's features, concepts, and design, and rustdoc is the API reference. Use the book's terms with the meanings they have there. When a design changes, update the book in the same commit.

- Build the book with `mdbook build book`, or read it locally with `mdbook serve book`.
- `cargo test` compiles every Rust sample in the book through the `diff-table-book` crate. Use `mermaid` code blocks for diagrams and `text` code blocks for other text that isn't Rust.
- Keep the book general. Don't name a particular connector, such as Kafka.

## Design Principles

We use Rust for its speed and for the guarantees of ownership and borrowing, so we write code that works with the borrow checker, not around it.

- Give each piece of data one clear owner. Lend it with `&T` and `&mut T`, and return borrows such as `&[u8]` when the caller doesn't need to own the result.
- Let the caller own buffers. A writer keeps one buffer and reuses it, and a reader works on slices without copying.
- Code that runs once for each row must not allocate, clone an `Arc`, take a lock, or make a `dyn` call. Do that work once per batch, or keep the state local to each worker thread.
- Use a smart pointer, a cell, or a lock only when plain ownership can't express the design, and say why in a comment if the reason isn't obvious.
- Measure before you optimize, and record the result in STATUS.md.
- Prefer the simple design. Build what the current requirements need, and keep the parts consistent. Don't add state, options, or guarantees for cases that may never happen. When a design needs extra machinery for one promise, ask whether the promise is worth it.
- Fix the root cause of a problem, whether it's a bug, a limit, or slowness. Find out why it happens first. Don't add a workaround, special case, timer, retry, or tuned constant just to improve one measurement or hide one behavior. If the real fix is out of scope, record the limit in the book's Limits page.
- For public APIs (names, traits, docs, and features), follow the [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/).

## Writing

Write docs, code comments, commit messages, and PR descriptions in plain, natural prose, like the Rust Book and the Rust API Guidelines. Use full sentences that a person would say, and use "we" and "you" where they read well. Don't write clipped fragments, glossary-style definitions, or strings of short claims. Log and error messages are short and lowercase, with no trailing period.

## Checks

Before each commit, run these from the repo root. Each one must pass.

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

CI also builds the crate with each feature on its own, builds the docs with warnings as errors, checks that the generated protocol code is current, and builds on the MSRV.
