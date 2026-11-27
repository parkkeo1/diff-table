---
name: rust-smart-pointers
description: >
  How to choose between Box, Rc, Arc, Cell, RefCell, Mutex, RwLock, atomics, and OnceLock in
  Rust. It also says when you need none of them. Use this skill whenever you write or review
  Rust code that puts data on the heap or shares data between owners or threads. Use it also
  when code changes data through a shared reference. Use it when you see Rc<RefCell<T>>,
  Arc<Mutex<T>>, Box<dyn Trait>, or a recursive type. Use it also for a borrow error that
  tempts you to add a smart pointer.
---

# Smart pointers and interior mutability

Each of these types answers one question. Pick the type by the question that your code must
answer, and combine two types only when the code must answer two questions.

| Question | Single thread | Many threads |
|---|---|---|
| Must this value live on the heap? | `Box<T>` | `Box<T>` |
| Do many owners keep this value alive? | `Rc<T>` | `Arc<T>` |
| Must code change a value that others also see? | `Cell<T>`, `RefCell<T>` | `Mutex<T>`, `RwLock<T>`, atomics |

So `Rc<RefCell<T>>` and `Arc<Mutex<T>>` are not special patterns. They mean "many owners share
this value, and they also change it." The `Rc` or `Arc` gives the sharing, and the `RefCell` or
`Mutex` gives the change.

## First, check if you need a pointer at all

Plain ownership and borrowing cost nothing and tell the reader the most. Before you add a
smart pointer, try these options:

- Pass `&T` or `&mut T`. A borrow error often means that the data should have one clear owner,
  not that it needs a shared owner.
- Use `std::thread::scope` to lend stack data to threads. The threads then need no `Arc`.
- Send messages through a channel in place of a shared `Arc<Mutex<T>>`. One owner then changes
  the state, and the other threads ask it.
- Store the nodes of a graph or tree in a `Vec`, and link them by index. This avoids
  `Rc<RefCell<Node>>` cycles and their leaks.

## Box: put a value on the heap

A value lives on the stack or inline in its parent unless you ask otherwise. Use `Box<T>` when
one of these is true:

- **The type is recursive.** A type that contains itself has no finite size. For example,
  `enum Expr { Lit(i64), Add(Box<Expr>, Box<Expr>) }`.
- **You need to own a trait object.** `Box<dyn Trait>` owns a value whose concrete type is not
  known at compile time. Prefer generics or `impl Trait` when the type is known.
- **You measured that moves of a large value cost too much.** This is an optimization. Do it
  after a profile shows the cost, or to keep one large variant from making a whole enum large.

For data that does not grow after you build it, `Box<[T]>` and `Box<str>` cost one word less
than `Vec<T>` and `String`, and they have no spare capacity.

## Rc and Arc: shared ownership

Use `Rc<T>` or `Arc<T>` when many places must keep the same value alive, and no single place
is the clear owner. A clone of an `Rc` or an `Arc` copies a pointer and changes a count. It
does not copy the value.

- `Rc` is for one thread. The compiler stops you if you send it to another thread.
- `Arc` is for many threads. Its count is atomic, so it costs a little more.
- A shared value is immutable. To change it, add a cell or a lock inside (see the next
  section), or use `Arc::make_mut` to copy it when it is shared.
- Prefer `Arc<str>` and `Arc<[T]>` to `Arc<String>` and `Arc<Vec<T>>`. The first form has one
  allocation and one indirection, and nobody can grow it by accident.
- Two `Rc` values that point at each other never free their memory. Use `Weak` for the
  back-links, or use indices.

If you only share and never change, `Arc<T>` alone is enough. Do not add a `Mutex` "just in
case".

## Cell, RefCell, Mutex, RwLock: change shared data

These types give **interior mutability**: you change the value through a shared `&` reference.
Use them only when the value is shared and must change.

- `Cell<T>`: one thread, and `T` is `Copy` (or you swap whole values with `replace` or
  `take`). It has no runtime checks and never panics.
- `RefCell<T>`: one thread, and you need a reference into `T`. It checks the borrow rules at
  run time, and it panics if a mutable borrow overlaps another borrow.
- `Mutex<T>`: many threads. One thread at a time gets access.
- `RwLock<T>`: many threads, and reads are much more frequent than writes. Many readers or
  one writer get access at a time.
- `AtomicU64`, `AtomicBool`, and the other atomics: many threads, and the state is one number
  or one flag. They need no lock. Use the weakest memory ordering that is correct.
- `OnceLock<T>` and `LazyLock<T>`: the value is set once and then only read. They need no lock
  after the first set.

The cell types are not thread-safe. In code with threads, use a lock or an atomic.

## Sharing without Rc or Arc

A `static` already shares its value with the whole program, so it needs no `Arc`. To change a
static, wrap the value in a `Mutex` or use an atomic, as in `static COUNT: AtomicU64`. Use
`thread_local!` with a `Cell` or a `RefCell` for state that each thread keeps for itself.

## What each type costs

None of these types is free, so use them sparingly. The cost rarely matters at setup or once
for each batch. It matters a lot once for each record, row, or message on a hot path. The
numbers below are rough orders of size on current hardware. Measure before you trust them for
a decision.

| Type | Cost of each use | Hidden costs |
|---|---|---|
| `Box<T>` | One allocation and one free, about 20 to 50 ns each | Each read follows a pointer, which can miss the cache |
| `Box<dyn Trait>` | Same as `Box`, and each call goes through a vtable | The compiler cannot inline the call |
| `Rc<T>` | A clone or a drop changes a plain count, about 1 ns | Two extra words in each allocation, and a pointer to follow |
| `Arc<T>` | A clone or a drop is an atomic add, about 5 ns on one core | When many cores clone the same `Arc`, its count moves between their caches. Each operation can then take 50 to 200 ns |
| `Cell<T>` | About zero | It stops some optimizations of the value |
| `RefCell<T>` | A check and an update of a borrow flag | A panic path in each borrow |
| `Mutex<T>` | One atomic operation to lock and one to unlock, about 20 ns with no contention | With contention, threads wait, and can sleep in the kernel |
| `RwLock<T>` | Like `Mutex`, but a read lock also writes to the lock | Readers on many cores contend on that write. For short reads it is often slower than a `Mutex` |
| Atomics | About 1 to 5 ns with no contention | Two hot atomics on one cache line slow each other (false sharing) |

From this table come four rules for hot paths:

- **Do not allocate for each record.** Reuse buffers, write into a `Vec` that you `clear`, and
  keep data in flat arrays or byte strings, not in a `Box` for each item.
- **Do not clone an `Arc` for each record.** Pass `&T`, or borrow from the `Arc` for the whole
  batch. Clone it once for each thread or task.
- **Do not take a lock for each record.** Take it once for each batch. Better, keep state that
  is local to each thread, with no lock, and merge or publish it now and then.
- **Prefer generics to `dyn` in inner loops.** Keep `dyn` at the edges of the system, where a
  call happens once for each batch or each request.

Code that runs on one thread for its whole life, such as the state of one dataflow operator,
needs no `Arc` and no lock. Use plain `&mut`, or `Rc` and `RefCell` if the state must be
shared within that thread.

## What to look for in a review

- An `Arc<Mutex<T>>` that never leaves one thread. Use `Rc<RefCell<T>>`, or remove the sharing.
- An `Rc<RefCell<T>>` that only silences a borrow error. Look for a design with one owner.
- An `Arc<T>` where every user could borrow `&T` from one owner for the whole time.
- A `Mutex` around data that nobody changes after setup. Use `Arc<T>` or `OnceLock`.
- A `Mutex` around one counter or flag. Use an atomic.
- A lock guard that lives across an `.await`, or across a call that can take another lock.
- `Box<Vec<T>>` or `Box<String>`. The vector already lives on the heap.
- `Arc<String>` or `Arc<Vec<T>>` for data that does not change. Use `Arc<str>` or `Arc<[T]>`.
- `Box<dyn Trait>` where a generic parameter would work and the code needs no mix of types.
- An allocation, an `Arc` clone, a lock, or a `dyn` call inside a loop over records.
- An `RwLock` that many threads read in a hot loop. Give each thread a local cache in front of
  it, or publish a new immutable snapshot (`Arc<T>`) when the data changes.

## Related rules

The [`rust-skills`](../rust-skills/SKILL.md) skill has a rule file for each type here, with
longer examples: `own-arc-shared`, `own-rc-single-thread`, `own-refcell-interior`,
`own-mutex-interior`, `own-rwlock-readers`, `own-move-large`, `mem-box-large-variant`,
`mem-boxed-slice`, `conc-atomic-ordering`, `conc-scoped-threads`, `conc-thread-local`, and
`trait-dyn-vs-generic`. They are in `../rust-skills/rules/`. This skill puts them side by side
and adds their costs.

## Source

This skill builds on a Reddit answer to "When should I use Box, Arc, Rc, Cell, and RefCell?"
in r/rust: <https://www.reddit.com/r/rust/comments/llzewm/when_should_i_use_box_arc_rc_cell_and_refcell_can/>.
The sections on alternatives, atomics, `OnceLock`, slices in `Arc`, and the review list extend
it.
