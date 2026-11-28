//! Compares two layouts of the source arrangement on one upsert workload.
//!
//! - `ours`: the layout of this crate. Each batch keeps its keys in one buffer, and each row is
//!   an `Arc<[u8]>` that the batches share. The upserter keeps the keys of a tick in one
//!   buffer too.
//! - `arc`: a simple layout to compare with. Each key is a `Vec<u8>`, each row is an `Arc<[u8]>`,
//!   and the upserter makes a `Vec` for each key and row of a tick.
//!
//! The run loads `ROWS` rows, then replaces random rows `UPDATES` times, in ticks of `TICK`
//! records. It reports the records per second and the peak heap of each phase.
//!
//! Run it with `cargo bench -p diff-table --bench upsert`. Set `ROWS`, `UPDATES`,
//! `TICK`, and `ROW_BYTES` in the environment to change the workload.
#![allow(missing_docs)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use diff_table::compute::source::Upserter;
use diff_table::differential_dataflow::input::{Input, InputSession};
use diff_table::differential_dataflow::operators::arrange::TraceAgent;
use diff_table::differential_dataflow::operators::arrange::arrangement::arrange_core;
use diff_table::differential_dataflow::trace::TraceReader;
use diff_table::differential_dataflow::trace::cursor::{Cursor, cursor_list};
use diff_table::differential_dataflow::trace::implementations::{ValBatcher, ValSpine};
use diff_table::timely::dataflow::ProbeHandle;
use diff_table::timely::dataflow::channels::pact::Pipeline;
use diff_table::timely::dataflow::operators::Probe;
use diff_table::timely::progress::frontier::AntichainRef;

/// Counts the live bytes of the heap and their peak.
struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every method forwards to `System` with the same arguments, and only adds counts.
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller keeps the contract of `GlobalAlloc::alloc`.
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller keeps the contract of `GlobalAlloc::dealloc`.
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

fn env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// One worker's upsert input, in either layout.
trait Up {
    fn push(&mut self, key: &[u8], row: &[u8]);
    fn commit(&mut self);
    fn time(&self) -> u64;
    fn compact(&mut self, time: u64);
}

impl Up for Upserter {
    fn push(&mut self, key: &[u8], row: &[u8]) {
        Upserter::push(self, key, Some(row));
    }
    fn commit(&mut self) {
        Upserter::commit(self);
    }
    fn time(&self) -> u64 {
        Upserter::time(self)
    }
    fn compact(&mut self, time: u64) {
        Upserter::compact(self, time);
    }
}

type ArcSpine = ValSpine<Vec<u8>, Arc<[u8]>, u64, i64>;
type ArcBatcher = ValBatcher<Vec<u8>, Arc<[u8]>, u64, i64>;
type ArcInput = InputSession<u64, (Vec<u8>, Arc<[u8]>), i64>;

/// A simple upserter to compare with: a `Vec` for each record, and `Arc` rows.
struct ArcUpserter {
    input: ArcInput,
    trace: TraceAgent<ArcSpine>,
    batch: Vec<(Vec<u8>, Vec<u8>)>,
}

impl Up for ArcUpserter {
    fn push(&mut self, key: &[u8], row: &[u8]) {
        self.batch.push((key.to_vec(), row.to_vec()));
    }

    fn commit(&mut self) {
        let time = *self.input.time();
        self.batch.sort_by(|a, b| a.0.cmp(&b.0));
        let mut latest: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(self.batch.len());
        for (key, row) in self.batch.drain(..) {
            match latest.last_mut() {
                Some(last) if last.0 == key => last.1 = row,
                _ => latest.push((key, row)),
            }
        }
        let batches = self
            .trace
            .batches_through(AntichainRef::new(&[time]))
            .expect("complete");
        let (mut cursor, storage) = cursor_list(batches);
        for (key, row) in latest {
            cursor.seek_key(&storage, &key);
            if cursor.get_key(&storage) == Some(&key) {
                while let Some(old) = cursor.get_val(&storage) {
                    let mut count = 0;
                    cursor.map_times(&storage, |_, d| count += *d);
                    if count != 0 {
                        self.input.update((key.clone(), old.clone()), -count);
                    }
                    cursor.step_val(&storage);
                }
            }
            self.input.update((key, Arc::from(row)), 1);
        }
        self.input.advance_to(time + 1);
        self.input.flush();
    }

    fn time(&self) -> u64 {
        *self.input.time()
    }

    fn compact(&mut self, time: u64) {
        self.trace
            .set_logical_compaction(AntichainRef::new(&[time]));
        self.trace
            .set_physical_compaction(AntichainRef::new(&[time]));
    }
}

/// Fills `row` with bytes that depend on `seed`.
fn fill(row: &mut [u8], seed: u64) {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    for chunk in row.chunks_mut(8) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        chunk.copy_from_slice(&x.to_le_bytes()[..chunk.len()]);
    }
}

struct Phase {
    rate: f64,
    peak: usize,
}

fn run(layout: &str) -> (Phase, Phase, usize) {
    let rows = env("ROWS", 500_000);
    let updates = env("UPDATES", 1_000_000);
    let tick = env("TICK", 100_000);
    let row_bytes = env("ROW_BYTES", 800);
    let layout = layout.to_string();
    timely::execute_directly(move |worker| {
        let probe = ProbeHandle::new();
        let mut up: Box<dyn Up> = worker.dataflow::<u64, _, _>(|scope| {
            if layout == "ours" {
                let (up, arranged) = Upserter::build(scope, "ours");
                arranged.stream.probe_with(&probe);
                Box::new(up) as Box<dyn Up>
            } else {
                let (input, changes) = scope.new_collection::<(Vec<u8>, Arc<[u8]>), i64>();
                let arranged = arrange_core::<_, _, ArcBatcher, ArcSpine>(
                    changes.inner,
                    Pipeline,
                    "arc",
                    ArcBatcher::new,
                );
                arranged.stream.probe_with(&probe);
                Box::new(ArcUpserter {
                    input,
                    trace: arranged.trace.clone(),
                    batch: Vec::new(),
                })
            }
        });
        let mut row = vec![0u8; row_bytes];
        let mut phase = |up: &mut Box<dyn Up>, n: usize, key_of: &dyn Fn(usize) -> u64| {
            PEAK.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
            let start = Instant::now();
            let mut done = 0;
            while done < n {
                let end = (done + tick).min(n);
                for i in done..end {
                    let k = key_of(i);
                    fill(&mut row, (k << 20) ^ i as u64);
                    up.push(&k.to_be_bytes(), &row);
                }
                let t = up.time();
                up.commit();
                worker.step_while(|| probe.less_than(&(t + 1)));
                up.compact(t);
                done = end;
            }
            Phase {
                rate: n as f64 / start.elapsed().as_secs_f64(),
                peak: PEAK.load(Ordering::Relaxed),
            }
        };
        let load = phase(&mut up, rows, &|i| i as u64);
        let r = rows as u64;
        let update = phase(&mut up, updates, &|i| {
            (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) % r
        });
        drop(up);
        (load, update, LIVE.load(Ordering::Relaxed))
    })
}

fn main() {
    let mib = |b: usize| b as f64 / (1 << 20) as f64;
    println!(
        "rows={} updates={} tick={} row_bytes={}",
        env("ROWS", 500_000),
        env("UPDATES", 1_000_000),
        env("TICK", 100_000),
        env("ROW_BYTES", 800)
    );
    println!("| Layout | Load rec/s | Load peak MiB | Update rec/s | Update peak MiB |");
    println!("|---|---:|---:|---:|---:|");
    for layout in ["ours", "arc", "ours", "arc"] {
        let (load, update, _) = run(layout);
        println!(
            "| {layout} | {:.0} | {:.0} | {:.0} | {:.0} |",
            load.rate,
            mib(load.peak),
            update.rate,
            mib(update.peak)
        );
    }
}
