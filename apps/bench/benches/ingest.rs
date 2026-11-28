//! The ingest suite: a feed of the wide table, on a local cluster or on worker groups over
//! loopback TCP.
//!
//! A run has up to three phases:
//!
//! 1. The load writes each of `--rows` keys once.
//! 2. The updates write `--updates` records to random keys.
//! 3. With `--rate`, the steady phase writes that many records each second for `--seconds`,
//!    and measures the time from each push to the client.
//!
//! A phase ends when the client sees a marker record. The suite pushes the marker after the
//! workers have read every record of the phase, and ticks finish in order. So when the client
//! sees the marker, every record of the phase has passed the source, the dataflows, the view
//! server, and the client. The marker adds at most one tick to the time of a phase. The client also holds a viewport on
//! the view of `--view`, so its cost counts too.
//!
//! ```text
//! cargo bench -p diff-table-bench --bench ingest -- --columns 500 --rows 1000000
//! cargo bench -p diff-table-bench --bench ingest -- --groups 2 --view group --rate 20000
//! ```

use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};
use diff_table::compute::source::Records;
use diff_table::plan::{Plan, col, len, lit, source};
use diff_table_bench::cluster::{Client, Cluster};
use diff_table_bench::workload::{self, Pool, Rng};
use diff_table_bench::{human, peak_rss};

/// The target of the book: cell writes each second for a table of 500 columns.
const TARGET_CELLS: f64 = 25e6;

/// The records of one push.
const CHUNK: usize = 8192;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum View {
    /// No view but the one that follows `seq`.
    None,
    /// A filter that keeps about half the rows.
    Filter,
    /// A group by category with three aggregations.
    Group,
    /// The top 100 rows by a float.
    Top,
}

impl View {
    fn plan(self) -> Option<Plan> {
        let wide = source("wide");
        Some(match self {
            Self::None => return None,
            Self::Filter => Plan::new("filter", wide.filter(col("f0").gt(lit(0.5)))),
            Self::Group => Plan::new(
                "group",
                wide.group_by([col("category")]).agg([
                    len().alias("n"),
                    col("f0").sum().alias("total"),
                    col("i0").max().alias("largest"),
                ]),
            ),
            Self::Top => Plan::new(
                "top",
                wide.sort([col("f0"), col("seq")], &[true, false])
                    .head(lit(100)),
            ),
        })
    }
}

/// Measures how fast diff-table takes in a wide table.
#[derive(Debug, Parser)]
struct Args {
    /// The number of columns.
    #[arg(long, default_value_t = 500)]
    columns: usize,
    /// The number of keys that the load writes.
    #[arg(long, default_value_t = 200_000)]
    rows: u64,
    /// The number of records after the load.
    #[arg(long, default_value_t = 200_000)]
    updates: u64,
    /// The number of worker groups. With more than one, the roles talk over loopback TCP.
    #[arg(long, default_value_t = 1)]
    groups: usize,
    /// The number of timely workers in each worker group.
    #[arg(long, default_value_t = 4)]
    workers: usize,
    /// The time between two ticks, in milliseconds.
    #[arg(long, default_value_t = 100)]
    tick_ms: u64,
    /// The view that the client watches as well.
    #[arg(long, value_enum, default_value = "none")]
    view: View,
    /// Records each second in the steady phase. Without it, the run has no steady phase.
    #[arg(long)]
    rate: Option<u64>,
    /// The length of the steady phase.
    #[arg(long, default_value_t = 10)]
    seconds: u64,
    /// The number of distinct generated rows.
    #[arg(long, default_value_t = 4096)]
    pool: usize,
    /// `cargo bench` passes this flag.
    #[arg(long, hide = true)]
    bench: bool,
}

/// Pushes the records `seqs`, each to the key that `key` picks.
fn push(
    feed: &diff_table::compute::source::Feed,
    pool: &Pool,
    seqs: std::ops::Range<u64>,
    mut key: impl FnMut(u64) -> u64,
) {
    let mut records = Records::new();
    let mut scratch = Vec::new();
    for seq in seqs {
        let k = key(seq);
        pool.record(
            k,
            usize::try_from(seq).unwrap_or(0),
            seq,
            &mut records,
            &mut scratch,
        );
        if records.len() == CHUNK {
            feed.append(&mut records);
        }
    }
    feed.append(&mut records);
}

/// Waits until the workers have read every record, then pushes a marker record with `seq` to
/// `key`, and waits until the client sees it.
fn finish(
    feed: &diff_table::compute::source::Feed,
    pool: &Pool,
    client: &mut Client,
    seq: u64,
    key: u64,
) {
    while feed.pending() > 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
    push(feed, pool, seq..seq + 1, |_| key);
    #[allow(clippy::cast_precision_loss)] // A count of records fits in 53 bits.
    client.wait(seq as f64);
}

fn report(phase: &str, records: u64, columns: usize, elapsed: Duration) {
    #[allow(clippy::cast_precision_loss)] // Counts of records fit.
    let rate = records as f64 / elapsed.as_secs_f64();
    #[allow(clippy::cast_precision_loss)]
    let cells = rate * columns as f64;
    #[allow(clippy::cast_precision_loss)]
    let rss = peak_rss() as f64;
    println!(
        "| {phase} | {} | {:.2} s | {}/s | {}/s | {}B |",
        human(records as f64),
        elapsed.as_secs_f64(),
        human(rate),
        human(cells),
        human(rss),
    );
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let (source, feed) = workload::source(args.columns);
    let cluster = Cluster::start(
        &source,
        args.groups,
        args.workers,
        Duration::from_millis(args.tick_ms),
    )?;
    let pool = Pool::new(args.columns, args.pool, &cluster.categories());
    let mut client = cluster.connect();
    client.follow_seq();
    if let Some(plan) = args.view.plan() {
        client.open(1, plan);
    }
    println!(
        "{} columns, {} group(s) of {} workers, a tick of {} ms, view {:?}",
        pool.width(),
        args.groups,
        args.workers,
        args.tick_ms,
        args.view
    );
    println!("\n| Phase | Records | Time | Records | Cells | Peak RSS |");
    println!("|---|---|---|---|---|---|");

    let start = Instant::now();
    push(&feed, &pool, 0..args.rows, |seq| seq);
    finish(&feed, &pool, &mut client, args.rows, 0);
    let load = start.elapsed();
    report("load", args.rows, pool.width(), load);

    let mut rng = Rng::new(11);
    // The load used `seq` up to `rows`, with the marker.
    let first = args.rows + 1;
    let end = first + args.updates;
    let start = Instant::now();
    push(&feed, &pool, first..end, |_| rng.below(args.rows));
    finish(&feed, &pool, &mut client, end, 0);
    let updates = start.elapsed();
    report("update", args.updates, pool.width(), updates);

    if let Some(rate) = args.rate {
        steady(&feed, &pool, &mut client, &mut rng, end + 1, rate, &args);
    }

    #[allow(clippy::cast_precision_loss)]
    let cells = args.updates as f64 * pool.width() as f64 / updates.as_secs_f64();
    if args.columns == 500 {
        let verdict = if cells >= TARGET_CELLS {
            "meets"
        } else {
            "misses"
        };
        println!(
            "\nThe update phase {verdict} the target of {}/s cell writes.",
            human(TARGET_CELLS)
        );
    }
    drop(client);
    cluster.stop()
}

/// Writes `rate` records each second for `args.seconds`, in a batch every 10 ms, and prints
/// the time from each batch to the client.
fn steady(
    feed: &diff_table::compute::source::Feed,
    pool: &Pool,
    client: &mut Client,
    rng: &mut Rng,
    first: u64,
    rate: u64,
    args: &Args,
) {
    const BATCH: Duration = Duration::from_millis(10);
    let per_batch = (rate / 100).max(1);
    let batches = args.seconds * 100;
    // The last `seq` of each batch and its push time, in order.
    let mut sent: std::collections::VecDeque<(u64, Instant)> = std::collections::VecDeque::new();
    let mut latencies = Vec::with_capacity(usize::try_from(batches).unwrap_or(0));
    let mut next = Instant::now();
    let mut seq = first;
    let rows = args.rows;
    for _ in 0..batches {
        push(feed, pool, seq..seq + per_batch, |_| rng.below(rows));
        seq += per_batch;
        sent.push_back((seq - 1, Instant::now()));
        next += BATCH;
        while Instant::now() < next {
            acknowledge(client, &mut sent, &mut latencies);
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    #[allow(clippy::cast_precision_loss)]
    client.wait((seq - 1) as f64);
    acknowledge(client, &mut sent, &mut latencies);
    latencies.sort_unstable();
    if latencies.is_empty() {
        println!("\nSteady phase: the client saw no batch, so it has no latencies.");
        return;
    }
    let at = |q: f64| {
        #[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
        #[allow(clippy::cast_sign_loss)]
        let i = ((latencies.len() - 1) as f64 * q) as usize;
        latencies[i].as_secs_f64() * 1e3
    };
    println!(
        "\nSteady phase: {rate} records/s for {} s. Push to client: p50 {:.0} ms, p99 {:.0} ms, max {:.0} ms.",
        args.seconds,
        at(0.5),
        at(0.99),
        at(1.0)
    );
}

/// Records the latency of each batch whose last `seq` the client has seen.
fn acknowledge(
    client: &mut Client,
    sent: &mut std::collections::VecDeque<(u64, Instant)>,
    latencies: &mut Vec<Duration>,
) {
    let Some(seen) = client.poll() else { return };
    #[allow(clippy::cast_precision_loss)]
    while let Some(&(last, at)) = sent.front()
        && last as f64 <= seen
    {
        latencies.push(at.elapsed());
        sent.pop_front();
    }
}
