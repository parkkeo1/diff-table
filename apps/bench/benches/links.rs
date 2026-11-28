//! The links suite: how fast a worker builds flat batches, how fast a view server reads them,
//! and how fast the TCP transport moves them over loopback.
//!
//! ```text
//! cargo bench -p diff-table-bench --bench links -- --columns 500
//! ```

use std::hint::black_box;
use std::net::TcpListener;
use std::time::Instant;

use clap::Parser;
use diff_table::compute::source::Records;
use diff_table::data::Dictionary;
use diff_table::link::frame::LinkKind;
use diff_table::link::{BatchBuilder, ExportId, FlatBatch, RowHello, RowMessage, tcp};
use diff_table_bench::human;
use diff_table_bench::workload::{CATEGORIES, Pool};

/// The bytes of one batch, as a row sender cuts them.
const BATCH_BYTES: usize = 1 << 20;

/// Measures the link formats.
#[derive(Debug, Parser)]
struct Args {
    /// The number of columns.
    #[arg(long, default_value_t = 500)]
    columns: usize,
    /// The number of rows that each measure moves.
    #[arg(long, default_value_t = 200_000)]
    rows: usize,
    /// `cargo bench` passes this flag.
    #[arg(long, hide = true)]
    bench: bool,
}

#[allow(clippy::cast_precision_loss)] // Counts fit.
fn report(name: &str, rows: usize, bytes: usize, seconds: f64) {
    println!(
        "| {name} | {}/s | {}B/s |",
        human(rows as f64 / seconds),
        human(bytes as f64 / seconds)
    );
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let categories = Dictionary::new(CATEGORIES);
    let pool = Pool::new(args.columns, 4096, &categories);
    let mut records = Records::new();
    let mut scratch = Vec::new();
    for i in 0..args.rows {
        pool.record(i as u64, i, i as u64, &mut records, &mut scratch);
    }
    println!("{} columns, {} rows\n", pool.width(), args.rows);
    println!("| Measure | Rows | Bytes |");
    println!("|---|---|---|");

    // Build: each row goes into a batch, and a full batch is cut.
    let start = Instant::now();
    let mut builder = BatchBuilder::new();
    let mut batches: Vec<FlatBatch> = Vec::new();
    for i in 0..records.len() {
        let row = records.row(i).expect("an upsert");
        builder.push(records.key(i), row, 1, 1);
        if builder.byte_len() >= BATCH_BYTES {
            batches.push(builder.finish());
        }
    }
    if !builder.is_empty() {
        batches.push(builder.finish());
    }
    let bytes: usize = batches.iter().map(|b| b.as_bytes().len()).sum();
    report(
        "build flat batches",
        args.rows,
        bytes,
        start.elapsed().as_secs_f64(),
    );

    // Read: decode each batch from its bytes, and touch every key and row. A reader takes
    // slices of the frame, so this measures the walk over the batch, not a copy.
    let start = Instant::now();
    let mut touched = 0usize;
    for batch in &batches {
        let batch = FlatBatch::from_bytes(batch.as_bytes().clone())?;
        for (key, row, time, diff) in batch.iter() {
            touched += key.len() + row.len() + usize::from(time > 0) + usize::from(diff > 0);
        }
    }
    black_box(touched);
    report(
        "read flat batches",
        args.rows,
        bytes,
        start.elapsed().as_secs_f64(),
    );

    // TCP: a worker sends the batches on a row link, and a view server reads them.
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?.to_string();
    let reader = std::thread::spawn(move || -> Result<usize, tcp::TcpError> {
        let (stream, _) = listener.accept()?;
        let link = tcp::accept(stream, "bench")?.into_link::<RowHello, RowMessage>(Some(64))?;
        let mut rows = 0;
        while let Ok(message) = link.recv() {
            if let RowMessage::Rows { batch, .. } = message {
                rows += batch.len();
            }
        }
        Ok(rows)
    });
    let link = tcp::connect::<RowMessage, RowHello>(&address, LinkKind::Rows, "bench", Some(64))?;
    let start = Instant::now();
    for batch in &batches {
        let message = RowMessage::Rows {
            export: ExportId::new(1),
            batch: batch.clone(),
        };
        link.send(message).map_err(|_| "the link closed")?;
    }
    drop(link);
    let received = reader.join().map_err(|_| "the reader panicked")??;
    assert_eq!(received, args.rows, "every row arrives");
    report(
        "TCP row link",
        args.rows,
        bytes,
        start.elapsed().as_secs_f64(),
    );
    Ok(())
}
