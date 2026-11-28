//! The wide table of the benchmarks, with the mix of columns in the book.
//!
//! The table `wide` starts with `seq`, a float that counts the records. Then comes `category`,
//! a string with 64 distinct values. Of the other columns, half are floats and a fifth are
//! integers. A fifth are strings with few values, a twentieth are strings with many values,
//! and the rest are lists of floats. About 10% of the values of the other columns are null.
//!
//! The rows come from a pool of generated rows. A record copies a row of the pool and writes
//! its `seq` into the copy. `seq` is the first value of each row, and a float has a fixed
//! width, so the copy needs no other change.

use std::sync::Arc;

use diff_table::compute::source::{Feed, FeedSource, Records};
use diff_table::data::{
    Column, DataType, Dictionary, DictionaryId, Field, Layout, RowWriter, Schema, Value,
};

/// The dictionary of the strings with few values.
pub const CATEGORIES: DictionaryId = DictionaryId::new(1);

/// The number of distinct strings with few values.
const DISTINCT: u32 = 64;

/// The kind of a column of the wide table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Float,
    Int,
    Category,
    Text,
    List,
}

/// The columns of a table of `width` columns, after `seq` and `category`.
fn kinds(width: usize) -> Vec<Kind> {
    let rest = width.saturating_sub(2);
    let share = |n: usize, d: usize| (width * n / d).saturating_sub(1);
    let floats = share(1, 2).min(rest);
    let ints = (width / 5).min(rest - floats);
    let categories = share(1, 5).min(rest - floats - ints);
    let texts = (width / 20).min(rest - floats - ints - categories);
    let lists = rest - floats - ints - categories - texts;
    [
        (Kind::Float, floats),
        (Kind::Int, ints),
        (Kind::Category, categories),
        (Kind::Text, texts),
        (Kind::List, lists),
    ]
    .into_iter()
    .flat_map(|(k, n)| std::iter::repeat_n(k, n))
    .collect()
}

/// Returns the schema of a wide table of `width` columns, at least 2.
///
/// # Panics
///
/// Panics if `width` is below 2.
#[must_use]
pub fn schema(width: usize) -> Schema {
    assert!(width >= 2, "the table has seq and category");
    let mut columns = vec![
        Column::new(Field::new("seq", DataType::Float64, false)),
        Column::with_dictionary(Field::new("category", DataType::String, false), CATEGORIES),
    ];
    let mut counts = [0usize; 5];
    for kind in kinds(width) {
        let i = kind as usize;
        let name = format!("{}{}", ["f", "i", "c", "t", "l"][i], counts[i]);
        counts[i] += 1;
        columns.push(match kind {
            Kind::Float => Column::new(Field::new(name, DataType::Float64, true)),
            Kind::Int => Column::new(Field::new(name, DataType::Int64, true)),
            Kind::Category => {
                Column::with_dictionary(Field::new(name, DataType::String, true), CATEGORIES)
            }
            Kind::Text => Column::new(Field::new(name, DataType::String, true)),
            Kind::List => Column::new(Field::new(
                name,
                DataType::List(Box::new(DataType::Float64)),
                true,
            )),
        });
    }
    Schema::new(columns).expect("unique names")
}

/// A small random number generator (SplitMix64).
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    /// A generator with the seed `seed`.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    /// The next number.
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number in `0.0..1.0`.
    pub fn uniform(&mut self) -> f64 {
        #[allow(clippy::cast_precision_loss)] // 53 bits fit in an f64 exactly.
        let x = (self.next_u64() >> 11) as f64;
        x / (1u64 << 53) as f64
    }

    /// A number below `n`.
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
}

/// The rows of the pool, and where `seq` sits in them.
#[derive(Debug)]
pub struct Pool {
    rows: Vec<Vec<u8>>,
    /// The offset of the `seq` value in each row.
    seq: Vec<usize>,
    width: usize,
}

impl Pool {
    /// Generates `size` rows of a table of `width` columns. The strings with few values go
    /// into `categories`.
    ///
    /// # Panics
    ///
    /// Panics if `categories` is full.
    #[must_use]
    pub fn new(width: usize, size: usize, categories: &Dictionary) -> Self {
        let kinds = kinds(width);
        let layout = Layout::new(schema(width).encodings());
        let ids: Vec<u32> = (0..DISTINCT)
            .map(|i| {
                categories
                    .intern(format!("category-{i:02}").as_bytes())
                    .expect("room for the categories")
            })
            .collect();
        let mut rng = Rng::new(7);
        let mut w = RowWriter::new(width);
        let mut rows = Vec::with_capacity(size);
        let mut seq = Vec::with_capacity(size);
        for _ in 0..size {
            w.clear();
            w.float(0.0);
            w.dict(ids[usize::try_from(rng.below(u64::from(DISTINCT))).expect("small")]);
            for (i, kind) in kinds.iter().enumerate() {
                // The first float, `f0`, is never null, so views can filter and sort on it.
                if i > 0 && rng.uniform() < 0.1 {
                    w.null();
                    continue;
                }
                match kind {
                    Kind::Float => w.float(rng.uniform()),
                    Kind::Int => w.int(rng.below(1_000_000).cast_signed()),
                    Kind::Category => {
                        w.dict(
                            ids[usize::try_from(rng.below(u64::from(DISTINCT))).expect("small")],
                        );
                    }
                    Kind::Text => w.bytes(format!("id-{:016x}", rng.next_u64()).as_bytes()),
                    Kind::List => w.value(&Value::List(
                        (0..3).map(|_| Some(Value::Float(rng.uniform()))).collect(),
                    )),
                }
            }
            let row = w.finish().to_vec();
            seq.push(layout.span(&row, 0).expect("seq is not null").0);
            rows.push(row);
        }
        Self { rows, seq, width }
    }

    /// The number of columns.
    #[must_use]
    pub fn width(&self) -> usize {
        self.width
    }

    /// Writes the record of `key` with pool row `pick` and the value `seq` into `out`.
    pub fn record(
        &self,
        key: u64,
        pick: usize,
        seq: u64,
        out: &mut Records,
        scratch: &mut Vec<u8>,
    ) {
        let i = pick % self.rows.len();
        scratch.clear();
        scratch.extend_from_slice(&self.rows[i]);
        let at = self.seq[i];
        #[allow(clippy::cast_precision_loss)] // A count of records fits in 53 bits.
        scratch[at..at + 8].copy_from_slice(&(seq as f64).to_le_bytes());
        out.push(&key.to_be_bytes(), Some(scratch));
    }
}

/// Returns the feed source of a wide table of `width` columns, and its feed.
#[must_use]
pub fn source(width: usize) -> (Arc<FeedSource>, Feed) {
    let source = Arc::new(FeedSource::new("wide", schema(width)));
    let feed = source.feed();
    (source, feed)
}
