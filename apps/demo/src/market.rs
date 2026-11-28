//! A simulated market of US equity options, as two source kinds: `orders` and `greeks`.
//!
//! The data is synthetic, but it looks like a real options market. New orders arrive at a
//! steady rate, on the contracts of ten well-known underlyings. Each order goes from `open` to
//! `partial` and `filled`, or to `cancelled`. An order goes away two minutes after its last
//! change. At start, each worker makes three minutes of history, so the table is full soon.
//!
//! The `greeks` table has one row for each contract of a fixed grid: the underlying price, the
//! quote, and the greeks, by Black-Scholes. The market prices the grid again each second.
//!
//! Each worker makes its own part of both tables, with no messages between workers:
//!
//! - The `orders` part of a worker makes its share of the new orders. The key of each order
//!   names the worker, so each key belongs to one worker, as the source contract asks.
//! - The `greeks` part of a worker prices the contracts whose name hashes to that worker.
//! - The price of each underlying is a function of the time. So every worker, in every
//!   process, uses the same prices.
//!
//! Because the market makes its rows from the clock, a new generation makes them again. It
//! does not need to replay anything.

mod model;
mod orders;

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use diff_table::compute::base::{BaseNodes, BuildContext};
use diff_table::compute::source::{
    Built, Records, Source, SourceError, SourceFactory, SourceStats, Upserter,
};
use diff_table::compute::timely::dataflow::Scope;
use diff_table::compute::trace::Time;
use diff_table::data::{
    Column, DataType, Dictionaries, DictionaryId, Field, RowWriter, Schema, TimeUnit,
};

use model::{Contract, Spot, UNDERLYINGS, expiries, round_to, stable_hash, strikes};
use orders::{Book, EXCHANGES, Ids, STATUSES, USERS, user};

/// The dictionary of the `username` column.
pub const USERNAMES: DictionaryId = DictionaryId::new(1);
/// The dictionary of the `symbol` column.
pub const SYMBOLS: DictionaryId = DictionaryId::new(2);
/// The dictionary of the `exchange` column.
pub const EXCHANGE_NAMES: DictionaryId = DictionaryId::new(3);

/// The number of columns of `orders`.
const ORDER_COLUMNS: usize = 16;

/// The number of columns of `greeks`.
const GREEK_COLUMNS: usize = 10;

/// The most market time that one poll makes while the warm-up runs, so that a poll stays
/// short.
const MAX_STEP: i64 = 1_000_000;

/// The settings of the market.
#[derive(Debug, Clone, Copy)]
pub struct MarketConfig {
    /// New orders each second, in the whole cluster.
    pub rate: f64,
    /// The history that each worker makes at start.
    pub warmup: Duration,
    /// How long an order stays after its last change.
    pub retention: Duration,
    /// The time between two prices of the grid.
    pub quote_every: Duration,
}

impl Default for MarketConfig {
    /// 2,000 orders each second, three minutes of history, two minutes of retention, and new
    /// prices each second.
    fn default() -> Self {
        Self {
            rate: 2000.0,
            warmup: Duration::from_secs(180),
            retention: Duration::from_secs(120),
            quote_every: Duration::from_secs(1),
        }
    }
}

/// Returns base nodes with the two sources of the market.
///
/// # Panics
///
/// Panics if `config.rate` is not a positive number.
#[must_use]
pub fn base(config: MarketConfig) -> BaseNodes {
    assert!(
        config.rate.is_finite() && config.rate > 0.0,
        "the rate is a positive number"
    );
    let mut base = BaseNodes::new();
    base.add_source(Arc::new(OrdersSource { config }))
        .expect("a new name");
    base.add_source(Arc::new(GreeksSource { config }))
        .expect("a new name");
    base
}

fn datetime() -> DataType {
    DataType::Datetime {
        unit: TimeUnit::Microseconds,
        time_zone: Some("UTC".into()),
    }
}

fn symbols(names: &[&str]) -> DataType {
    DataType::Enum(names.iter().map(|&s| s.to_owned()).collect())
}

/// Returns the schema of `orders`.
#[must_use]
pub fn orders_schema() -> Schema {
    let field = |name, dtype, nullable| Column::new(Field::new(name, dtype, nullable));
    let dict = |name, id| Column::with_dictionary(Field::new(name, DataType::String, false), id);
    Schema::new(vec![
        field("order_id", DataType::String, false),
        dict("username", USERNAMES),
        field("product", DataType::String, false),
        dict("symbol", SYMBOLS),
        field("expiry", DataType::Date, false),
        field("strike", DataType::Float64, false),
        field("option_kind", symbols(&["call", "put"]), false),
        field("side", symbols(&["buy", "sell"]), false),
        field("order_type", symbols(&["market", "limit"]), false),
        field("price", DataType::Float64, true),
        field("volume", DataType::Int32, false),
        field("filled_volume", DataType::Int32, false),
        dict("exchange", EXCHANGE_NAMES),
        field("status", symbols(&STATUSES), false),
        field("created_at", datetime(), false),
        field("updated_at", datetime(), false),
    ])
    .expect("valid columns")
}

/// Returns the schema of `greeks`. Its key is `product`.
#[must_use]
pub fn greeks_schema() -> Schema {
    let float = |name| Column::new(Field::new(name, DataType::Float64, false));
    Schema::new(vec![
        Column::new(Field::new("product", DataType::String, false)),
        float("base_price"),
        float("bid"),
        float("ask"),
        float("mark"),
        float("delta"),
        float("gamma"),
        float("vega"),
        float("theta"),
        Column::new(Field::new("quoted_at", datetime(), false)),
    ])
    .expect("valid columns")
}

/// The time now, in microseconds since 1970.
fn now() -> i64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(since.as_micros()).unwrap_or(i64::MAX)
}

fn micros(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}

/// The source kind of `orders`.
#[derive(Debug)]
struct OrdersSource {
    config: MarketConfig,
}

impl SourceFactory for OrdersSource {
    fn name(&self) -> &str {
        "orders"
    }

    fn schema(&self) -> &Schema {
        static SCHEMA: std::sync::LazyLock<Schema> = std::sync::LazyLock::new(orders_schema);
        &SCHEMA
    }

    fn build<'scope>(
        &self,
        scope: Scope<'scope, Time>,
        context: &BuildContext<'_>,
    ) -> Built<'scope> {
        let (upserter, arranged) = Upserter::build(scope, "Market:orders");
        #[allow(clippy::cast_precision_loss)] // The number of workers is small.
        let rate = self.config.rate / context.peers as f64;
        Built {
            source: Box::new(OrdersPart {
                index: context.index,
                rate,
                warmup: micros(self.config.warmup),
                retention: micros(self.config.retention),
                dictionaries: Arc::clone(context.dictionaries),
                book: None,
                upserter,
                scratch: Records::new(),
                records: 0,
            }),
            arranged,
        }
    }
}

/// The `orders` part of one worker.
#[derive(Debug)]
struct OrdersPart {
    index: usize,
    rate: f64,
    warmup: i64,
    retention: i64,
    dictionaries: Arc<Dictionaries>,
    /// The book, after the first poll.
    book: Option<Book>,
    upserter: Upserter,
    scratch: Records,
    records: u64,
}

impl OrdersPart {
    /// Interns the strings of the orders, which may ask the dictionary authority.
    fn ids(&self) -> Result<Ids, SourceError> {
        let intern = |id: DictionaryId, texts: &mut dyn Iterator<Item = String>| {
            let dictionary = self
                .dictionaries
                .get(id)
                .ok_or_else(|| SourceError::new(format!("the dictionary {id} is missing")))?;
            texts
                .map(|t| dictionary.intern(t.as_bytes()).map_err(SourceError::new))
                .collect::<Result<Vec<u32>, SourceError>>()
        };
        Ok(Ids {
            users: intern(USERNAMES, &mut (0..USERS).map(user))?,
            symbols: intern(
                SYMBOLS,
                &mut UNDERLYINGS.iter().map(|u| u.symbol.to_owned()),
            )?,
            exchanges: intern(
                EXCHANGE_NAMES,
                &mut EXCHANGES.iter().map(|e| e.0.to_owned()),
            )?,
        })
    }
}

impl Source for OrdersPart {
    fn poll(&mut self) -> Result<(), SourceError> {
        let now = now();
        if self.book.is_none() {
            let ids = self.ids()?;
            let start = now - self.warmup;
            self.book = Some(Book::new(self.index, self.rate, self.retention, ids, start));
        }
        let book = self.book.as_mut().expect("the book exists");
        let to = (book.clock + MAX_STEP).min(now);
        book.advance(to, &mut self.scratch);
        self.records += self.scratch.len() as u64;
        self.upserter.append(&mut self.scratch);
        Ok(())
    }

    fn commit(&mut self, _time: Time) {
        self.upserter.commit();
    }

    fn compact(&mut self, time: Time) {
        self.upserter.compact(time);
    }

    fn close(&mut self) {
        self.upserter.close();
    }

    fn stats(&self) -> SourceStats {
        let caught_up = self
            .book
            .as_ref()
            .is_some_and(|b| now() - b.clock < MAX_STEP);
        SourceStats::new(self.records, caught_up)
    }
}

/// The source kind of `greeks`.
#[derive(Debug)]
struct GreeksSource {
    config: MarketConfig,
}

impl SourceFactory for GreeksSource {
    fn name(&self) -> &str {
        "greeks"
    }

    fn schema(&self) -> &Schema {
        static SCHEMA: std::sync::LazyLock<Schema> = std::sync::LazyLock::new(greeks_schema);
        &SCHEMA
    }

    fn build<'scope>(
        &self,
        scope: Scope<'scope, Time>,
        context: &BuildContext<'_>,
    ) -> Built<'scope> {
        let (upserter, arranged) = Upserter::build(scope, "Market:greeks");
        Built {
            source: Box::new(GreeksPart {
                index: context.index as u64,
                peers: context.peers as u64,
                every: micros(self.config.quote_every),
                next: 0,
                spot: None,
                quoted: HashSet::new(),
                upserter,
                row: RowWriter::new(GREEK_COLUMNS),
                records: 0,
            }),
            arranged,
        }
    }
}

/// The `greeks` part of one worker.
#[derive(Debug)]
struct GreeksPart {
    index: u64,
    peers: u64,
    every: i64,
    /// The time of the next prices.
    next: i64,
    spot: Option<Spot>,
    /// The contracts of the last prices, so that the part deletes a contract that leaves the
    /// grid.
    quoted: HashSet<String>,
    upserter: Upserter,
    row: RowWriter,
    records: u64,
}

impl GreeksPart {
    /// Prices the contracts of this worker at `now`.
    fn quote(&mut self, now: i64) {
        let spot = self.spot.get_or_insert_with(|| Spot::at(now));
        spot.advance(now);
        let mut quoted = HashSet::with_capacity(self.quoted.len());
        for expiry in expiries(now) {
            for underlying in 0..UNDERLYINGS.len() {
                let price = spot.price(underlying);
                for strike in strikes(underlying) {
                    for put in [false, true] {
                        let c = Contract {
                            underlying,
                            put,
                            strike,
                            expiry,
                        };
                        let product = c.product();
                        if stable_hash(product.as_bytes()) % self.peers != self.index {
                            continue;
                        }
                        let m = c.model(price, now);
                        let row = &mut self.row;
                        row.clear();
                        row.bytes(product.as_bytes());
                        for v in [
                            round_to(price, 0.01),
                            m.bid,
                            m.ask,
                            round_to(m.mark(), 0.0001),
                            round_to(m.delta, 0.0001),
                            round_to(m.gamma, 0.000_001),
                            round_to(m.vega, 0.0001),
                            round_to(m.theta, 0.0001),
                        ] {
                            row.float(v);
                        }
                        row.int(now);
                        self.upserter.push(product.as_bytes(), Some(row.finish()));
                        self.records += 1;
                        self.quoted.remove(&product);
                        quoted.insert(product);
                    }
                }
            }
        }
        // The contracts that left the grid, because their expiry closed.
        for gone in std::mem::replace(&mut self.quoted, quoted) {
            self.upserter.push(gone.as_bytes(), None);
            self.records += 1;
        }
    }
}

impl Source for GreeksPart {
    fn poll(&mut self) -> Result<(), SourceError> {
        let now = now();
        if now >= self.next {
            self.next = now + self.every;
            self.quote(now);
        }
        Ok(())
    }

    fn commit(&mut self, _time: Time) {
        self.upserter.commit();
    }

    fn compact(&mut self, time: Time) {
        self.upserter.compact(time);
    }

    fn close(&mut self) {
        self.upserter.close();
    }

    fn stats(&self) -> SourceStats {
        SourceStats::new(self.records, self.spot.is_some())
    }
}
