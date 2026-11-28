//! The orders of one worker: new orders, and the changes of each order over its life.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::fmt::Write as _;

use diff_table::compute::source::Records;
use diff_table::data::RowWriter;

use super::model::{Contract, DAYS_TO_EXPIRY, Rng, Spot, UNDERLYINGS, clamp_strike, round_to};
use super::model::{days, expiries, years_to};

/// The statuses of an order, in the order of the `status` enum.
pub(crate) const STATUSES: [&str; 4] = ["open", "partial", "filled", "cancelled"];
const OPEN: i64 = 0;
const PARTIAL: i64 = 1;
const FILLED: i64 = 2;
const CANCELLED: i64 = 3;

/// The exchanges that report executions, with their share.
pub(crate) const EXCHANGES: [(&str, f64); 10] = [
    ("CBOE", 0.16),
    ("PHLX", 0.12),
    ("ISE", 0.10),
    ("MIAX", 0.12),
    ("NOM", 0.08),
    ("ARCA", 0.10),
    ("AMEX", 0.09),
    ("EDGX", 0.09),
    ("BOX", 0.06),
    ("C2", 0.08),
];

/// The number of users who place orders.
pub(crate) const USERS: usize = 200;

/// The name of user `i`.
pub(crate) fn user(i: usize) -> String {
    format!("trader{i:03}")
}

/// The dictionary IDs of the strings of the orders, which the source interns once.
#[derive(Debug, Clone)]
pub(crate) struct Ids {
    pub(crate) users: Vec<u32>,
    pub(crate) symbols: Vec<u32>,
    pub(crate) exchanges: Vec<u32>,
}

/// One live order.
#[derive(Debug, Clone)]
struct Order {
    created_at: i64,
    status: i64,
    user: usize,
    contract: Contract,
    product: Box<str>,
    sell: bool,
    market: bool,
    limit: Option<f64>,
    quantity: i64,
    filled: i64,
    exchange: usize,
}

/// What happens to an order at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Next {
    /// An execution.
    Fill,
    /// A resting limit order fills, waits, or the user cancels it.
    Check,
    /// The market deletes the order.
    Delete,
}

/// The order generator of one worker.
#[derive(Debug)]
pub(crate) struct Book {
    /// New orders each second.
    rate: f64,
    /// How long an order stays after its last status, in microseconds.
    retention: i64,
    /// The start of each key, which names the worker.
    prefix: String,
    rng: Rng,
    spot: Spot,
    ids: Ids,
    orders: HashMap<u64, Order>,
    /// The next event of each order, by time in microseconds.
    due: BinaryHeap<Reverse<(i64, u64, Next)>>,
    next_id: u64,
    /// New orders that are owed but not made yet, as a fraction.
    owed: f64,
    /// The time of the book, in microseconds since 1970.
    pub(crate) clock: i64,
    row: RowWriter,
    /// The key of the last order that the book wrote, in a buffer that each record reuses.
    key: String,
}

impl Book {
    /// A book for worker `index`, which makes `rate` orders each second from `start`.
    pub(crate) fn new(index: usize, rate: f64, retention: i64, ids: Ids, start: i64) -> Self {
        Self {
            rate,
            retention,
            prefix: format!("ORD-{index:03}-"),
            rng: Rng::new((index as u64) << 48 ^ start.cast_unsigned()),
            spot: Spot::at(start),
            ids,
            orders: HashMap::new(),
            due: BinaryHeap::new(),
            next_id: 0,
            owed: 0.0,
            clock: start,
            row: RowWriter::new(super::ORDER_COLUMNS),
            key: String::new(),
        }
    }

    /// Makes every change up to `to`, in time order, into `out`.
    pub(crate) fn advance(&mut self, to: i64, out: &mut Records) {
        let from = self.clock;
        #[allow(clippy::cast_precision_loss)] // A span of a few seconds fits.
        let span = (to - from) as f64;
        self.owed += self.rate * span / 1e6;
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let new = self.owed.floor() as u64;
        self.owed -= self.owed.floor();
        for i in 0..new {
            #[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
            let at = from + (span * (i as f64 + 1.0) / (new as f64 + 1.0)) as i64;
            self.run_due(at, out);
            self.place(at, out);
        }
        self.run_due(to, out);
        self.clock = to;
    }

    /// Applies the events up to `to`.
    fn run_due(&mut self, to: i64, out: &mut Records) {
        while let Some(&Reverse((t, id, next))) = self.due.peek()
            && t <= to
        {
            self.due.pop();
            self.apply(id, next, t, out);
        }
    }

    /// Makes a new order at `now`.
    fn place(&mut self, now: i64, out: &mut Records) {
        self.spot.advance(now);
        let underlying = self.rng.pick(UNDERLYINGS.iter().map(|u| u.share));
        let (vol, step) = (UNDERLYINGS[underlying].vol, UNDERLYINGS[underlying].step);
        let spot = self.spot.price(underlying);
        // Most orders are on contracts that expire within a few weeks.
        let dte = DAYS_TO_EXPIRY[self.rng.pick(DAYS_TO_EXPIRY.iter().map(|d| d.1))].0;
        let expiry = expiries(now)
            .into_iter()
            .find(|e| *e >= days(now) + dte)
            .expect("the grid has an expiry for each day to expiry");
        let put = self.rng.uniform() < 0.45;
        // Most orders are near the money, and more are out of the money than in it. The
        // strikes spread with the expected move up to the expiry.
        let out_of_money = self.rng.uniform() < 0.7;
        let up = if put == out_of_money { -1.0 } else { 1.0 };
        let moves = up * self.rng.normal().abs() * 0.9 * vol * years_to(expiry, now).sqrt();
        let strike = clamp_strike(underlying, round_to(spot * moves.exp(), step));
        let contract = Contract {
            underlying,
            put,
            strike,
            expiry,
        };
        let market = self.rng.uniform() < 0.08;
        let mut quantity = 1;
        while quantity < 50 && self.rng.uniform() < 0.72 {
            quantity += 1 + i64::from(quantity > 10) * 4;
        }
        // A limit near the mark.
        let limit = (!market).then(|| {
            let mark = contract.model(spot, now).mark();
            round_to((mark * (1.0 + 0.02 * self.rng.normal())).max(0.01), 0.01)
        });
        let order = Order {
            created_at: now,
            status: OPEN,
            user: self.rng.index(USERS),
            product: contract.product().into_boxed_str(),
            contract,
            sell: self.rng.uniform() < 0.48,
            market,
            limit,
            quantity,
            filled: 0,
            exchange: self.rng.pick(EXCHANGES.iter().map(|e| e.1)),
        };
        let id = self.next_id;
        self.next_id += 1;
        self.record(id, &order, now, out);
        self.orders.insert(id, order);
        // Market orders fill, and about a third of the limit orders fill at once. The others
        // rest.
        let first = if market || self.rng.uniform() < 0.3 {
            (self.rng.range(500..20_000), Next::Fill)
        } else {
            (self.rng.wait(6.0), Next::Check)
        };
        self.due.push(Reverse((now + first.0, id, first.1)));
    }

    /// Applies the event `next` of order `id` at `now`.
    fn apply(&mut self, id: u64, next: Next, now: i64, out: &mut Records) {
        if next == Next::Delete {
            self.orders.remove(&id);
            self.write_key(id);
            out.push(self.key.as_bytes(), None);
            return;
        }
        let Some(mut order) = self.orders.remove(&id) else {
            return;
        };
        let mut after = None;
        match next {
            Next::Fill => {
                let leaves = order.quantity - order.filled;
                let lot = if leaves <= 5 || self.rng.uniform() < 0.4 {
                    leaves
                } else {
                    self.rng.range(1..leaves + 1)
                };
                order.filled += lot;
                if order.filled == order.quantity {
                    order.status = FILLED;
                } else {
                    order.status = PARTIAL;
                    after = Some((self.rng.range(2_000..400_000), Next::Fill));
                }
            }
            Next::Check => {
                let u = self.rng.uniform();
                if u < 0.15 {
                    after = Some((self.rng.range(500..20_000), Next::Fill));
                } else if u < 0.35 {
                    order.status = CANCELLED;
                } else {
                    // The order waits, with no change to its row.
                    self.orders.insert(id, order);
                    let wait = self.rng.wait(6.0);
                    self.due.push(Reverse((now + wait, id, Next::Check)));
                    return;
                }
            }
            Next::Delete => unreachable!("a delete returns above"),
        }
        let (wait, then) = after.unwrap_or((self.retention, Next::Delete));
        self.record(id, &order, now, out);
        self.orders.insert(id, order);
        self.due.push(Reverse((now + wait, id, then)));
    }

    /// Writes the key of order `id` to `self.key`.
    fn write_key(&mut self, id: u64) {
        self.key.clear();
        let _ = write!(self.key, "{}{id:09}", self.prefix);
    }

    /// Writes the row of order `id` at `now`.
    fn record(&mut self, id: u64, order: &Order, now: i64, out: &mut Records) {
        self.write_key(id);
        let key = &self.key;
        let c = &order.contract;
        let row = &mut self.row;
        row.clear();
        row.bytes(key.as_bytes());
        row.dict(self.ids.users[order.user]);
        row.bytes(order.product.as_bytes());
        row.dict(self.ids.symbols[c.underlying]);
        row.int(c.expiry);
        row.float(c.strike);
        row.int(i64::from(c.put));
        row.int(i64::from(order.sell));
        row.int(i64::from(!order.market));
        match order.limit {
            Some(l) => row.float(l),
            None => row.null(),
        }
        row.int(order.quantity);
        row.int(order.filled);
        row.dict(self.ids.exchanges[order.exchange]);
        row.int(order.status);
        row.int(order.created_at);
        row.int(now);
        out.push(key.as_bytes(), Some(row.finish()));
    }
}
