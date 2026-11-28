//! The market model: the underlyings, their prices, the contracts, and Black-Scholes.

use std::f64::consts::{SQRT_2, TAU};
use std::fmt::Write as _;

/// An underlying: its symbol, its share of the orders, its price at the reference time, its
/// implied volatility, and the interval of its strikes. The values are near those of the
/// option chains at the close on 2026-11-25.
pub(crate) struct Underlying {
    pub(crate) symbol: &'static str,
    pub(crate) share: f64,
    pub(crate) price: f64,
    pub(crate) vol: f64,
    pub(crate) step: f64,
}

const fn u(symbol: &'static str, share: f64, price: f64, vol: f64, step: f64) -> Underlying {
    Underlying {
        symbol,
        share,
        price,
        vol,
        step,
    }
}

pub(crate) const UNDERLYINGS: [Underlying; 10] = [
    u("SPY", 0.20, 716.70, 0.23, 1.0),
    u("QQQ", 0.12, 633.93, 0.34, 1.0),
    u("NVDA", 0.13, 149.30, 0.53, 1.0),
    u("TSLA", 0.13, 380.14, 0.50, 2.5),
    u("AAPL", 0.08, 355.58, 0.30, 2.5),
    u("AMD", 0.07, 406.03, 0.60, 2.5),
    u("META", 0.07, 609.89, 0.40, 2.5),
    u("AMZN", 0.07, 244.43, 0.38, 2.5),
    u("GOOG", 0.07, 270.98, 0.37, 2.5),
    u("NFLX", 0.06, 59.41, 0.33, 1.0),
];

/// The days to expiry that orders ask for, and how often they ask for each. Each one maps to
/// the first Friday expiry on or after it.
pub(crate) const DAYS_TO_EXPIRY: [(i64, f64); 14] = [
    (0, 14.0),
    (1, 9.0),
    (2, 7.0),
    (3, 6.0),
    (4, 6.0),
    (7, 10.0),
    (9, 5.0),
    (14, 8.0),
    (21, 6.0),
    (30, 8.0),
    (45, 5.0),
    (60, 4.0),
    (90, 3.0),
    (180, 2.0),
];

/// The number of strikes on each side of the reference price. The grid of contracts has
/// `2 * STRIKES + 1` strikes for each underlying, expiry, and kind.
pub(crate) const STRIKES: i32 = 15;

/// A contract: its underlying, kind, strike, and expiry (days since 1970). Two contracts are
/// equal when their strikes have the same bits, so a set can hold contracts.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Contract {
    pub(crate) underlying: usize,
    pub(crate) put: bool,
    pub(crate) strike: f64,
    pub(crate) expiry: i64,
}

impl PartialEq for Contract {
    fn eq(&self, other: &Self) -> bool {
        self.id() == other.id()
    }
}

impl Eq for Contract {}

impl std::hash::Hash for Contract {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.id().hash(state);
    }
}

impl Contract {
    /// The name of the contract, for example `AAPL 2026-12-18 232.5 C`.
    pub(crate) fn product(&self) -> String {
        let mut name = String::new();
        self.write_product(&mut name);
        name
    }

    /// Writes the name of the contract to the end of `out`.
    pub(crate) fn write_product(&self, out: &mut String) {
        let (y, m, d) = civil(self.expiry);
        let kind = if self.put { 'P' } else { 'C' };
        let symbol = UNDERLYINGS[self.underlying].symbol;
        let _ = write!(out, "{symbol} {y}-{m:02}-{d:02} {} {kind}", self.strike);
    }

    fn id(&self) -> (usize, bool, u64, i64) {
        (
            self.underlying,
            self.put,
            self.strike.to_bits(),
            self.expiry,
        )
    }

    /// The quote and the greeks of the contract at `now`, when its underlying has the price
    /// `spot`. The quote is a cent or 1% on each side of the model price, whichever is more.
    pub(crate) fn model(&self, spot: f64, now: i64) -> Model {
        let vol = UNDERLYINGS[self.underlying].vol;
        let g = black_scholes(spot, self.strike, years_to(self.expiry, now), vol, self.put);
        let half = (g.price * 0.01).max(0.01);
        let bid = round_to((g.price - half).max(0.0), 0.01);
        let ask = round_to(g.price + half, 0.01).max(bid + 0.01);
        Model {
            bid,
            ask,
            delta: g.delta,
            gamma: g.gamma,
            vega: g.vega,
            theta: g.theta,
        }
    }
}

/// The strikes of the grid of underlying `u`, around its reference price.
pub(crate) fn strikes(u: usize) -> impl Iterator<Item = f64> {
    let Underlying { price, step, .. } = UNDERLYINGS[u];
    let center = round_to(price, step);
    (-STRIKES..=STRIKES)
        .map(move |i| center + f64::from(i) * step)
        .filter(|s| *s > 0.0)
}

/// Returns `strike` moved into the grid of underlying `u`.
pub(crate) fn clamp_strike(u: usize, strike: f64) -> f64 {
    let Underlying { price, step, .. } = UNDERLYINGS[u];
    let center = round_to(price, step);
    let span = f64::from(STRIKES) * step;
    strike.clamp((center - span).max(step), center + span)
}

/// The expiries of the grid at `now`, in the order of [`DAYS_TO_EXPIRY`], with no repeats.
pub(crate) fn expiries(now: i64) -> Vec<i64> {
    let mut out: Vec<i64> = Vec::with_capacity(DAYS_TO_EXPIRY.len());
    for (dte, _) in DAYS_TO_EXPIRY {
        let e = expiry_on_or_after(days(now) + dte, now);
        if !out.contains(&e) {
            out.push(e);
        }
    }
    out
}

/// The quote and the greeks of a contract at one time.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Model {
    pub(crate) bid: f64,
    pub(crate) ask: f64,
    pub(crate) delta: f64,
    pub(crate) gamma: f64,
    pub(crate) vega: f64,
    pub(crate) theta: f64,
}

impl Model {
    /// The middle of the bid and the ask.
    pub(crate) fn mark(&self) -> f64 {
        (self.bid + self.ask) / 2.0
    }
}

/// The price and the greeks of one option, for one share.
struct Greeks {
    price: f64,
    delta: f64,
    /// The change of delta for a change of 1 in the underlying price.
    gamma: f64,
    /// The change of price for a change of 1 point (0.01) in volatility.
    vega: f64,
    /// The change of price in one calendar day.
    theta: f64,
}

/// A European option, by Black-Scholes with no rates or dividends. `t` is in years.
fn black_scholes(spot: f64, strike: f64, t: f64, vol: f64, put: bool) -> Greeks {
    let sd = vol * t.sqrt();
    let d1 = ((spot / strike).ln() + 0.5 * sd * sd) / sd;
    let d2 = d1 - sd;
    let call = spot * norm_cdf(d1) - strike * norm_cdf(d2);
    let density = (-0.5 * d1 * d1).exp() / TAU.sqrt();
    Greeks {
        price: if put { call - spot + strike } else { call },
        delta: if put {
            norm_cdf(d1) - 1.0
        } else {
            norm_cdf(d1)
        },
        gamma: density / (spot * sd),
        vega: spot * density * t.sqrt() / 100.0,
        theta: -spot * density * vol / (2.0 * t.sqrt()) / 365.0,
    }
}

/// The standard normal distribution function.
fn norm_cdf(x: f64) -> f64 {
    0.5 * (1.0 + erf(x / SQRT_2))
}

/// The error function (Abramowitz and Stegun 7.1.26, with an error below 1.5e-7).
fn erf(x: f64) -> f64 {
    let t = 1.0 / (1.0 + 0.327_591_1 * x.abs());
    let poly = t
        * (0.254_829_592
            + t * (-0.284_496_736
                + t * (1.421_413_741 + t * (-1.453_152_027 + t * 1.061_405_429))));
    let y = 1.0 - poly * (-x * x).exp();
    if x < 0.0 { -y } else { y }
}

pub(crate) fn round_to(x: f64, step: f64) -> f64 {
    (x / step).round() * step
}

/// Microseconds in one day.
const DAY: i64 = 86_400_000_000;

/// The options close, 15:00 in Chicago (UTC-6), in microseconds after the start of the day in
/// UTC. We ignore daylight saving time. The market trades at all hours, so the demo always
/// has data, but each expiry ends at this close.
const CLOSE: i64 = 21 * 3_600_000_000;

/// The years from `now` to the close on day `expiry`, at least one minute.
pub(crate) fn years_to(expiry: i64, now: i64) -> f64 {
    #[allow(clippy::cast_precision_loss)] // Microseconds of a few years fit in an f64.
    let us = (expiry * DAY + CLOSE - now).max(60_000_000) as f64;
    us / (365.0 * DAY as f64)
}

/// The first Friday expiry on or after day `d` that has not closed at `now`.
fn expiry_on_or_after(d: i64, now: i64) -> i64 {
    let friday = friday_on_or_after(d);
    if friday * DAY + CLOSE <= now {
        friday + 7
    } else {
        friday
    }
}

/// The day of `us` (microseconds since 1970), as days since 1970.
pub(crate) fn days(us: i64) -> i64 {
    us.div_euclid(DAY)
}

/// The first Friday on or after day `d`. 1970-01-01 was a Thursday.
fn friday_on_or_after(d: i64) -> i64 {
    let weekday = (d + 3).rem_euclid(7); // Monday is 0.
    d + (4 - weekday).rem_euclid(7)
}

/// The year, month, and day of day `d` (days since 1970), by Howard Hinnant's algorithm.
fn civil(d: i64) -> (i64, i64, i64) {
    let z = d + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

/// The time constant of the prices, in seconds. A price forgets a move after about this long.
const SPOT_TAU: f64 = 600.0;

/// The seconds of history that set a price. After this many steps, the start of the walk has
/// no effect that an f64 can show.
const SPOT_HISTORY: i64 = 24_000;

/// The typical distance of a price from its reference, as a share of its volatility.
const SPOT_SPREAD: f64 = 0.08;

/// The price of each underlying, one step for each second.
///
/// The log of each price is a mean-reverting random walk around the reference price. The
/// shock of each second is a hash of the underlying and the second, so every worker, in every
/// process, computes the same prices with no messages.
#[derive(Debug, Clone)]
pub(crate) struct Spot {
    second: i64,
    x: [f64; UNDERLYINGS.len()],
}

impl Spot {
    /// The prices at `us` (microseconds since 1970).
    pub(crate) fn at(us: i64) -> Self {
        let mut spot = Self {
            second: us.div_euclid(1_000_000) - SPOT_HISTORY,
            x: [0.0; UNDERLYINGS.len()],
        };
        spot.advance(us);
        spot
    }

    /// Moves the prices to `us`. A time before the current one does not move them.
    pub(crate) fn advance(&mut self, us: i64) {
        let target = us.div_euclid(1_000_000);
        let keep = (-1.0 / SPOT_TAU).exp();
        let scale = (1.0 - keep * keep).sqrt() * SPOT_SPREAD;
        while self.second < target {
            self.second += 1;
            for (i, x) in self.x.iter_mut().enumerate() {
                let seed = (i as u64) << 56 ^ self.second.cast_unsigned();
                let shock = Rng::new(seed).normal();
                *x = keep * *x + scale * UNDERLYINGS[i].vol * shock;
            }
        }
    }

    /// The price of underlying `u`.
    pub(crate) fn price(&self, u: usize) -> f64 {
        UNDERLYINGS[u].price * self.x[u].exp()
    }
}

/// A small random number generator (SplitMix64). The demo needs no better one.
#[derive(Debug, Clone)]
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number in `0.0..1.0`.
    pub(crate) fn uniform(&mut self) -> f64 {
        #[allow(clippy::cast_precision_loss)] // 53 bits fit in an f64 exactly.
        let x = (self.next_u64() >> 11) as f64;
        x / (1u64 << 53) as f64
    }

    /// A number in `range`.
    pub(crate) fn range(&mut self, range: std::ops::Range<i64>) -> i64 {
        let span = (range.end - range.start).cast_unsigned();
        range.start + (self.next_u64() % span).cast_signed()
    }

    /// An index below `n`.
    pub(crate) fn index(&mut self, n: usize) -> usize {
        let n = u64::try_from(n).expect("a small number");
        usize::try_from(self.next_u64() % n).expect("below a usize")
    }

    /// A standard normal number (Box-Muller).
    pub(crate) fn normal(&mut self) -> f64 {
        let u1 = self.uniform().max(f64::MIN_POSITIVE);
        let u2 = self.uniform();
        (-2.0 * u1.ln()).sqrt() * (TAU * u2).cos()
    }

    /// A time from an exponential distribution with the mean `mean` seconds, in microseconds.
    pub(crate) fn wait(&mut self, mean: f64) -> i64 {
        let u = self.uniform();
        #[allow(clippy::cast_possible_truncation)] // A wait of a few minutes fits.
        let us = (-mean * (1.0 - u).ln() * 1e6) as i64;
        us.max(1)
    }

    /// An index into `weights`, picked in proportion to the weights.
    pub(crate) fn pick(&mut self, weights: impl Iterator<Item = f64> + Clone) -> usize {
        let total: f64 = weights.clone().sum();
        let mut at = self.uniform() * total;
        let mut last = 0;
        for (i, w) in weights.enumerate() {
            if at < w {
                return i;
            }
            at -= w;
            last = i;
        }
        last
    }
}

/// A hash of `bytes` that every process computes the same (FNV-1a).
pub(crate) fn stable_hash(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_contract_has_the_name_of_its_series() {
        let c = Contract {
            underlying: 4,
            put: false,
            strike: 232.5,
            expiry: 20_805,
        };
        assert_eq!(c.product(), "AAPL 2026-12-18 232.5 C");
    }

    #[test]
    fn put_call_parity_holds() {
        let (spot, strike, t, vol) = (100.0, 105.0, 0.25, 0.3);
        let call = black_scholes(spot, strike, t, vol, false);
        let put = black_scholes(spot, strike, t, vol, true);
        assert!((call.price - put.price - (spot - strike)).abs() < 1e-9);
        assert!((call.delta - put.delta - 1.0).abs() < 1e-9);
    }

    #[test]
    fn two_walks_from_different_starts_agree() {
        let now = 1_795_000_000_000_000;
        let mut early = Spot::at(now - 3_600_000_000);
        early.advance(now);
        let late = Spot::at(now);
        for u in 0..UNDERLYINGS.len() {
            let (a, b) = (early.price(u), late.price(u));
            assert!((a - b).abs() / a < 1e-9, "{a} and {b}");
        }
    }

    #[test]
    fn expiries_are_fridays_that_have_not_closed() {
        let now = 1_795_000_000_000_000;
        for e in expiries(now) {
            assert_eq!((e + 3).rem_euclid(7), 4, "a Friday");
            assert!(e * DAY + CLOSE > now);
        }
    }
}
