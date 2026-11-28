//! The four views of the dashboard, as plans on `orders` and `greeks`.

use diff_table::plan::{JoinHow, Plan, Table, col, len, lit, source, when};

/// The number of rows of each list.
const ROWS: i64 = 15;

/// Each order with the quote and the greeks of its contract.
fn priced() -> Table {
    source("orders").join(source("greeks"), "product", JoinHow::Left)
}

/// 1 for a buy and -1 for a sell.
fn sign() -> diff_table::plan::Expr {
    when(col("side").eq(lit("buy")))
        .then(lit(1.0))
        .otherwise(lit(-1.0))
}

/// The views, with their titles.
#[must_use]
pub fn all() -> Vec<(&'static str, Plan)> {
    vec![
        ("Risk by symbol", risk()),
        ("Exchanges", exchanges()),
        ("Latest fills", fills()),
        ("Largest resting limit orders", resting()),
    ]
}

/// The net delta and vega of the fills of each symbol, for 100 shares a contract.
fn risk() -> Plan {
    let shares = col("filled_volume") * sign() * lit(100.0);
    Plan::new(
        "risk_by_symbol",
        priced()
            .with_columns([
                (shares.clone() * col("delta")).alias("delta"),
                (shares * col("vega")).alias("vega"),
            ])
            .group_by([col("symbol")])
            .agg([
                len().alias("orders"),
                col("filled_volume").sum().alias("filled"),
                col("delta").sum().alias("net_delta"),
                col("vega").sum().alias("net_vega"),
            ]),
    )
}

/// The orders, the fill rate, and the cancels of each exchange.
fn exchanges() -> Plan {
    Plan::new(
        "exchanges",
        source("orders")
            .with_columns([col("status")
                .eq(lit("cancelled"))
                .cast(diff_table::data::DataType::Int64)
                .alias("cancelled")])
            .group_by([col("exchange")])
            .agg([
                len().alias("orders"),
                col("volume").sum().alias("volume"),
                col("filled_volume").sum().alias("filled"),
                col("cancelled").sum().alias("cancels"),
            ])
            .with_columns([(col("filled") / col("volume")).alias("fill_rate")]),
    )
}

/// The newest fills, with the mark and the delta of each contract.
fn fills() -> Plan {
    Plan::new(
        "latest_fills",
        priced()
            .filter(col("status").eq(lit("filled")))
            .select([
                col("updated_at"),
                col("username"),
                col("product"),
                col("side"),
                col("filled_volume"),
                col("price"),
                col("mark"),
                col("delta"),
            ])
            .sort([col("updated_at")], &[true])
            .head(lit(ROWS)),
    )
}

/// The resting limit orders with the most premium left to fill.
fn resting() -> Plan {
    let resting = col("order_type").eq(lit("limit")).and(
        col("status")
            .eq(lit("open"))
            .or(col("status").eq(lit("partial"))),
    );
    Plan::new(
        "largest_resting",
        source("orders")
            .filter(resting)
            .with_columns([
                (col("price") * (col("volume") - col("filled_volume")) * lit(100.0))
                    .alias("premium"),
            ])
            .select([
                col("premium"),
                col("username"),
                col("product"),
                col("side"),
                col("volume"),
                col("filled_volume"),
                col("price"),
                col("exchange"),
            ])
            .sort([col("premium")], &[true])
            .head(lit(ROWS)),
    )
}
