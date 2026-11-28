//! Tests of the compiler: plans over a feed, with the rows that they give.

use std::collections::HashMap;
use std::sync::Arc;

use diff_table_data::{
    Column, DataType, Dictionaries, Dictionary, DictionaryId, Field, Layout, RowWriter, Schema,
    Value,
};
use diff_table_plan::{Plan, Table, col, len, lit, source, when};
use timely::dataflow::ProbeHandle;
use timely::dataflow::operators::Probe;

use super::*;
use crate::fault::Fault;
use crate::source::{FeedSource, Records, SourceFactory};
use crate::trace::{Time, arrange_rows, contents};

const REGIONS: DictionaryId = DictionaryId::new(0);

fn schema() -> Schema {
    Schema::new(vec![
        Column::new(Field::new("id", DataType::Int64, false)),
        Column::new(Field::new("price", DataType::Float64, true)),
        Column::with_dictionary(Field::new("region", DataType::String, true), REGIONS),
        Column::new(Field::new(
            "side",
            DataType::Enum(vec!["buy".into(), "sell".into()]),
            false,
        )),
        Column::new(Field::new("open", DataType::Boolean, false)),
    ])
    .expect("distinct names")
}

/// An order: its id, price, region, side, and whether it is open.
type Order = (i64, Option<f64>, Option<&'static str>, &'static str, bool);

fn records(dicts: &Dictionaries, orders: &[Order], deletes: &[i64]) -> Records {
    let regions = dicts.get(REGIONS).expect("the test adds it");
    let mut records = Records::new();
    let mut w = RowWriter::new(5);
    for &(id, price, region, side, open) in orders {
        w.clear();
        w.int(id);
        match price {
            Some(p) => w.float(p),
            None => w.null(),
        }
        match region {
            Some(r) => w.dict(regions.intern(r.as_bytes()).expect("local")),
            None => w.null(),
        }
        w.int(i64::from(side == "sell"));
        w.int(i64::from(open));
        records.push(&id.to_be_bytes(), Some(w.finish()));
    }
    for id in deletes {
        records.push(&id.to_be_bytes(), None);
    }
    records
}

/// Shows a value of type `dtype` as text.
fn show(
    v: Option<Value>,
    dtype: &DataType,
    dicts: &Dictionaries,
    dict: Option<DictionaryId>,
) -> String {
    match (v, dtype) {
        (None, _) => "null".into(),
        (Some(Value::Int(i)), DataType::Boolean) => (i != 0).to_string(),
        (Some(Value::Int(i)), DataType::Enum(symbols)) => {
            symbols[usize::try_from(i).expect("an index")].clone()
        }
        (Some(Value::Int(i)), _) => i.to_string(),
        (Some(Value::Float(f)), _) => f.to_string(),
        (Some(Value::Bytes(b)), _) => String::from_utf8(b).expect("utf-8"),
        (Some(Value::Dict(id)), _) => {
            let d = dicts
                .get(dict.expect("a dictionary column"))
                .expect("known");
            String::from_utf8(d.known(id).expect("known").to_vec()).expect("utf-8")
        }
        (Some(v), _) => format!("{v:?}"),
    }
}

/// Runs `plan` over a feed with the rows of `orders`, and returns the output rows as text, in
/// order.
fn run(plan: &Plan, orders: &[Order]) -> Result<Vec<Vec<String>>, CompileError> {
    run_ticks(plan, &[(orders, &[])])
}

/// The upserts and the deletes of one tick.
type Tick<'a> = (&'a [Order], &'a [i64]);

/// Runs `plan` over a feed with one tick for each entry of `ticks`, and returns the output rows
/// after the last tick as text, in order.
fn run_ticks(plan: &Plan, ticks: &[Tick<'_>]) -> Result<Vec<Vec<String>>, CompileError> {
    let plan = plan.clone();
    let ticks: Vec<(Vec<Order>, Vec<i64>)> = ticks
        .iter()
        .map(|(o, d)| (o.to_vec(), d.to_vec()))
        .collect();
    timely::execute_directly(move |worker| {
        let dicts = Arc::new(Dictionaries::new());
        dicts.get_or_insert_with(REGIONS, || Dictionary::new(REGIONS));
        let source = FeedSource::new("orders", schema());
        let feed = source.feed();
        let probe = ProbeHandle::new();
        let built = worker.dataflow::<Time, _, _>(|scope| {
            let part = source.build(scope, 0, 1);
            let inputs = HashMap::from([(
                "orders".to_string(),
                InputNode {
                    arranged: part.arranged,
                    schema: schema(),
                },
            )]);
            let compiled = compile(&plan, &inputs, &dicts, &Fault::default())?;
            let schema = compiled.schema();
            let arranged = match compiled.output {
                Output::Arranged(a) => a,
                Output::Rows(r) => arrange_rows(r, "Output"),
            };
            arranged.stream.probe_with(&probe);
            Ok::<_, CompileError>((part.source, arranged.trace, schema))
        });
        let (mut part, mut trace, schema) = built?;
        for (time, (orders, deletes)) in (0..).zip(&ticks) {
            feed.append(&mut records(&dicts, orders, deletes));
            part.poll().expect("a feed does not fail");
            part.commit(time);
            worker.step_while(|| probe.less_than(&(time + 1)));
        }
        let layout = Layout::new(schema.encodings());
        let mut rows: Vec<Vec<String>> = contents(&mut trace)
            .into_iter()
            .map(|(_, row, count)| {
                assert_eq!(count, 1, "each key has one row");
                layout
                    .decode(&row)
                    .into_iter()
                    .zip(schema.columns())
                    .map(|(v, c)| {
                        let dict = match &c.encoding {
                            diff_table_data::Encoding::Dict(id) => Some(*id),
                            _ => None,
                        };
                        show(v, &c.field.dtype, &dicts, dict)
                    })
                    .collect()
            })
            .collect();
        part.close();
        rows.sort();
        Ok(rows)
    })
}

const ORDERS: &[Order] = &[
    (1, Some(10.0), Some("east"), "buy", true),
    (2, Some(25.5), Some("west"), "sell", false),
    (3, None, Some("east"), "sell", true),
    (4, Some(7.0), None, "buy", true),
];

fn rows(text: &[&[&str]]) -> Vec<Vec<String>> {
    text.iter()
        .map(|r| r.iter().map(ToString::to_string).collect())
        .collect()
}

#[test]
fn a_source_is_its_own_rows() {
    let got = run(&Plan::new("v", source("orders")), ORDERS).expect("compiles");
    assert_eq!(got.len(), 4);
    assert_eq!(got[0], ["1", "10", "east", "buy", "true"]);
}

#[test]
fn row_operations_fuse_into_one_program() {
    let view: Table = source("orders")
        .filter(col("price").gt(lit(8.0)))
        .with_columns([(col("price") * lit(2)).alias("double")])
        .select([col("id"), col("region"), col("double"), col("side")])
        .rename([("double", "twice")])
        .drop(["side"]);
    let got = run(&Plan::new("v", view), ORDERS).expect("compiles");
    assert_eq!(got, rows(&[&["1", "east", "20"], &["2", "west", "51"]]));
}

#[test]
fn comparisons_with_dictionaries_and_enums_use_ids_and_indexes() {
    let view = source("orders")
        .filter(
            col("region")
                .eq(lit("east"))
                .and(col("side").eq(lit("sell"))),
        )
        .select([col("id")]);
    assert_eq!(
        run(&Plan::new("v", view), ORDERS).expect("compiles"),
        rows(&[&["3"]])
    );

    let view = source("orders")
        .filter(col("side").neq(lit("hold")))
        .select([col("id")]);
    let err = run(&Plan::new("v", view), ORDERS).expect_err("not a symbol");
    assert!(matches!(err, CompileError::Plan(_)), "{err}");

    let view = source("orders")
        .filter(lit("west").eq(col("region")))
        .select([col("id"), col("side").cast(DataType::String).alias("s")]);
    assert_eq!(
        run(&Plan::new("v", view), ORDERS).expect("compiles"),
        rows(&[&["2", "sell"]])
    );
}

#[test]
fn nulls_propagate_and_when_chooses() {
    let view = source("orders").select([
        col("id"),
        when(col("price").is_null())
            .then(lit(-1.0))
            .otherwise(col("price"))
            .alias("p"),
        col("region").fill_null(lit("none")).alias("r"),
    ]);
    assert_eq!(
        run(&Plan::new("v", view), ORDERS).expect("compiles"),
        rows(&[
            &["1", "10", "east"],
            &["2", "25.5", "west"],
            &["3", "-1", "east"],
            &["4", "7", "none"],
        ])
    );
}

#[test]
fn plans_that_read_missing_nodes_or_use_later_features_are_errors() {
    let err = run(&Plan::new("v", source("trades")), ORDERS).expect_err("no trades");
    assert!(matches!(err, CompileError::Plan(_)), "{err}");
    let view = source("orders").sort([col("price")], &[false]);
    let err = run(&Plan::new("v", view), ORDERS).expect_err("not yet");
    assert!(matches!(err, CompileError::NotYet { .. }), "{err}");
}

fn by_region() -> Table {
    source("orders").group_by([col("region")]).agg([
        len().alias("n"),
        col("price").sum().alias("total"),
        col("price").count().alias("priced"),
        col("price").mean().alias("avg"),
        col("price").min().alias("low"),
        col("price").max().alias("high"),
        col("id").first().alias("first"),
        col("id").last().alias("last"),
    ])
}

#[test]
fn group_by_computes_each_aggregation() {
    let got = run(&Plan::new("v", by_region()), ORDERS).expect("compiles");
    assert_eq!(
        got,
        rows(&[
            &["east", "2", "10", "1", "10", "10", "10", "1", "3"],
            &["null", "1", "7", "1", "7", "7", "7", "4", "4"],
            &["west", "1", "25.5", "1", "25.5", "25.5", "25.5", "2", "2"],
        ])
    );
}

#[test]
fn group_by_follows_upserts_and_deletes() {
    let ticks: &[Tick<'_>] = &[
        (ORDERS, &[]),
        // Order 3 gets a price, order 5 joins the east, and order 4 goes.
        (
            &[
                (3, Some(30.0), Some("east"), "sell", true),
                (5, Some(2.0), Some("east"), "buy", true),
            ],
            &[4],
        ),
        // Order 2 moves to the east, so the west has no rows.
        (&[(2, Some(25.5), Some("east"), "sell", false)], &[]),
    ];
    let got = run_ticks(&Plan::new("v", by_region()), ticks).expect("compiles");
    assert_eq!(
        got,
        rows(&[&["east", "4", "67.5", "4", "16.875", "2", "30", "1", "5"]])
    );
}

#[test]
fn agg_expressions_combine_slots_and_keys_keep_their_dictionary() {
    let view = source("orders")
        .filter(col("open"))
        .group_by([col("region"), col("side")])
        .agg([
            (col("price").sum() / len()).alias("per_row"),
            col("region").max().alias("top"),
        ])
        .filter(col("region").eq(lit("east")));
    let got = run(&Plan::new("v", view), ORDERS).expect("compiles");
    assert_eq!(
        got,
        rows(&[
            &["east", "buy", "10", "east"],
            &["east", "sell", "0", "east"]
        ])
    );
}
