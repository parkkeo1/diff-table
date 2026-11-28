//! Tests of the compiler: plans over a feed, with the rows that they give.

use std::collections::HashMap;
use std::sync::{Arc, Barrier};

use crate::data::{
    Column, DataType, Dictionaries, Dictionary, DictionaryId, Field, Layout, RowWriter, Schema,
    Value,
};
use crate::plan::{
    BindingId, BindingValues, JoinHow, Literal, ParamDef, Plan, SortKey, Table, col, len, lit,
    param, source, when,
};
use differential_dataflow::input::Input;
use timely::dataflow::ProbeHandle;
use timely::dataflow::operators::Probe;

use super::*;
use crate::compute::base::BuildContext;
use crate::compute::fault::Fault;
use crate::compute::source::{FeedSource, Records, SourceFactory};
use crate::compute::trace::{Diff, Time, arrange_rows, contents};

const REGIONS: DictionaryId = DictionaryId::new(0);
const MANAGERS: DictionaryId = DictionaryId::new(1);

/// The schema of the `regions` table, whose keys are region names.
fn region_schema() -> Schema {
    Schema::new(vec![
        Column::with_dictionary(Field::new("manager", DataType::String, true), MANAGERS),
        Column::new(Field::new("floor", DataType::Int64, false)),
    ])
    .expect("distinct names")
}

/// The changes to the `regions` table in one tick: a name, and its manager and floor, or
/// `None` to delete it.
type RegionTick<'a> = &'a [(&'a str, Option<(&'a str, i64)>)];

const REGION_ROWS: RegionTick<'static> = &[("east", Some(("ann", 3))), ("west", Some(("bob", 5)))];

/// A change to the `regions` table that a worker thread owns.
type OwnedRegion = (String, Option<(String, i64)>);

fn region_records(dicts: &Dictionaries, regions: RegionTick<'_>) -> Records {
    let managers = dicts.get(MANAGERS).expect("the test adds it");
    let mut records = Records::new();
    let mut w = RowWriter::new(2);
    for &(name, row) in regions {
        match row {
            Some((manager, floor)) => {
                w.clear();
                w.dict(managers.intern(manager.as_bytes()).expect("local"));
                w.int(floor);
                records.push(name.as_bytes(), Some(w.finish()));
            }
            None => records.push(name.as_bytes(), None),
        }
    }
    records
}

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
    run_bound(plan, ticks, &[])
}

/// Runs `plan` as [`run_ticks`] does, and returns the rows in the order of their keys.
fn run_page(plan: &Plan, ticks: &[Tick<'_>]) -> Result<Vec<Vec<String>>, CompileError> {
    run_keyed(plan, ticks, &[])
}

/// A change to the bindings: the ID of a binding, its values, and +1 to add it or -1 to remove
/// it.
type Bind<'a> = (u64, &'a [Literal], Diff);

/// Runs `plan` as [`run_ticks`] does, with the changes `binds[i]` to the bindings at tick `i`.
/// The output rows of a bound plan start with the binding ID, as `b{id}`.
fn run_bound(
    plan: &Plan,
    ticks: &[Tick<'_>],
    binds: &[&[Bind<'_>]],
) -> Result<Vec<Vec<String>>, CompileError> {
    let mut rows = run_keyed(plan, ticks, binds)?;
    rows.sort();
    Ok(rows)
}

/// Runs `plan` as [`run_bound`] does, and returns the rows in the order of their keys. The
/// rows of a page are in the order of the page.
fn run_keyed(
    plan: &Plan,
    ticks: &[Tick<'_>],
    binds: &[&[Bind<'_>]],
) -> Result<Vec<Vec<String>>, CompileError> {
    run_on(1, plan, ticks, binds, &[REGION_ROWS])
}

/// Runs `plan` as [`run_keyed`] does, on `workers` workers.
fn run_on(
    workers: usize,
    plan: &Plan,
    ticks: &[Tick<'_>],
    binds: &[&[Bind<'_>]],
    regions: &[RegionTick<'_>],
) -> Result<Vec<Vec<String>>, CompileError> {
    let regions: Vec<Vec<OwnedRegion>> = regions
        .iter()
        .map(|tick| {
            tick.iter()
                .map(|(name, row)| ((*name).to_string(), row.map(|(m, f)| (m.to_string(), f))))
                .collect()
        })
        .collect();
    let binds: Vec<Vec<(BindingId, BindingValues, Diff)>> = binds
        .iter()
        .map(|tick| {
            tick.iter()
                .map(|(id, values, diff)| {
                    let values = BindingValues::encode(&plan.params, values.to_vec())
                        .expect("the test gives values of the right types");
                    (BindingId::new(*id), values, *diff)
                })
                .collect()
        })
        .collect();
    let plan = plan.clone();
    let ticks: Vec<(Vec<Order>, Vec<i64>)> = ticks
        .iter()
        .map(|(o, d)| (o.to_vec(), d.to_vec()))
        .collect();
    let dicts = Arc::new(Dictionaries::new());
    dicts.get_or_insert_with(REGIONS, || Dictionary::new(REGIONS));
    dicts.get_or_insert_with(MANAGERS, || Dictionary::new(MANAGERS));
    let source = FeedSource::new("orders", schema());
    let feed = source.feed();
    let region_source = FeedSource::new("regions", region_schema());
    let region_feed = region_source.feed();
    // Worker 0 pushes the records of a tick between two waits, so that no worker polls
    // before all the records of the tick are in the feed.
    let barrier = Barrier::new(workers);
    let guards = timely::execute(timely::Config::process(workers), move |worker| {
        let context = BuildContext::new(worker.index(), worker.peers(), &dicts);
        let probe = ProbeHandle::new();
        let built = worker.dataflow::<Time, _, _>(|scope| {
            let part = source.build(scope, &context);
            let region_part = region_source.build(scope, &context);
            let inputs = HashMap::from([
                (
                    "orders".to_string(),
                    InputNode {
                        arranged: part.arranged,
                        schema: schema(),
                    },
                ),
                (
                    "regions".to_string(),
                    InputNode {
                        arranged: region_part.arranged,
                        schema: region_schema(),
                    },
                ),
            ]);
            let (bind_input, bindings) = scope.new_collection();
            let compiled = compile(&plan, &inputs, Some(&bindings), &dicts, &Fault::default())?;
            let bound = compiled.bound;
            let schema = compiled.schema();
            let arranged = match compiled.output {
                Output::Arranged(a) => a,
                Output::Rows(r) => arrange_rows(r, "Output"),
            };
            arranged.stream.probe_with(&probe);
            let parts = [part.source, region_part.source];
            Ok::<_, CompileError>((parts, arranged.trace, schema, bind_input, bound))
        });
        let (mut parts, mut trace, schema, mut bind_input, bound) = built?;
        for (tick, (orders, deletes)) in ticks.iter().enumerate() {
            let time = Time::try_from(tick).expect("a test has few ticks");
            barrier.wait();
            if context.index == 0 {
                feed.append(&mut records(&dicts, orders, deletes));
                if let Some(changes) = regions.get(tick) {
                    let changes: Vec<(&str, Option<(&str, i64)>)> = changes
                        .iter()
                        .map(|(n, r)| (n.as_str(), r.as_ref().map(|(m, f)| (m.as_str(), *f))))
                        .collect();
                    region_feed.append(&mut region_records(&dicts, &changes));
                }
                for (id, values, diff) in binds.get(tick).into_iter().flatten() {
                    bind_input.update((*id, values.clone()), *diff);
                }
            }
            bind_input.advance_to(time + 1);
            bind_input.flush();
            barrier.wait();
            for part in &mut parts {
                part.poll().expect("a feed does not fail");
                part.commit(time);
            }
            worker.step_while(|| probe.less_than(&(time + 1)));
        }
        let layout = Layout::new(schema.encodings());
        // A panic here would leave the other workers waiting, so the counts are checked after
        // the workers end.
        let rows: Vec<(Vec<u8>, Vec<String>, Diff)> = contents(&mut trace)
            .into_iter()
            .map(|(key, row, count)| {
                let binding = bound.then(|| {
                    let id = key
                        .first_chunk::<8>()
                        .expect("a bound key has a binding ID");
                    format!("b{}", u64::from_be_bytes(*id))
                });
                let values = layout.decode(&row).into_iter().zip(schema.columns());
                let text = binding
                    .into_iter()
                    .chain(values.map(|(v, c)| {
                        let dict = match &c.encoding {
                            crate::data::Encoding::Dict(id) => Some(*id),
                            _ => None,
                        };
                        show(v, &c.field.dtype, &dicts, dict)
                    }))
                    .collect();
                (key, text, count)
            })
            .collect();
        parts.iter_mut().for_each(|p| p.close());
        Ok::<_, CompileError>(rows)
    })
    .expect("timely starts");
    let mut all = Vec::new();
    for rows in guards.join() {
        all.extend(rows.expect("no worker panics")?);
    }
    for (_, text, count) in &all {
        assert_eq!(*count, 1, "each key has one row on one worker: {text:?}");
    }
    all.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(all.into_iter().map(|(_, row, _)| row).collect())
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
fn int32_arithmetic_wraps_as_in_polars() {
    let int32 = |e: crate::plan::Expr| e.cast(DataType::Int32);
    let view = source("orders").filter(col("id").lt(lit(3))).select([
        col("id"),
        (int32(col("id")) * int32(lit(2_000_000_000))).alias("product"),
    ]);
    assert_eq!(
        run(&Plan::new("v", view), ORDERS).expect("compiles"),
        rows(&[&["1", "2000000000"], &["2", "-294967296"]])
    );
}

#[test]
fn plans_that_read_missing_nodes_or_use_later_features_are_errors() {
    let err = run(&Plan::new("v", source("trades")), ORDERS).expect_err("no trades");
    assert!(matches!(err, CompileError::Plan(_)), "{err}");
    let view = source("orders").sort([col("price")], &[false]);
    let err = run(&Plan::new("v", view), ORDERS).expect_err("a sort needs a slice");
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

fn min_price() -> Plan {
    let view = source("orders")
        .filter(col("price").gt(param("min")))
        .select([col("id"), col("price")]);
    Plan::new("v", view).with_param(ParamDef::new("min", DataType::Float64, 0.0))
}

#[test]
fn a_parameter_gives_rows_for_each_binding() {
    let five: &[Literal] = &[Literal::Int(5)];
    let twenty: &[Literal] = &[Literal::Float(20.0)];
    let got = run_bound(
        &min_price(),
        &[(ORDERS, &[])],
        &[&[(1, five, 1), (2, twenty, 1)]],
    )
    .expect("compiles");
    assert_eq!(
        got,
        rows(&[
            &["b1", "1", "10"],
            &["b1", "2", "25.5"],
            &["b1", "4", "7"],
            &["b2", "2", "25.5"],
        ])
    );
}

#[test]
fn rows_and_bindings_change_in_the_same_ticks() {
    let five: &[Literal] = &[Literal::Int(5)];
    let twenty: &[Literal] = &[Literal::Float(20.0)];
    let ticks: &[Tick<'_>] = &[
        // No binding yet, so no output.
        (ORDERS, &[]),
        // Binding 1 reads the rows of tick 1, which include the new price of order 3.
        (&[(3, Some(30.0), Some("east"), "sell", true)], &[]),
        // Order 1 goes up, binding 2 comes, and order 4 goes.
        (&[(1, Some(21.0), Some("east"), "buy", true)], &[4]),
        // Binding 1 goes.
        (&[], &[]),
    ];
    let binds: &[&[Bind<'_>]] = &[&[], &[(1, five, 1)], &[(2, twenty, 1)], &[(1, five, -1)]];
    let got = run_bound(&min_price(), &ticks[..3], binds).expect("compiles");
    assert_eq!(
        got,
        rows(&[
            &["b1", "1", "21"],
            &["b1", "2", "25.5"],
            &["b1", "3", "30"],
            &["b2", "1", "21"],
            &["b2", "2", "25.5"],
            &["b2", "3", "30"],
        ])
    );
    let got = run_bound(&min_price(), ticks, binds).expect("compiles");
    assert_eq!(
        got,
        rows(&[&["b2", "1", "21"], &["b2", "2", "25.5"], &["b2", "3", "30"]])
    );
}

#[test]
fn a_group_by_after_a_parameter_groups_each_binding_alone() {
    let side: &[Literal] = &[Literal::String("sell".into())];
    let buy: &[Literal] = &[Literal::String("buy".into())];
    let view = source("orders")
        .filter(col("side").eq(param("side")))
        .group_by([col("region")])
        .agg([len().alias("n")])
        .filter(col("n").gt(lit(0)));
    let plan = Plan::new("v", view).with_param(ParamDef::new(
        "side",
        DataType::Enum(vec!["buy".into(), "sell".into()]),
        "buy",
    ));
    let got =
        run_bound(&plan, &[(ORDERS, &[])], &[&[(7, side, 1), (8, buy, 1)]]).expect("compiles");
    assert_eq!(
        got,
        rows(&[
            &["b7", "east", "1"],
            &["b7", "west", "1"],
            &["b8", "east", "1"],
            &["b8", "null", "1"],
        ])
    );
}

#[test]
fn a_parameter_after_a_group_by_meets_only_the_binding_of_each_row() {
    let view = source("orders")
        .filter(col("price").gt_eq(param("min")))
        .group_by([col("side")])
        .agg([len().alias("n")])
        .filter(col("n").gt_eq(param("at_least")));
    let plan = Plan::new("v", view)
        .with_param(ParamDef::new("min", DataType::Float64, 0.0))
        .with_param(ParamDef::new("at_least", DataType::Int64, 1));
    let all: &[Literal] = &[Literal::Int(0), Literal::Int(2)];
    let some: &[Literal] = &[Literal::Int(8), Literal::Int(1)];
    let got =
        run_bound(&plan, &[(ORDERS, &[])], &[&[(1, all, 1), (2, some, 1)]]).expect("compiles");
    // Binding 1: buy has orders 1 and 4, sell has order 2 only. Binding 2: orders 1 and 2.
    assert_eq!(
        got,
        rows(&[
            &["b1", "buy", "2"],
            &["b2", "buy", "1"],
            &["b2", "sell", "1"]
        ])
    );
}

fn top_prices(len: impl Into<crate::plan::Expr>) -> Table {
    source("orders").sort([col("price")], &[true]).slice(0, len)
}

#[test]
fn a_page_has_the_top_rows_in_order() {
    let got = run_page(&Plan::new("v", top_prices(3)), &[(ORDERS, &[])]).expect("compiles");
    assert_eq!(
        got,
        rows(&[
            &["3", "null", "east", "sell", "true"],
            &["2", "25.5", "west", "sell", "false"],
            &["1", "10", "east", "buy", "true"],
        ]),
        "nulls come first, as in Polars"
    );
}

#[test]
fn a_page_follows_changes_and_shows_only_its_columns() {
    let view = source("orders")
        .filter(col("open"))
        .select([col("id"), col("price"), col("region")])
        .sort_by([SortKey::new(col("price")).descending().nulls_last()])
        .slice(1, 2);
    let ticks: &[Tick<'_>] = &[
        // The open orders by price are 1 (10), 4 (7), and 3 (null). The page skips one row.
        (ORDERS, &[]),
        // Order 2 opens at the top, and pushes order 3 out of the page.
        (&[(2, Some(25.5), Some("west"), "sell", true)], &[]),
        // Order 2 goes, and order 4 drops to 1. Nulls are last, so order 3 stays last.
        (&[(4, Some(1.0), None, "buy", true)], &[2]),
    ];
    let plan = Plan::new("v", view);
    let got = run_page(&plan, &ticks[..1]).expect("compiles");
    assert_eq!(got, rows(&[&["4", "7", "null"], &["3", "null", "east"]]));
    let got = run_page(&plan, &ticks[..2]).expect("compiles");
    assert_eq!(got, rows(&[&["1", "10", "east"], &["4", "7", "null"]]));
    let got = run_page(&plan, ticks).expect("compiles");
    assert_eq!(got, rows(&[&["4", "1", "null"], &["3", "null", "east"]]));
}

#[test]
fn each_binding_has_its_own_page() {
    let view = source("orders")
        .filter(col("price").is_not_null())
        .sort([col("price")], &[true])
        .slice(0, param("n"));
    let plan = Plan::new("v", view).with_param(ParamDef::new("n", DataType::Int64, 1));
    let one: &[Literal] = &[Literal::Int(1)];
    let two: &[Literal] = &[Literal::Int(2)];
    let got = run_keyed(&plan, &[(ORDERS, &[])], &[&[(5, one, 1), (6, two, 1)]]).expect("compiles");
    let ids: Vec<(&str, &str)> = got.iter().map(|r| (r[0].as_str(), r[1].as_str())).collect();
    assert_eq!(ids, [("b5", "2"), ("b6", "2"), ("b6", "1")]);
}

#[test]
fn a_page_of_groups() {
    let view = source("orders")
        .group_by([col("region")])
        .agg([len().alias("n")])
        .sort_by([SortKey::new(col("n")).descending()])
        .slice(0, 1);
    let got = run_page(&Plan::new("v", view), &[(ORDERS, &[])]).expect("compiles");
    assert_eq!(got, rows(&[&["east", "2"]]));
}

/// Returns 40 orders, spread over the partitions of the feed.
fn many_orders(price_shift: f64) -> Vec<Order> {
    const REGIONS: [Option<&str>; 3] = [Some("east"), Some("west"), None];
    (1..=40)
        .map(|id: i64| {
            let n = usize::try_from(id).expect("small");
            let price = (id % 7 != 0)
                .then(|| f64::from(u32::try_from((id * 13) % 50).expect("small")) + price_shift);
            (
                id,
                price,
                REGIONS[n % 3],
                if id % 2 == 0 { "buy" } else { "sell" },
                id % 5 != 0,
            )
        })
        .collect()
}

#[test]
fn many_workers_give_the_rows_of_one() {
    let first = many_orders(0.0);
    let changed: Vec<Order> = many_orders(0.5)
        .into_iter()
        .filter(|o| o.0 % 3 == 0)
        .collect();
    let ticks: &[Tick<'_>] = &[(&first, &[]), (&changed, &[4, 8, 15]), (&first[..5], &[22])];
    let five: &[Literal] = &[Literal::Int(5)];
    let twenty: &[Literal] = &[Literal::Float(20.0)];
    let binds: &[&[Bind<'_>]] = &[&[(1, five, 1)], &[(2, twenty, 1)], &[(1, five, -1)]];
    let n_binds: &[&[Bind<'_>]] = &[
        &[(1, &[Literal::Int(3)], 1)],
        &[(2, &[Literal::Int(1)], 1)],
        &[(1, &[Literal::Int(3)], -1), (3, &[Literal::Int(7)], 1)],
    ];
    let paged = |len| {
        Plan::new(
            "v",
            source("orders")
                .filter(col("open"))
                .select([col("id"), col("price"), col("region")])
                .sort_by([SortKey::new(col("price")).descending().nulls_last()])
                .slice(2, len),
        )
    };
    let groups = Plan::new(
        "v",
        source("orders")
            .group_by([col("region")])
            .agg([len().alias("n"), col("price").sum().alias("total")])
            .sort_by([SortKey::new(col("total")).descending()])
            .slice(0, 2),
    );
    let regions: &[RegionTick<'_>] =
        &[REGION_ROWS, &[("east", Some(("cy", 4)))], &[("west", None)]];
    let joined = Plan::new(
        "v",
        source("orders")
            .join(source("regions"), "region", JoinHow::Left)
            .select([col("id"), col("manager"), col("floor")]),
    );
    let cases: Vec<(&str, Plan, &[&[Bind<'_>]])> = vec![
        ("left join", joined, &[]),
        ("group by", Plan::new("v", by_region()), &[]),
        ("page", paged(lit(4)), &[]),
        ("page of groups", groups, &[]),
        ("parameter", min_price(), binds),
        (
            "page for each binding",
            paged(param("n")).with_param(ParamDef::new("n", DataType::Int64, 1)),
            n_binds,
        ),
    ];
    for (name, plan, binds) in cases {
        let one = run_on(1, &plan, ticks, binds, regions).expect("compiles");
        assert!(!one.is_empty(), "{name} has rows");
        for workers in [2, 3] {
            let many = run_on(workers, &plan, ticks, binds, regions).expect("compiles");
            assert_eq!(many, one, "{name} on {workers} workers");
        }
    }
}

/// Runs `plan` over the orders of `ticks` and the region changes `regions`, in order.
fn run_join(plan: &Plan, ticks: &[Tick<'_>], regions: &[RegionTick<'_>]) -> Vec<Vec<String>> {
    let mut rows = run_on(1, plan, ticks, &[], regions).expect("compiles");
    rows.sort();
    rows
}

#[test]
fn a_join_adds_the_columns_of_the_right_row() {
    let inner = Plan::new(
        "v",
        source("orders")
            .join(source("regions"), "region", JoinHow::Inner)
            .filter(col("floor").gt(lit(2)))
            .select([col("id"), col("region"), col("manager"), col("floor")]),
    );
    let got = run_join(&inner, &[(ORDERS, &[])], &[REGION_ROWS]);
    assert_eq!(
        got,
        rows(&[
            &["1", "east", "ann", "3"],
            &["2", "west", "bob", "5"],
            &["3", "east", "ann", "3"],
        ])
    );
    let left = Plan::new(
        "v",
        source("orders")
            .join(source("regions"), "region", JoinHow::Left)
            .select([col("id"), col("manager")]),
    );
    let got = run_join(&left, &[(ORDERS, &[])], &[REGION_ROWS]);
    assert_eq!(
        got,
        rows(&[&["1", "ann"], &["2", "bob"], &["3", "ann"], &["4", "null"]])
    );
}

#[test]
fn a_join_follows_changes_on_both_sides() {
    let left = Plan::new(
        "v",
        source("orders")
            .join(source("regions"), "region", JoinHow::Left)
            .select([col("id"), col("manager"), col("floor")]),
    );
    let ticks: &[Tick<'_>] = &[
        (ORDERS, &[]),
        // Order 4 moves to the west, and the east gets a new manager.
        (&[(4, Some(7.0), Some("west"), "buy", true)], &[]),
        // The west goes, and order 1 goes.
        (&[], &[1]),
    ];
    let regions: &[RegionTick<'_>] =
        &[REGION_ROWS, &[("east", Some(("cy", 4)))], &[("west", None)]];
    assert_eq!(
        run_join(&left, &ticks[..2], &regions[..2]),
        rows(&[
            &["1", "cy", "4"],
            &["2", "bob", "5"],
            &["3", "cy", "4"],
            &["4", "bob", "5"],
        ])
    );
    assert_eq!(
        run_join(&left, ticks, regions),
        rows(&[
            &["2", "null", "null"],
            &["3", "cy", "4"],
            &["4", "null", "null"]
        ])
    );
}
