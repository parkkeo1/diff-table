use diff_table_data::{DataType, Field, TimeUnit};

use super::*;

fn flow() -> DataType {
    DataType::Enum(vec!["IN".into(), "OUT".into()])
}

/// The fields of the `events` source.
fn events_fields() -> Vec<Field> {
    vec![
        Field::new("id", DataType::String, false),
        Field::new(
            "event_time",
            DataType::Datetime {
                unit: TimeUnit::Microseconds,
                time_zone: Some("UTC".into()),
            },
            false,
        ),
        Field::new("event_date", DataType::Date, true),
        Field::new("flow", flow(), false),
        Field::new("category", DataType::String, false),
        Field::new("region", DataType::String, true),
        Field::new("m.value", DataType::Float64, true),
        Field::new("m.size", DataType::Float64, false),
        Field::new("m.count", DataType::Int32, false),
        Field::new(
            "samples",
            DataType::List(Box::new(DataType::Float64)),
            false,
        ),
    ]
}

fn catalog() -> Catalog {
    let mut c = Catalog::new();
    c.add("events", events_fields());
    c
}

fn view(root: Table) -> Plan {
    Plan::new("v", root)
        .with_param(ParamDef::new("min_size", DataType::Float64, 0.0))
        .with_param(ParamDef::new("page.offset", DataType::Int64, 0))
        .with_param(ParamDef::new("page.limit", DataType::Int64, 50))
        .with_param(ParamDef::new("flow", flow(), "IN"))
}

/// A view with each kind of table: a filter, new columns, a group, a sort, and a slice.
fn top_categories() -> Table {
    source("events")
        .filter(col("m.size").gt_eq(param("min_size")))
        .with_columns([(col("m.value") * col("m.size")).alias("amount")])
        .group_by([col("category")])
        .agg([
            len().alias("n"),
            col("amount").sum(),
            col("event_time").max().alias("last"),
        ])
        .sort([col("amount")], &[true])
        .slice(param("page.offset"), param("page.limit"))
}

fn err(root: Table) -> PlanError {
    check(&view(root), &catalog()).expect_err("the plan is not valid")
}

/// The name, type, and nullability of each field.
fn columns(ty: &TableType) -> Vec<(&str, String, bool)> {
    ty.fields
        .iter()
        .map(|f| (f.name.as_str(), f.dtype.to_string(), f.nullable))
        .collect()
}

#[test]
fn catalogs_from_iterators_match_catalogs_from_add() {
    let collected: Catalog = [("events".to_string(), events_fields())]
        .into_iter()
        .collect();
    let mut extended = Catalog::new();
    extended.extend([("events".to_string(), events_fields())]);
    assert_eq!(collected, catalog());
    assert_eq!(extended, catalog());
    assert!(
        check(&view(top_categories()), &Catalog::new()).is_err(),
        "an empty catalog has no source"
    );
}

#[test]
fn source_fields_keep_their_logical_types() {
    let ty = check(&view(source("events")), &catalog()).expect("valid");
    assert_eq!(ty.fields, events_fields());
    assert_eq!(ty.key, Key::Source("events".into()));
    assert!(!ty.ordered);
}

#[test]
fn a_view_with_each_kind_of_table_has_the_expected_type() {
    let ty = check(&view(top_categories()), &catalog()).expect("valid");
    assert_eq!(
        columns(&ty),
        [
            ("category", "string".to_string(), false),
            ("n", "int64".to_string(), false),
            ("amount", "float64".to_string(), false),
            ("last", "datetime[us, UTC]".to_string(), false),
        ]
    );
    assert_eq!(ty.key, Key::Group(vec!["category".into()]));
    assert!(ty.ordered);
}

#[test]
fn joins_need_a_string_column_and_a_right_table_with_its_source_key() {
    let right = || source("events").select([col("m.size").alias("r_size")]);
    let ty = check(
        &view(source("events").join(right(), "region", JoinHow::Left)),
        &catalog(),
    )
    .expect("valid");
    let r = ty.field("r_size").expect("a right column");
    assert!(r.nullable, "a left join makes the right columns nullable");
    assert_eq!(ty.key, Key::Source("events".into()));

    let kind = |t: Table| err(t).kind;
    assert_eq!(
        kind(source("events").join(right(), "m.size", JoinHow::Inner)),
        ErrorKind::JoinColumn {
            column: "m.size".into(),
            dtype: DataType::Float64
        }
    );
    assert_eq!(
        kind(
            source("events").join(
                source("events")
                    .group_by([col("category")])
                    .agg([len().alias("n")]),
                "region",
                JoinHow::Inner
            )
        ),
        ErrorKind::JoinRightKey
    );
    assert_eq!(
        kind(source("events").join(source("events"), "region", JoinHow::Inner)),
        ErrorKind::DuplicateName("id".into())
    );
    assert_eq!(
        kind(source("events").join(right(), "nope", JoinHow::Inner)),
        ErrorKind::UnknownColumn("nope".into())
    );
}

#[test]
fn a_plan_displays_as_a_tree() {
    assert_eq!(
        top_categories().to_string(),
        r#"SLICE offset=param("page.offset") len=param("page.limit")
  SORT BY [col("amount") desc]
    GROUP_BY [col("category")] AGG [len().alias("n"), col("amount").sum(), col("event_time").max().alias("last")]
      WITH_COLUMNS [(col("m.value") * col("m.size")).alias("amount")]
        FILTER (col("m.size") >= param("min_size"))
          SOURCE "events"
"#
    );
    let ops = source("a")
        .drop(["x"])
        .rename([("y", "z")])
        .sort_by([SortKey::new(col("z")).nulls_last()])
        .join(source("b"), "z", JoinHow::Left);
    assert_eq!(
        ops.to_string(),
        r#"JOIN Left ON "z"
  SORT BY [col("z") nulls_last]
    RENAME [y -> z]
      DROP [x]
        SOURCE "a"
  SOURCE "b"
"#
    );
}

#[test]
fn plans_round_trip_through_postcard() {
    let plan = view(top_categories());
    let bytes = postcard::to_allocvec(&plan).expect("encodes");
    let back: Plan = postcard::from_bytes(&bytes).expect("decodes");
    assert_eq!(back, plan);
}

#[test]
fn plan_keys_leave_out_names_and_defaults() {
    let v = |name: &str, p: &str, default: f64| {
        Plan::new(name, source("events").filter(col("m.size").gt(param(p))))
            .with_param(ParamDef::new(p, DataType::Float64, default))
    };
    assert_eq!(v("a", "min", 1.0).key(), v("b", "threshold", 9.0).key());
    let mut other = v("c", "min", 1.0);
    other.params[0].dtype = DataType::Int64;
    assert_ne!(
        other.key(),
        v("a", "min", 1.0).key(),
        "the parameter types are part of the key"
    );
    let mut nullable = v("d", "min", 1.0);
    nullable.params[0].default = Literal::Null;
    assert_ne!(
        nullable.key(),
        v("a", "min", 1.0).key(),
        "a parameter that can be null changes the type of the node"
    );
    let different = Plan::new("a", source("events").filter(col("m.size").lt(param("min"))))
        .with_param(ParamDef::new("min", DataType::Float64, 1.0));
    assert_ne!(different.key(), v("a", "min", 1.0).key());
}

#[test]
fn type_rules_follow_polars() {
    let t = source("events").select([
        (col("m.count") + col("m.count")).alias("i32"),
        (col("m.count") + lit(1)).alias("i64"),
        (col("m.count") / lit(2)).alias("div"),
        col("m.count").floor_div(2).alias("floordiv"),
        col("m.value").fill_null(0.0).alias("filled"),
        when(col("flow").eq("IN"))
            .then(col("m.size"))
            .otherwise(-col("m.size"))
            .alias("signed"),
        when(col("m.size").gt(1))
            .then(col("m.value"))
            .otherwise(lit(Literal::Null))
            .alias("maybe"),
        col("event_time").dt(DtPart::Year).alias("year"),
        col("event_time").dt(DtPart::Date).alias("day"),
        col("flow").cast(DataType::String).alias("side_text"),
        col("m.size").cast(DataType::Int64).alias("size_int"),
        col("m.count").cast(DataType::Int32).alias("same_int"),
        (col("m.count") + lit(1))
            .cast(DataType::Int32)
            .alias("narrow"),
        col("event_time")
            .cast(DataType::Date)
            .cast(DataType::Datetime {
                unit: TimeUnit::Nanoseconds,
                time_zone: None,
            })
            .alias("date_ns"),
        col("event_time")
            .cast(DataType::Date)
            .cast(DataType::Datetime {
                unit: TimeUnit::Milliseconds,
                time_zone: None,
            })
            .alias("date_ms"),
        col("region").is_null().alias("no_region"),
        (!col("region").is_null() & col("m.size").gt(param("min_size"))).alias("both"),
        col("flow").eq(param("flow")).alias("picked"),
    ]);
    let ty = check(&view(t), &catalog()).expect("valid");
    let got = |n: &str| {
        let f = ty.field(n).expect("field");
        (f.dtype.to_string(), f.nullable)
    };
    assert_eq!(got("i32"), ("int32".into(), false));
    assert_eq!(got("i64"), ("int64".into(), false));
    assert_eq!(got("div"), ("float64".into(), false));
    assert_eq!(
        got("floordiv"),
        ("int64".into(), true),
        "an integer division by zero is null"
    );
    assert_eq!(
        got("filled"),
        ("float64".into(), false),
        "fill_null removes nulls"
    );
    assert_eq!(got("signed"), ("float64".into(), false));
    assert_eq!(got("maybe"), ("float64".into(), true));
    assert_eq!(got("year"), ("int32".into(), false));
    assert_eq!(got("day"), ("date".into(), false));
    assert_eq!(got("side_text"), ("string".into(), false));
    assert_eq!(
        got("size_int"),
        ("int64".into(), true),
        "a float that does not fit becomes null"
    );
    assert_eq!(got("same_int"), ("int32".into(), false));
    assert_eq!(
        got("narrow"),
        ("int32".into(), true),
        "an int64 that does not fit becomes null"
    );
    assert_eq!(
        got("date_ns"),
        ("datetime[ns]".into(), true),
        "a date after 2262 does not fit nanoseconds"
    );
    assert_eq!(
        got("date_ms"),
        ("datetime[ms]".into(), true),
        "a date is an i64 of days, so even milliseconds can overflow. Polars keeps a date \
         as an i32, so its cast to milliseconds is never null. See STATUS.md."
    );
    assert_eq!(got("no_region"), ("boolean".into(), false));
    assert_eq!(got("both"), ("boolean".into(), false));
    assert_eq!(got("picked"), ("boolean".into(), false));
}

#[test]
fn aggregations_have_the_types_of_polars() {
    let t = source("events")
        .group_by([col("flow"), col("event_date")])
        .agg([
            col("m.count").sum().alias("count"),
            col("m.count").mean().alias("avg_count"),
            col("m.value").min().alias("low"),
            col("region").count().alias("regions"),
            col("region").last().alias("region"),
            (col("m.value").sum() / len()).alias("ratio"),
            (col("m.size") * col("m.value")).sum().alias("amount"),
        ]);
    let ty = check(&view(t), &catalog()).expect("valid");
    assert_eq!(
        columns(&ty),
        [
            ("flow", "enum[IN, OUT]".to_string(), false),
            ("event_date", "date".to_string(), true),
            ("count", "int64".to_string(), false),
            ("avg_count", "float64".to_string(), false),
            ("low", "float64".to_string(), true),
            ("regions", "int64".to_string(), false),
            ("region", "string".to_string(), true),
            ("ratio", "float64".to_string(), false),
            ("amount", "float64".to_string(), false),
        ]
    );
    assert_eq!(ty.key, Key::Group(vec!["flow".into(), "event_date".into()]));
    assert!(!ty.ordered);
}

#[test]
fn with_columns_replaces_columns_and_rename_and_drop_work() {
    let t = source("events")
        .with_columns([
            col("m.size") * lit(2),
            (col("m.count") + lit(1)).alias("count_plus"),
        ])
        .rename([("m.size", "size")])
        .drop(["samples"]);
    let ty = check(&view(t), &catalog()).expect("valid");
    assert_eq!(ty.field("size").expect("field").dtype, DataType::Float64);
    assert!(ty.field("m.size").is_none() && ty.field("samples").is_none());
    assert_eq!(ty.fields.last().expect("field").name, "count_plus");
    assert_eq!(
        ty.fields.len(),
        10,
        "10 source columns, one added, one dropped"
    );

    // The mapping applies all at once, so two columns can swap their names.
    let swapped = source("events").rename([("id", "category"), ("category", "id")]);
    let ty = check(&view(swapped), &catalog()).expect("valid");
    assert_eq!(ty.field("id").expect("field").dtype, DataType::String);
    assert_eq!(ty.fields[0].name, "category");
    assert_eq!(
        err(source("events").rename([("nope", "id")])).kind,
        ErrorKind::UnknownColumn("nope".into())
    );
    assert_eq!(
        err(source("events").rename([("id", "category")])).kind,
        ErrorKind::DuplicateName("category".into())
    );
}

#[test]
fn errors_name_the_place_and_the_cause() {
    let cases: Vec<(Table, &str)> = vec![
        (
            source("events").filter(col("nope").gt(1)),
            r#"filter: unknown column "nope""#,
        ),
        (
            source("events").filter(col("m.size") + lit(1)),
            "filter: filter predicate must be boolean, not float64",
        ),
        (source("missing"), r#"source: unknown source "missing""#),
        (
            source("events").select([col("category") + lit(1)]),
            "select[0]: cannot compute string + int64",
        ),
        (
            source("events").select([col("m.size").sum()]),
            "select[0]: an aggregation can only be in group_by().agg()",
        ),
        (
            source("events")
                .group_by([col("category")])
                .agg([col("m.size")]),
            r#"group_by.aggs[0]: column "m.size" must be in an aggregation or be a group key"#,
        ),
        (
            source("events")
                .group_by([col("category")])
                .agg([col("m.size").sum().max()]),
            "group_by.aggs[0]: an aggregation cannot contain an aggregation",
        ),
        (
            source("events")
                .group_by([col("category")])
                .agg([col("category").sum()]),
            "group_by.aggs[0]: sum is not defined for string",
        ),
        (
            source("events")
                .group_by([col("category")])
                .agg([len(), len()]),
            r#"group_by.aggs[1]: two columns have the name "len""#,
        ),
        (
            source("events").group_by(Vec::new()).agg([len()]),
            "group_by: group_by needs one or more keys",
        ),
        (
            source("events").head(10),
            "slice: slice needs a sorted table",
        ),
        (
            source("events")
                .sort([col("category")], &[])
                .slice(col("m.count"), 10),
            r#"slice.offset: column "m.count" cannot be here, because only literals and parameters can"#,
        ),
        (
            source("events")
                .sort([col("category")], &[])
                .slice(0, param("min_size")),
            "slice.len: the slice len must be an integer that is not null",
        ),
        (
            source("events").sort([col("samples")], &[]),
            "sort.by[0]: cannot sort by list[float64]",
        ),
        (
            source("events").filter(col("flow").eq("HOLD")),
            r#"filter: "HOLD" is not a symbol of the enum"#,
        ),
        (
            source("events").filter(col("event_time").gt(col("event_date"))),
            "filter: cannot compare datetime[us, UTC] with date",
        ),
        (
            source("events").filter(
                col("event_time").gt(col("event_time").cast(DataType::Date).cast(
                    DataType::Datetime {
                        unit: TimeUnit::Nanoseconds,
                        time_zone: Some("UTC".into()),
                    },
                )),
            ),
            "filter: cannot compare datetime[us, UTC] with datetime[ns, UTC]",
        ),
        (
            source("events").filter(col("m.size").gt(param("max_size"))),
            r#"filter: unknown parameter "max_size""#,
        ),
        (
            source("events").select([col("category"), col("category")]),
            r#"select[1]: two columns have the name "category""#,
        ),
        (
            source("events").rename([("category", "flow")]),
            r#"rename: two columns have the name "flow""#,
        ),
        (
            source("events").select([col("category").cast(DataType::Int64)]),
            "select[0]: cannot cast string to int64",
        ),
        (
            source("events").select([col("event_date").dt(DtPart::Hour)]),
            "select[0]: dt.hour() is not defined for date",
        ),
        (
            source("events").select([col("category").fill_null(1)]),
            "select[0]: string and int64 have no common type",
        ),
        (
            source("events").select([-col("category")]),
            "select[0]: the operand of - must be a number, not string",
        ),
    ];
    for (table, message) in cases {
        assert_eq!(err(table).to_string(), message);
    }
}

#[test]
fn bad_params_are_errors() {
    let with = |p: ParamDef| check(&view(source("events")).with_param(p), &catalog());
    assert_eq!(
        with(ParamDef::new("min_size", DataType::Float64, 1.0))
            .expect_err("duplicate")
            .kind,
        ErrorKind::DuplicateParam("min_size".into())
    );
    assert_eq!(
        with(ParamDef::new("x", DataType::Int64, "text"))
            .expect_err("bad default")
            .kind,
        ErrorKind::BadDefault("x".into())
    );
    assert_eq!(
        with(ParamDef::new("s", DataType::Enum(vec!["IN".into()]), "OUT"))
            .expect_err("bad symbol")
            .kind,
        ErrorKind::BadDefault("s".into())
    );
}

#[test]
fn a_checker_gives_the_position_of_each_parameter() {
    let plan = view(source("events"));
    let catalog = catalog();
    let checker = Checker::new(&plan, &catalog).expect("valid");
    assert_eq!(checker.param_index("page.limit"), Some(2));
    assert_eq!(checker.param_index("nope"), None);
}
