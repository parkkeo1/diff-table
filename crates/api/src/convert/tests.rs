use buffa::Message;
use diff_table_plan::{col, lit, source};
use proptest::collection::vec;
use proptest::option;
use proptest::prelude::*;
use proptest::sample::select;

use super::*;

fn name() -> impl Strategy<Value = String> {
    "[a-z]{1,6}"
}

fn time_unit() -> impl Strategy<Value = TimeUnit> {
    select(vec![
        TimeUnit::Milliseconds,
        TimeUnit::Microseconds,
        TimeUnit::Nanoseconds,
    ])
}

fn dtype() -> impl Strategy<Value = DataType> {
    let leaf = prop_oneof![
        select(vec![
            DataType::Null,
            DataType::Boolean,
            DataType::Int32,
            DataType::Int64,
            DataType::Float32,
            DataType::Float64,
            DataType::String,
            DataType::Date,
        ]),
        vec(name(), 0..3).prop_map(DataType::Enum),
        time_unit().prop_map(DataType::Time),
        (time_unit(), option::of(name()))
            .prop_map(|(unit, time_zone)| DataType::Datetime { unit, time_zone }),
    ];
    leaf.prop_recursive(3, 8, 1, |inner| {
        prop_oneof![
            inner.clone().prop_map(|t| DataType::List(Box::new(t))),
            inner.prop_map(|t| DataType::Map(Box::new(t))),
        ]
    })
}

fn literal() -> impl Strategy<Value = Literal> {
    prop_oneof![
        Just(Literal::Null),
        any::<bool>().prop_map(Literal::Boolean),
        any::<i64>().prop_map(Literal::Int),
        // NaN is not equal to itself, so the test could not compare it.
        any::<f64>()
            .prop_filter("a number", |f| !f.is_nan())
            .prop_map(Literal::Float),
        name().prop_map(Literal::String),
    ]
}

fn binary_op() -> impl Strategy<Value = BinaryOp> {
    use BinaryOp::*;
    select(vec![
        Add, Sub, Mul, TrueDiv, FloorDiv, Mod, Eq, NotEq, Lt, LtEq, Gt, GtEq, And, Or,
    ])
}

fn dt_part() -> impl Strategy<Value = DtPart> {
    use DtPart::*;
    select(vec![Year, Month, Day, Hour, Minute, Second, Weekday, Date])
}

fn agg_fn() -> impl Strategy<Value = AggFn> {
    use AggFn::*;
    select(vec![Sum, Mean, Min, Max, First, Last, Count])
}

fn expr() -> impl Strategy<Value = Expr> {
    let leaf = prop_oneof![
        name().prop_map(Expr::Col),
        literal().prop_map(Expr::Lit),
        name().prop_map(Expr::Param),
        Just(Expr::Len),
    ];
    leaf.prop_recursive(4, 32, 3, |e| {
        let b = |e: Expr| Box::new(e);
        prop_oneof![
            (e.clone(), name()).prop_map(move |(x, name)| Expr::Alias { expr: b(x), name }),
            (e.clone(), binary_op(), e.clone()).prop_map(move |(l, op, r)| Expr::Binary {
                left: b(l),
                op,
                right: b(r),
            }),
            e.clone().prop_map(move |x| Expr::Not(b(x))),
            e.clone().prop_map(move |x| Expr::Neg(b(x))),
            e.clone().prop_map(move |x| Expr::IsNull(b(x))),
            e.clone().prop_map(move |x| Expr::IsNotNull(b(x))),
            (e.clone(), e.clone()).prop_map(move |(x, v)| Expr::FillNull {
                expr: b(x),
                value: b(v),
            }),
            (e.clone(), e.clone(), e.clone()).prop_map(move |(p, t, o)| Expr::When {
                predicate: b(p),
                then: b(t),
                otherwise: b(o),
            }),
            (e.clone(), dtype()).prop_map(move |(x, dtype)| Expr::Cast { expr: b(x), dtype }),
            (e.clone(), dt_part()).prop_map(move |(x, part)| Expr::Dt { expr: b(x), part }),
            (agg_fn(), e).prop_map(move |(func, x)| Expr::Agg { func, expr: b(x) }),
        ]
    })
}

fn sort_key() -> impl Strategy<Value = SortKey> {
    (expr(), any::<bool>(), any::<bool>()).prop_map(|(expr, descending, nulls_last)| SortKey {
        expr,
        descending,
        nulls_last,
    })
}

fn table() -> impl Strategy<Value = Table> {
    let leaf = name().prop_map(|name| Table::Source { name });
    leaf.prop_recursive(4, 16, 2, |t| {
        let b = |t: Table| Box::new(t);
        prop_oneof![
            (t.clone(), expr()).prop_map(move |(input, predicate)| Table::Filter {
                input: b(input),
                predicate,
            }),
            (t.clone(), vec(expr(), 0..3)).prop_map(move |(input, exprs)| Table::Select {
                input: b(input),
                exprs,
            }),
            (t.clone(), vec(expr(), 0..3)).prop_map(move |(input, exprs)| Table::WithColumns {
                input: b(input),
                exprs,
            }),
            (t.clone(), vec(name(), 0..3)).prop_map(move |(input, columns)| Table::Drop {
                input: b(input),
                columns,
            }),
            (t.clone(), vec((name(), name()), 0..3)).prop_map(move |(input, mapping)| {
                Table::Rename {
                    input: b(input),
                    mapping,
                }
            }),
            (t.clone(), vec(expr(), 0..3), vec(expr(), 0..3)).prop_map(
                move |(input, keys, aggs)| Table::GroupBy {
                    input: b(input),
                    keys,
                    aggs,
                }
            ),
            (t.clone(), vec(sort_key(), 0..3)).prop_map(move |(input, by)| Table::Sort {
                input: b(input),
                by,
            }),
            (t.clone(), expr(), expr()).prop_map(move |(input, offset, len)| Table::Slice {
                input: b(input),
                offset,
                len,
            }),
            (
                t.clone(),
                t,
                name(),
                select(vec![JoinHow::Inner, JoinHow::Left])
            )
                .prop_map(move |(input, right, on, how)| Table::Join {
                    input: b(input),
                    right: b(right),
                    on,
                    how,
                }),
        ]
    })
}

fn plan() -> impl Strategy<Value = Plan> {
    let param = (name(), dtype(), literal()).prop_map(|(name, dtype, default)| ParamDef {
        name,
        dtype,
        default,
    });
    (name(), vec(param, 0..3), table()).prop_map(|(name, params, root)| Plan { name, params, root })
}

proptest! {
    /// Every plan goes to protobuf bytes and comes back the same. So the messages express the
    /// whole IR, and a new variant of the IR needs a new message before this test passes.
    #[test]
    fn plans_round_trip_through_protobuf(plan in plan()) {
        let bytes = pb::Plan::from(plan.clone()).encode_to_vec();
        let message = pb::Plan::decode_from_slice(&bytes).expect("the bytes decode");
        prop_assert_eq!(Plan::try_from(message).expect("the message converts"), plan);
    }

    #[test]
    fn fields_round_trip_through_protobuf(name in name(), dtype in dtype(), nullable: bool) {
        let field = Field::new(name, dtype, nullable);
        let bytes = pb::Field::from(field.clone()).encode_to_vec();
        let message = pb::Field::decode_from_slice(&bytes).expect("the bytes decode");
        prop_assert_eq!(Field::try_from(message).expect("the message converts"), field);
    }
}

#[test]
fn a_missing_input_names_its_field() {
    let mut message = pb::Plan::from(Plan::new("p", source("orders").filter(col("a").gt(lit(1)))));
    let Some(pb::table::Kind::Filter(filter)) =
        &mut message.root.as_option_mut().expect("a root").kind
    else {
        panic!("a filter");
    };
    filter.input = MessageField::none();
    assert_eq!(
        Plan::try_from(message),
        Err(ConvertError::Missing {
            field: "Filter.input"
        })
    );
}

#[test]
fn an_unknown_enum_value_fails() {
    let dtype = pb::DataType {
        kind: Some(pb::data_type::Kind::Primitive(EnumValue::Unknown(99))),
        ..Default::default()
    };
    assert_eq!(
        DataType::try_from(dtype),
        Err(ConvertError::Unknown {
            field: "DataType.primitive",
            value: 99
        })
    );
    let unspecified = pb::DataType {
        kind: Some(pb::data_type::Kind::Primitive(EnumValue::Known(
            pb::Primitive::PRIMITIVE_UNSPECIFIED,
        ))),
        ..Default::default()
    };
    assert!(matches!(
        DataType::try_from(unspecified),
        Err(ConvertError::Missing { .. })
    ));
}
