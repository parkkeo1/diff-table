//! Conversions between the plan IR and its protobuf messages.
//!
//! Each IR type converts to its message with [`From`], which cannot fail. A message converts
//! back with [`TryFrom`], which fails if the message lacks a field that the IR needs, or if an
//! enum field holds a value that this build does not know.

use crate::data::{DataType, Field, TimeUnit};
use crate::plan::{
    AggFn, BinaryOp, DtPart, Expr, JoinHow, Literal, ParamDef, Plan, SortKey, Table,
};
use buffa::{EnumValue, Enumeration, Inline, MessageField};

use crate::protocol::proto::diff_table::v1 as pb;

/// Why a message does not convert to the plan IR.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ConvertError {
    /// A field that the IR needs has no value.
    #[error("the field {field} has no value")]
    Missing {
        /// The message and the field, such as `Filter.input`.
        field: &'static str,
    },
    /// An enum field has a value that is not a known variant.
    #[error("the field {field} has the unknown value {value}")]
    Unknown {
        /// The message and the field, such as `Join.how`.
        field: &'static str,
        /// The value on the wire.
        value: i32,
    },
}

type Result<T> = std::result::Result<T, ConvertError>;

/// A message field, in the form that the generated code uses.
type Msg<T> = MessageField<T, Inline<T>>;

/// Returns the message of a field that must have one.
fn take<T: Default>(value: Msg<T>, field: &'static str) -> Result<T> {
    value.into_option().ok_or(ConvertError::Missing { field })
}

/// Returns the known variant of an enum field. Each caller treats the variant with the value
/// 0, `*_UNSPECIFIED`, as a field with no value.
fn known<E: Enumeration>(value: EnumValue<E>, field: &'static str) -> Result<E> {
    match value {
        EnumValue::Known(e) => Ok(e),
        EnumValue::Unknown(value) => Err(ConvertError::Unknown { field, value }),
    }
}

fn boxed(table: Table) -> Msg<pb::Table> {
    MessageField::some(table.into())
}

fn unboxed(table: Msg<pb::Table>, field: &'static str) -> Result<Box<Table>> {
    Ok(Box::new(take(table, field)?.try_into()?))
}

fn expr(expr: Expr) -> Msg<pb::Expr> {
    MessageField::some(expr.into())
}

fn exprs(exprs: Vec<Expr>) -> Vec<pb::Expr> {
    exprs.into_iter().map(pb::Expr::from).collect()
}

fn from_expr(expr: Msg<pb::Expr>, field: &'static str) -> Result<Expr> {
    take(expr, field)?.try_into()
}

fn from_boxed(expr: Msg<pb::Expr>, field: &'static str) -> Result<Box<Expr>> {
    Ok(Box::new(from_expr(expr, field)?))
}

fn from_exprs(exprs: Vec<pb::Expr>) -> Result<Vec<Expr>> {
    exprs.into_iter().map(Expr::try_from).collect()
}

impl From<Plan> for pb::Plan {
    fn from(plan: Plan) -> Self {
        Self {
            name: plan.name,
            params: plan.params.into_iter().map(pb::ParamDef::from).collect(),
            root: boxed(plan.root),
            ..Default::default()
        }
    }
}

impl TryFrom<pb::Plan> for Plan {
    type Error = ConvertError;

    fn try_from(plan: pb::Plan) -> Result<Self> {
        Ok(Self {
            name: plan.name,
            params: plan
                .params
                .into_iter()
                .map(ParamDef::try_from)
                .collect::<Result<_>>()?,
            root: take(plan.root, "Plan.root")?.try_into()?,
        })
    }
}

impl From<ParamDef> for pb::ParamDef {
    fn from(param: ParamDef) -> Self {
        Self {
            name: param.name,
            dtype: MessageField::some(param.dtype.into()),
            default: MessageField::some(param.default.into()),
            ..Default::default()
        }
    }
}

impl TryFrom<pb::ParamDef> for ParamDef {
    type Error = ConvertError;

    fn try_from(param: pb::ParamDef) -> Result<Self> {
        Ok(Self {
            name: param.name,
            dtype: take(param.dtype, "ParamDef.dtype")?.try_into()?,
            default: param.default.into_option().unwrap_or_default().into(),
        })
    }
}

impl From<Table> for pb::Table {
    fn from(table: Table) -> Self {
        use pb::table::Kind;
        let kind = match table {
            Table::Source { name } => Kind::Source(Box::new(pb::Source {
                name,
                ..Default::default()
            })),
            Table::Filter { input, predicate } => Kind::Filter(Box::new(pb::Filter {
                input: boxed(*input),
                predicate: expr(predicate),
                ..Default::default()
            })),
            Table::Select { input, exprs: e } => Kind::Select(Box::new(pb::Select {
                input: boxed(*input),
                exprs: exprs(e),
                ..Default::default()
            })),
            Table::WithColumns { input, exprs: e } => {
                Kind::WithColumns(Box::new(pb::WithColumns {
                    input: boxed(*input),
                    exprs: exprs(e),
                    ..Default::default()
                }))
            }
            Table::Drop { input, columns } => Kind::Drop(Box::new(pb::Drop {
                input: boxed(*input),
                columns,
                ..Default::default()
            })),
            Table::Rename { input, mapping } => Kind::Rename(Box::new(pb::Rename {
                input: boxed(*input),
                mapping: mapping
                    .into_iter()
                    .map(|(from, to)| pb::Renamed {
                        from,
                        to,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            })),
            Table::GroupBy { input, keys, aggs } => Kind::GroupBy(Box::new(pb::GroupBy {
                input: boxed(*input),
                keys: exprs(keys),
                aggs: exprs(aggs),
                ..Default::default()
            })),
            Table::Sort { input, by } => Kind::Sort(Box::new(pb::Sort {
                input: boxed(*input),
                by: by.into_iter().map(pb::SortKey::from).collect(),
                ..Default::default()
            })),
            Table::Slice { input, offset, len } => Kind::Slice(Box::new(pb::Slice {
                input: boxed(*input),
                offset: expr(offset),
                len: expr(len),
                ..Default::default()
            })),
            Table::Join {
                input,
                right,
                on,
                how,
            } => Kind::Join(Box::new(pb::Join {
                input: boxed(*input),
                right: boxed(*right),
                on,
                how: EnumValue::Known(match how {
                    JoinHow::Inner => pb::JoinHow::JOIN_HOW_INNER,
                    JoinHow::Left => pb::JoinHow::JOIN_HOW_LEFT,
                }),
                ..Default::default()
            })),
        };
        Self {
            kind: Some(kind),
            ..Default::default()
        }
    }
}

impl TryFrom<pb::Table> for Table {
    type Error = ConvertError;

    fn try_from(table: pb::Table) -> Result<Self> {
        use pb::table::Kind;
        let kind = table.kind.ok_or(ConvertError::Missing {
            field: "Table.kind",
        })?;
        Ok(match kind {
            Kind::Source(t) => Self::Source { name: t.name },
            Kind::Filter(t) => Self::Filter {
                input: unboxed(t.input, "Filter.input")?,
                predicate: from_expr(t.predicate, "Filter.predicate")?,
            },
            Kind::Select(t) => Self::Select {
                input: unboxed(t.input, "Select.input")?,
                exprs: from_exprs(t.exprs)?,
            },
            Kind::WithColumns(t) => Self::WithColumns {
                input: unboxed(t.input, "WithColumns.input")?,
                exprs: from_exprs(t.exprs)?,
            },
            Kind::Drop(t) => Self::Drop {
                input: unboxed(t.input, "Drop.input")?,
                columns: t.columns,
            },
            Kind::Rename(t) => Self::Rename {
                input: unboxed(t.input, "Rename.input")?,
                mapping: t.mapping.into_iter().map(|r| (r.from, r.to)).collect(),
            },
            Kind::GroupBy(t) => Self::GroupBy {
                input: unboxed(t.input, "GroupBy.input")?,
                keys: from_exprs(t.keys)?,
                aggs: from_exprs(t.aggs)?,
            },
            Kind::Sort(t) => Self::Sort {
                input: unboxed(t.input, "Sort.input")?,
                by: t
                    .by
                    .into_iter()
                    .map(SortKey::try_from)
                    .collect::<Result<_>>()?,
            },
            Kind::Slice(t) => Self::Slice {
                input: unboxed(t.input, "Slice.input")?,
                offset: from_expr(t.offset, "Slice.offset")?,
                len: from_expr(t.len, "Slice.len")?,
            },
            Kind::Join(t) => Self::Join {
                input: unboxed(t.input, "Join.input")?,
                right: unboxed(t.right, "Join.right")?,
                on: t.on,
                how: match known(t.how, "Join.how")? {
                    pb::JoinHow::JOIN_HOW_INNER => JoinHow::Inner,
                    pb::JoinHow::JOIN_HOW_LEFT => JoinHow::Left,
                    pb::JoinHow::JOIN_HOW_UNSPECIFIED => {
                        return Err(ConvertError::Missing { field: "Join.how" });
                    }
                },
            },
        })
    }
}

impl From<SortKey> for pb::SortKey {
    fn from(key: SortKey) -> Self {
        Self {
            expr: expr(key.expr),
            descending: key.descending,
            nulls_last: key.nulls_last,
            ..Default::default()
        }
    }
}

impl TryFrom<pb::SortKey> for SortKey {
    type Error = ConvertError;

    fn try_from(key: pb::SortKey) -> Result<Self> {
        Ok(Self {
            expr: from_expr(key.expr, "SortKey.expr")?,
            descending: key.descending,
            nulls_last: key.nulls_last,
        })
    }
}

impl From<Expr> for pb::Expr {
    fn from(e: Expr) -> Self {
        use pb::expr::Kind;
        let kind = match e {
            Expr::Col(name) => Kind::Col(name),
            Expr::Lit(value) => Kind::Lit(Box::new(value.into())),
            Expr::Param(name) => Kind::Param(name),
            Expr::Len => Kind::Len(Box::default()),
            Expr::Alias { expr: e, name } => Kind::Alias(Box::new(pb::Alias {
                expr: expr(*e),
                name,
                ..Default::default()
            })),
            Expr::Binary { left, op, right } => Kind::Binary(Box::new(pb::Binary {
                left: expr(*left),
                op: EnumValue::Known(binary_op(op)),
                right: expr(*right),
                ..Default::default()
            })),
            Expr::Not(e) => Kind::Not(Box::new((*e).into())),
            Expr::Neg(e) => Kind::Neg(Box::new((*e).into())),
            Expr::IsNull(e) => Kind::IsNull(Box::new((*e).into())),
            Expr::IsNotNull(e) => Kind::IsNotNull(Box::new((*e).into())),
            Expr::FillNull { expr: e, value } => Kind::FillNull(Box::new(pb::FillNull {
                expr: expr(*e),
                value: expr(*value),
                ..Default::default()
            })),
            Expr::When {
                predicate,
                then,
                otherwise,
            } => Kind::When(Box::new(pb::When {
                predicate: expr(*predicate),
                then: expr(*then),
                otherwise: expr(*otherwise),
                ..Default::default()
            })),
            Expr::Cast { expr: e, dtype } => Kind::Cast(Box::new(pb::Cast {
                expr: expr(*e),
                dtype: MessageField::some(dtype.into()),
                ..Default::default()
            })),
            Expr::Dt { expr: e, part } => Kind::Dt(Box::new(pb::Dt {
                expr: expr(*e),
                part: EnumValue::Known(dt_part(part)),
                ..Default::default()
            })),
            Expr::Agg { func, expr: e } => Kind::Agg(Box::new(pb::Agg {
                func: EnumValue::Known(agg_fn(func)),
                expr: expr(*e),
                ..Default::default()
            })),
        };
        Self {
            kind: Some(kind),
            ..Default::default()
        }
    }
}

impl TryFrom<pb::Expr> for Expr {
    type Error = ConvertError;

    fn try_from(e: pb::Expr) -> Result<Self> {
        use pb::expr::Kind;
        let kind = e.kind.ok_or(ConvertError::Missing { field: "Expr.kind" })?;
        Ok(match kind {
            Kind::Col(name) => Self::Col(name),
            Kind::Lit(value) => Self::Lit((*value).into()),
            Kind::Param(name) => Self::Param(name),
            Kind::Len(_) => Self::Len,
            Kind::Alias(a) => Self::Alias {
                expr: from_boxed(a.expr, "Alias.expr")?,
                name: a.name,
            },
            Kind::Binary(b) => Self::Binary {
                left: from_boxed(b.left, "Binary.left")?,
                op: from_binary_op(known(b.op, "Binary.op")?)?,
                right: from_boxed(b.right, "Binary.right")?,
            },
            Kind::Not(e) => Self::Not(Box::new((*e).try_into()?)),
            Kind::Neg(e) => Self::Neg(Box::new((*e).try_into()?)),
            Kind::IsNull(e) => Self::IsNull(Box::new((*e).try_into()?)),
            Kind::IsNotNull(e) => Self::IsNotNull(Box::new((*e).try_into()?)),
            Kind::FillNull(f) => Self::FillNull {
                expr: from_boxed(f.expr, "FillNull.expr")?,
                value: from_boxed(f.value, "FillNull.value")?,
            },
            Kind::When(w) => Self::When {
                predicate: from_boxed(w.predicate, "When.predicate")?,
                then: from_boxed(w.then, "When.then")?,
                otherwise: from_boxed(w.otherwise, "When.otherwise")?,
            },
            Kind::Cast(c) => Self::Cast {
                expr: from_boxed(c.expr, "Cast.expr")?,
                dtype: take(c.dtype, "Cast.dtype")?.try_into()?,
            },
            Kind::Dt(d) => Self::Dt {
                expr: from_boxed(d.expr, "Dt.expr")?,
                part: from_dt_part(known(d.part, "Dt.part")?)?,
            },
            Kind::Agg(a) => Self::Agg {
                func: from_agg_fn(known(a.func, "Agg.func")?)?,
                expr: from_boxed(a.expr, "Agg.expr")?,
            },
        })
    }
}

fn binary_op(op: BinaryOp) -> pb::BinaryOp {
    use pb::BinaryOp as P;
    match op {
        BinaryOp::Add => P::BINARY_OP_ADD,
        BinaryOp::Sub => P::BINARY_OP_SUB,
        BinaryOp::Mul => P::BINARY_OP_MUL,
        BinaryOp::TrueDiv => P::BINARY_OP_TRUE_DIV,
        BinaryOp::FloorDiv => P::BINARY_OP_FLOOR_DIV,
        BinaryOp::Mod => P::BINARY_OP_MOD,
        BinaryOp::Eq => P::BINARY_OP_EQ,
        BinaryOp::NotEq => P::BINARY_OP_NOT_EQ,
        BinaryOp::Lt => P::BINARY_OP_LT,
        BinaryOp::LtEq => P::BINARY_OP_LT_EQ,
        BinaryOp::Gt => P::BINARY_OP_GT,
        BinaryOp::GtEq => P::BINARY_OP_GT_EQ,
        BinaryOp::And => P::BINARY_OP_AND,
        BinaryOp::Or => P::BINARY_OP_OR,
    }
}

fn from_binary_op(op: pb::BinaryOp) -> Result<BinaryOp> {
    use pb::BinaryOp as P;
    Ok(match op {
        P::BINARY_OP_ADD => BinaryOp::Add,
        P::BINARY_OP_SUB => BinaryOp::Sub,
        P::BINARY_OP_MUL => BinaryOp::Mul,
        P::BINARY_OP_TRUE_DIV => BinaryOp::TrueDiv,
        P::BINARY_OP_FLOOR_DIV => BinaryOp::FloorDiv,
        P::BINARY_OP_MOD => BinaryOp::Mod,
        P::BINARY_OP_EQ => BinaryOp::Eq,
        P::BINARY_OP_NOT_EQ => BinaryOp::NotEq,
        P::BINARY_OP_LT => BinaryOp::Lt,
        P::BINARY_OP_LT_EQ => BinaryOp::LtEq,
        P::BINARY_OP_GT => BinaryOp::Gt,
        P::BINARY_OP_GT_EQ => BinaryOp::GtEq,
        P::BINARY_OP_AND => BinaryOp::And,
        P::BINARY_OP_OR => BinaryOp::Or,
        P::BINARY_OP_UNSPECIFIED => return Err(ConvertError::Missing { field: "Binary.op" }),
    })
}

fn dt_part(part: DtPart) -> pb::DtPart {
    use pb::DtPart as P;
    match part {
        DtPart::Year => P::DT_PART_YEAR,
        DtPart::Month => P::DT_PART_MONTH,
        DtPart::Day => P::DT_PART_DAY,
        DtPart::Hour => P::DT_PART_HOUR,
        DtPart::Minute => P::DT_PART_MINUTE,
        DtPart::Second => P::DT_PART_SECOND,
        DtPart::Weekday => P::DT_PART_WEEKDAY,
        DtPart::Date => P::DT_PART_DATE,
    }
}

fn from_dt_part(part: pb::DtPart) -> Result<DtPart> {
    use pb::DtPart as P;
    Ok(match part {
        P::DT_PART_YEAR => DtPart::Year,
        P::DT_PART_MONTH => DtPart::Month,
        P::DT_PART_DAY => DtPart::Day,
        P::DT_PART_HOUR => DtPart::Hour,
        P::DT_PART_MINUTE => DtPart::Minute,
        P::DT_PART_SECOND => DtPart::Second,
        P::DT_PART_WEEKDAY => DtPart::Weekday,
        P::DT_PART_DATE => DtPart::Date,
        P::DT_PART_UNSPECIFIED => return Err(ConvertError::Missing { field: "Dt.part" }),
    })
}

fn agg_fn(func: AggFn) -> pb::AggFn {
    use pb::AggFn as P;
    match func {
        AggFn::Sum => P::AGG_FN_SUM,
        AggFn::Mean => P::AGG_FN_MEAN,
        AggFn::Min => P::AGG_FN_MIN,
        AggFn::Max => P::AGG_FN_MAX,
        AggFn::First => P::AGG_FN_FIRST,
        AggFn::Last => P::AGG_FN_LAST,
        AggFn::Count => P::AGG_FN_COUNT,
    }
}

fn from_agg_fn(func: pb::AggFn) -> Result<AggFn> {
    use pb::AggFn as P;
    Ok(match func {
        P::AGG_FN_SUM => AggFn::Sum,
        P::AGG_FN_MEAN => AggFn::Mean,
        P::AGG_FN_MIN => AggFn::Min,
        P::AGG_FN_MAX => AggFn::Max,
        P::AGG_FN_FIRST => AggFn::First,
        P::AGG_FN_LAST => AggFn::Last,
        P::AGG_FN_COUNT => AggFn::Count,
        P::AGG_FN_UNSPECIFIED => return Err(ConvertError::Missing { field: "Agg.func" }),
    })
}

impl From<Literal> for pb::Literal {
    fn from(value: Literal) -> Self {
        use pb::literal::Value;
        Self {
            value: match value {
                Literal::Null => None,
                Literal::Boolean(v) => Some(Value::Boolean(v)),
                Literal::Int(v) => Some(Value::Int(v)),
                Literal::Float(v) => Some(Value::Float(v)),
                Literal::String(v) => Some(Value::String(v)),
            },
            ..Default::default()
        }
    }
}

/// A literal with no value is null, so every literal message converts.
impl From<pb::Literal> for Literal {
    fn from(value: pb::Literal) -> Self {
        use pb::literal::Value;
        match value.value {
            None => Self::Null,
            Some(Value::Boolean(v)) => Self::Boolean(v),
            Some(Value::Int(v)) => Self::Int(v),
            Some(Value::Float(v)) => Self::Float(v),
            Some(Value::String(v)) => Self::String(v),
        }
    }
}

impl From<DataType> for pb::DataType {
    fn from(dtype: DataType) -> Self {
        use pb::Primitive as P;
        use pb::data_type::Kind;
        let primitive = |p: P| Kind::Primitive(EnumValue::Known(p));
        let kind = match dtype {
            DataType::Null => primitive(P::PRIMITIVE_NULL),
            DataType::Boolean => primitive(P::PRIMITIVE_BOOLEAN),
            DataType::Int32 => primitive(P::PRIMITIVE_INT32),
            DataType::Int64 => primitive(P::PRIMITIVE_INT64),
            DataType::Float32 => primitive(P::PRIMITIVE_FLOAT32),
            DataType::Float64 => primitive(P::PRIMITIVE_FLOAT64),
            DataType::String => primitive(P::PRIMITIVE_STRING),
            DataType::Date => primitive(P::PRIMITIVE_DATE),
            DataType::Enum(symbols) => Kind::Enum(Box::new(pb::EnumType {
                symbols,
                ..Default::default()
            })),
            DataType::Time(unit) => Kind::Time(EnumValue::Known(time_unit(unit))),
            DataType::Datetime { unit, time_zone } => Kind::Datetime(Box::new(pb::Datetime {
                unit: EnumValue::Known(time_unit(unit)),
                time_zone,
                ..Default::default()
            })),
            DataType::List(item) => Kind::List(Box::new((*item).into())),
            DataType::Map(value) => Kind::Map(Box::new((*value).into())),
        };
        Self {
            kind: Some(kind),
            ..Default::default()
        }
    }
}

impl TryFrom<pb::DataType> for DataType {
    type Error = ConvertError;

    fn try_from(dtype: pb::DataType) -> Result<Self> {
        use pb::Primitive as P;
        use pb::data_type::Kind;
        let kind = dtype.kind.ok_or(ConvertError::Missing {
            field: "DataType.kind",
        })?;
        Ok(match kind {
            Kind::Primitive(p) => match known(p, "DataType.primitive")? {
                P::PRIMITIVE_NULL => Self::Null,
                P::PRIMITIVE_BOOLEAN => Self::Boolean,
                P::PRIMITIVE_INT32 => Self::Int32,
                P::PRIMITIVE_INT64 => Self::Int64,
                P::PRIMITIVE_FLOAT32 => Self::Float32,
                P::PRIMITIVE_FLOAT64 => Self::Float64,
                P::PRIMITIVE_STRING => Self::String,
                P::PRIMITIVE_DATE => Self::Date,
                P::PRIMITIVE_UNSPECIFIED => {
                    return Err(ConvertError::Missing {
                        field: "DataType.primitive",
                    });
                }
            },
            Kind::Enum(e) => Self::Enum(e.symbols),
            Kind::Time(unit) => Self::Time(from_time_unit(known(unit, "DataType.time")?)?),
            Kind::Datetime(d) => Self::Datetime {
                unit: from_time_unit(known(d.unit, "Datetime.unit")?)?,
                time_zone: d.time_zone,
            },
            Kind::List(item) => Self::List(Box::new((*item).try_into()?)),
            Kind::Map(value) => Self::Map(Box::new((*value).try_into()?)),
        })
    }
}

fn time_unit(unit: TimeUnit) -> pb::TimeUnit {
    match unit {
        TimeUnit::Milliseconds => pb::TimeUnit::TIME_UNIT_MILLISECONDS,
        TimeUnit::Microseconds => pb::TimeUnit::TIME_UNIT_MICROSECONDS,
        TimeUnit::Nanoseconds => pb::TimeUnit::TIME_UNIT_NANOSECONDS,
    }
}

fn from_time_unit(unit: pb::TimeUnit) -> Result<TimeUnit> {
    Ok(match unit {
        pb::TimeUnit::TIME_UNIT_MILLISECONDS => TimeUnit::Milliseconds,
        pb::TimeUnit::TIME_UNIT_MICROSECONDS => TimeUnit::Microseconds,
        pb::TimeUnit::TIME_UNIT_NANOSECONDS => TimeUnit::Nanoseconds,
        pb::TimeUnit::TIME_UNIT_UNSPECIFIED => {
            return Err(ConvertError::Missing { field: "TimeUnit" });
        }
    })
}

impl From<Field> for pb::Field {
    fn from(field: Field) -> Self {
        Self {
            name: field.name,
            dtype: MessageField::some(field.dtype.into()),
            nullable: field.nullable,
            ..Default::default()
        }
    }
}

impl TryFrom<pb::Field> for Field {
    type Error = ConvertError;

    fn try_from(field: pb::Field) -> Result<Self> {
        Ok(Self::new(
            field.name,
            take(field.dtype, "Field.dtype")?.try_into()?,
            field.nullable,
        ))
    }
}

#[cfg(test)]
mod tests;
