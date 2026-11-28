//! The type checker. It finds the columns, the key, and the order of each table, and it rejects
//! the plans that the engine cannot run. The type rules follow the supertype rules of
//! `polars-plan`.

use std::collections::HashMap;

use crate::data::{DataType, Field};
use serde::{Deserialize, Serialize};

use crate::plan::expr::{AggFn, BinaryOp, DtPart, Expr, Literal};
use crate::plan::table::{JoinHow, ParamDef, Plan, Table};

/// The sources that views can read, with their fields.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Catalog {
    sources: HashMap<String, Vec<Field>>,
}

impl Catalog {
    /// Creates a catalog with no sources.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds the source `name` with the fields `fields`, or replaces it.
    pub fn add(&mut self, name: impl Into<String>, fields: Vec<Field>) {
        self.sources.insert(name.into(), fields);
    }

    /// Removes the source `name`, if the catalog has it.
    pub fn remove(&mut self, name: &str) {
        self.sources.remove(name);
    }

    /// Returns the fields of the source `name`.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&[Field]> {
        self.sources.get(name).map(Vec::as_slice)
    }
}

/// Creates a catalog of the sources `(name, fields)`. A later source replaces an earlier source
/// with the same name.
impl FromIterator<(String, Vec<Field>)> for Catalog {
    fn from_iter<I: IntoIterator<Item = (String, Vec<Field>)>>(iter: I) -> Self {
        Self {
            sources: iter.into_iter().collect(),
        }
    }
}

/// Adds the sources `(name, fields)`, as [`Catalog::add`] does.
impl Extend<(String, Vec<Field>)> for Catalog {
    fn extend<I: IntoIterator<Item = (String, Vec<Field>)>>(&mut self, iter: I) {
        self.sources.extend(iter);
    }
}

/// What makes a row of a table unique. Every table has a key.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Key {
    /// The key of the source with this name.
    Source(String),
    /// The values of the group keys. The names are the names of the key columns at the
    /// `group_by`.
    Group(Vec<String>),
}

/// The type of a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableType {
    /// The columns, in order.
    pub fields: Vec<Field>,
    /// What makes a row unique.
    pub key: Key,
    /// True if the rows have an order, after a `sort`. Then a `slice` can take a range of
    /// ranks.
    pub ordered: bool,
}

impl TableType {
    /// Returns the field with the name `name`.
    #[must_use]
    pub fn field(&self, name: &str) -> Option<&Field> {
        self.fields.iter().find(|f| f.name == name)
    }
}

/// Why a plan is not valid.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ErrorKind {
    /// No source has this name.
    #[error("unknown source {0:?}")]
    UnknownSource(String),
    /// No column has this name.
    #[error("unknown column {0:?}")]
    UnknownColumn(String),
    /// No parameter has this name.
    #[error("unknown parameter {0:?}")]
    UnknownParam(String),
    /// A string is not a symbol of the enum that it meets.
    #[error("{0:?} is not a symbol of the enum")]
    UnknownSymbol(String),
    /// Two output columns have this name.
    #[error("two columns have the name {0:?}")]
    DuplicateName(String),
    /// Two parameters have this name.
    #[error("two parameters have the name {0:?}")]
    DuplicateParam(String),
    /// The default value of this parameter does not fit its type.
    #[error("the default value of parameter {0:?} does not fit its type")]
    BadDefault(String),
    /// An operator does not accept these operand types.
    #[error("cannot compute {left} {op} {right}")]
    Operands {
        /// The operator.
        op: BinaryOp,
        /// The type of the left operand.
        left: DataType,
        /// The type of the right operand.
        right: DataType,
    },
    /// Values of these two types cannot be compared.
    #[error("cannot compare {left} with {right}")]
    Compare {
        /// The type of the left operand.
        left: DataType,
        /// The type of the right operand.
        right: DataType,
    },
    /// A value that must be a boolean is not a boolean.
    #[error("{what} must be boolean, not {dtype}")]
    NotBoolean {
        /// The place of the value, such as `filter predicate`.
        what: &'static str,
        /// The type of the value.
        dtype: DataType,
    },
    /// The operand of `-` is not a number.
    #[error("the operand of - must be a number, not {0}")]
    NotNumeric(DataType),
    /// Two values that must have one common type do not have one.
    #[error("{left} and {right} have no common type")]
    NoSupertype {
        /// The type of the first value.
        left: DataType,
        /// The type of the second value.
        right: DataType,
    },
    /// A value cannot be cast to this type.
    #[error("cannot cast {from} to {to}")]
    Cast {
        /// The type of the value.
        from: DataType,
        /// The type to cast to.
        to: DataType,
    },
    /// A type has no such part of a date or time.
    #[error("dt.{part}() is not defined for {dtype}")]
    DtPart {
        /// The part.
        part: DtPart,
        /// The type of the value.
        dtype: DataType,
    },
    /// An aggregation is not defined for a type.
    #[error("{func} is not defined for {dtype}")]
    Agg {
        /// The aggregation.
        func: AggFn,
        /// The type of the value.
        dtype: DataType,
    },
    /// The join column is not a string column.
    #[error("the join column {column:?} must be a string, not {dtype}")]
    JoinColumn {
        /// The name of the column.
        column: String,
        /// The type of the column.
        dtype: DataType,
    },
    /// The right table of a join does not keep the key of its source.
    #[error("the right table of a join must keep the key of its source")]
    JoinRightKey,
    /// A sort key has a type that has no order.
    #[error("cannot sort by {0}")]
    Sort(DataType),
    /// A bound of a slice is not an integer that is not null.
    #[error("the slice {0} must be an integer that is not null")]
    SliceBound(&'static str),
    /// An aggregation is outside `group_by().agg()`.
    #[error("an aggregation can only be in group_by().agg()")]
    AggOutsideGroupBy,
    /// An aggregation is inside an aggregation.
    #[error("an aggregation cannot contain an aggregation")]
    NestedAgg,
    /// A column in `agg()` is not in an aggregation.
    #[error("column {0:?} must be in an aggregation or be a group key")]
    NotAggregated(String),
    /// A `group_by` has no keys.
    #[error("group_by needs one or more keys")]
    NoGroupKeys,
    /// A `sort` has no keys.
    #[error("sort needs one or more keys")]
    NoSortKeys,
    /// A `slice` reads a table that is not sorted.
    #[error("slice needs a sorted table")]
    SliceNeedsSort,
    /// A column is in a place for literals and parameters only.
    #[error("column {0:?} cannot be here, because only literals and parameters can")]
    NotConstant(String),
}

/// A plan error, and the place in the plan where it is.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{at}: {kind}")]
pub struct PlanError {
    /// The place, such as `group_by.aggs[1]`.
    pub at: String,
    /// What is wrong.
    pub kind: ErrorKind,
}

/// Adds the place of an error. The closure runs only if there is an error, so a plan that is
/// valid makes no place strings.
trait At<T> {
    fn at(self, place: impl FnOnce() -> String) -> Result<T, PlanError>;
}

impl<T> At<T> for Result<T, ErrorKind> {
    fn at(self, place: impl FnOnce() -> String) -> Result<T, PlanError> {
        self.map_err(|kind| PlanError { at: place(), kind })
    }
}

/// Checks a view against a catalog, and returns the type of its root table.
///
/// # Errors
///
/// Returns the first error that it finds, from the sources up.
pub fn check(view: &Plan, catalog: &Catalog) -> Result<TableType, PlanError> {
    Checker::new(view, catalog)?.table(&view.root)
}

/// The place of an expression. It decides which expressions can be there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExprContext {
    /// One row: `filter`, `select`, `with_columns`, the keys of `group_by`, and the keys of
    /// `sort`.
    Row,
    /// Literals and parameters only: the bounds of `slice`.
    Const,
    /// The top of an expression in `agg()`. Columns must be inside an aggregation.
    AggOuter,
    /// Inside an aggregation.
    AggInner,
}

/// The type of an expression: the name of its output column, its type, and if it can be null.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedExpr {
    /// The name of the output column: the alias, or the name of the first column that it reads.
    pub name: String,
    /// The type of the value.
    pub dtype: DataType,
    /// True if the value can be null.
    pub nullable: bool,
}

impl From<TypedExpr> for Field {
    fn from(t: TypedExpr) -> Self {
        Self::new(t.name, t.dtype, t.nullable)
    }
}

/// Finds the types of the tables and expressions of one plan. A compiler uses it to find the
/// type of each node.
#[derive(Debug)]
pub struct Checker<'a> {
    catalog: &'a Catalog,
    /// Each parameter, by name, with its position in the plan.
    params: HashMap<&'a str, (usize, &'a ParamDef)>,
}

impl<'a> Checker<'a> {
    /// Checks the parameters of `view`, and creates a checker for its tables.
    ///
    /// # Errors
    ///
    /// Returns an error if two parameters have the same name, or if a default value does not
    /// fit the type of its parameter.
    pub fn new(view: &'a Plan, catalog: &'a Catalog) -> Result<Self, PlanError> {
        let mut params = HashMap::with_capacity(view.params.len());
        for (i, p) in view.params.iter().enumerate() {
            let at = || format!("params.{}", p.name);
            if params.insert(p.name.as_str(), (i, p)).is_some() {
                return Err(ErrorKind::DuplicateParam(p.name.clone())).at(at);
            }
            if !p.default.fits(&p.dtype) {
                return Err(ErrorKind::BadDefault(p.name.clone())).at(at);
            }
        }
        Ok(Self { catalog, params })
    }

    /// Returns the position of the parameter `name` in the parameters of the plan.
    #[must_use]
    pub fn param_index(&self, name: &str) -> Option<usize> {
        self.params.get(name).map(|(i, _)| *i)
    }

    /// Returns the type of the table `t`.
    ///
    /// # Errors
    ///
    /// Returns the first error in `t`, from the sources up.
    pub fn table(&self, t: &Table) -> Result<TableType, PlanError> {
        match t {
            Table::Source { name } => {
                let fields = self
                    .catalog
                    .get(name)
                    .ok_or_else(|| ErrorKind::UnknownSource(name.clone()))
                    .at(|| "source".into())?;
                Ok(TableType {
                    fields: fields.to_vec(),
                    key: Key::Source(name.clone()),
                    ordered: false,
                })
            }
            Table::Filter { input, predicate } => {
                let ty = self.table(input)?;
                let p = self
                    .expr(predicate, &ty.fields, ExprContext::Row)
                    .at(|| "filter".into())?;
                boolean("filter predicate", &p.dtype).at(|| "filter".into())?;
                Ok(ty)
            }
            Table::Select { input, exprs } => {
                let ty = self.table(input)?;
                let mut fields = Vec::with_capacity(exprs.len());
                for (i, e) in exprs.iter().enumerate() {
                    self.expr(e, &ty.fields, ExprContext::Row)
                        .and_then(|t| push_unique(&mut fields, t))
                        .at(|| format!("select[{i}]"))?;
                }
                Ok(TableType { fields, ..ty })
            }
            Table::WithColumns { input, exprs } => {
                let ty = self.table(input)?;
                let mut added = Vec::with_capacity(exprs.len());
                for (i, e) in exprs.iter().enumerate() {
                    // As in Polars, each expression reads the input columns, not the new ones.
                    self.expr(e, &ty.fields, ExprContext::Row)
                        .and_then(|t| push_unique(&mut added, t))
                        .at(|| format!("with_columns[{i}]"))?;
                }
                let mut fields = ty.fields;
                for f in added {
                    match fields.iter_mut().find(|g| g.name == f.name) {
                        Some(g) => *g = f,
                        None => fields.push(f),
                    }
                }
                Ok(TableType { fields, ..ty })
            }
            Table::Drop { input, columns } => {
                let mut ty = self.table(input)?;
                for c in columns {
                    let at = ty
                        .fields
                        .iter()
                        .position(|f| &f.name == c)
                        .ok_or_else(|| ErrorKind::UnknownColumn(c.clone()))
                        .at(|| "drop".into())?;
                    ty.fields.remove(at);
                }
                Ok(ty)
            }
            Table::Rename { input, mapping } => {
                // As in Polars, the mapping applies to the old names all at once, so two
                // columns can swap their names.
                let mut ty = self.table(input)?;
                for (from, _) in mapping {
                    if ty.field(from).is_none() {
                        return Err(ErrorKind::UnknownColumn(from.clone())).at(|| "rename".into());
                    }
                }
                for f in &mut ty.fields {
                    if let Some((_, to)) = mapping.iter().find(|(from, _)| *from == f.name) {
                        f.name.clone_from(to);
                    }
                }
                let mut seen = std::collections::HashSet::with_capacity(ty.fields.len());
                if let Some(f) = ty.fields.iter().find(|f| !seen.insert(f.name.as_str())) {
                    return Err(ErrorKind::DuplicateName(f.name.clone())).at(|| "rename".into());
                }
                Ok(ty)
            }
            Table::GroupBy { input, keys, aggs } => {
                let ty = self.table(input)?;
                if keys.is_empty() {
                    return Err(ErrorKind::NoGroupKeys).at(|| "group_by".into());
                }
                let mut fields = Vec::with_capacity(keys.len() + aggs.len());
                for (i, k) in keys.iter().enumerate() {
                    self.expr(k, &ty.fields, ExprContext::Row)
                        .and_then(|t| push_unique(&mut fields, t))
                        .at(|| format!("group_by.keys[{i}]"))?;
                }
                let key = Key::Group(fields.iter().map(|f| f.name.clone()).collect());
                for (i, a) in aggs.iter().enumerate() {
                    self.expr(a, &ty.fields, ExprContext::AggOuter)
                        .and_then(|t| push_unique(&mut fields, t))
                        .at(|| format!("group_by.aggs[{i}]"))?;
                }
                Ok(TableType {
                    fields,
                    key,
                    ordered: false,
                })
            }
            Table::Join {
                input,
                right,
                on,
                how,
            } => {
                let left = self.table(input)?;
                let right = self.table(right)?;
                join(left, right, on, *how).at(|| "join".into())
            }
            Table::Sort { input, by } => {
                let ty = self.table(input)?;
                if by.is_empty() {
                    return Err(ErrorKind::NoSortKeys).at(|| "sort".into());
                }
                for (i, k) in by.iter().enumerate() {
                    self.expr(&k.expr, &ty.fields, ExprContext::Row)
                        .and_then(|t| {
                            if t.dtype.is_orderable() {
                                Ok(())
                            } else {
                                Err(ErrorKind::Sort(t.dtype))
                            }
                        })
                        .at(|| format!("sort.by[{i}]"))?;
                }
                Ok(TableType {
                    ordered: true,
                    ..ty
                })
            }
            Table::Slice { input, offset, len } => {
                let ty = self.table(input)?;
                if !ty.ordered {
                    return Err(ErrorKind::SliceNeedsSort).at(|| "slice".into());
                }
                for (what, e) in [("offset", offset), ("len", len)] {
                    self.expr(e, &ty.fields, ExprContext::Const)
                        .and_then(|t| {
                            if t.dtype.is_integer() && !t.nullable {
                                Ok(())
                            } else {
                                Err(ErrorKind::SliceBound(what))
                            }
                        })
                        .at(|| format!("slice.{what}"))?;
                }
                Ok(ty)
            }
        }
    }

    /// Returns the type of the expression `e` over a row with the fields `fields`, at the place
    /// `ctx`.
    ///
    /// # Errors
    ///
    /// Returns the cause if `e` is not valid at `ctx`.
    pub fn expr(
        &self,
        e: &Expr,
        fields: &[Field],
        ctx: ExprContext,
    ) -> Result<TypedExpr, ErrorKind> {
        let sub = |e: &Expr| self.expr(e, fields, ctx);
        match e {
            Expr::Col(name) => match ctx {
                ExprContext::Const => Err(ErrorKind::NotConstant(name.clone())),
                ExprContext::AggOuter => Err(ErrorKind::NotAggregated(name.clone())),
                ExprContext::Row | ExprContext::AggInner => {
                    let f = fields
                        .iter()
                        .find(|f| &f.name == name)
                        .ok_or_else(|| ErrorKind::UnknownColumn(name.clone()))?;
                    Ok(TypedExpr {
                        name: name.clone(),
                        dtype: f.dtype.clone(),
                        nullable: f.nullable,
                    })
                }
            },
            Expr::Lit(l) => Ok(TypedExpr {
                name: "literal".into(),
                dtype: l.dtype(),
                nullable: matches!(l, Literal::Null),
            }),
            Expr::Param(name) => {
                let (_, p) = self
                    .params
                    .get(name.as_str())
                    .ok_or_else(|| ErrorKind::UnknownParam(name.clone()))?;
                Ok(TypedExpr {
                    name: name.clone(),
                    dtype: p.dtype.clone(),
                    nullable: p.nullable(),
                })
            }
            Expr::Len => match ctx {
                ExprContext::AggOuter => Ok(TypedExpr {
                    name: "len".into(),
                    dtype: DataType::Int64,
                    nullable: false,
                }),
                ExprContext::AggInner => Err(ErrorKind::NestedAgg),
                ExprContext::Row | ExprContext::Const => Err(ErrorKind::AggOutsideGroupBy),
            },
            Expr::Alias { expr, name } => Ok(TypedExpr {
                name: name.clone(),
                ..sub(expr)?
            }),
            Expr::Binary { left, op, right } => {
                let (l, r) = (sub(left)?, sub(right)?);
                let dtype = binary_type(*op, &l.dtype, &r.dtype, left, right)?;
                // An integer division or modulo by zero is null, as in Polars.
                let by_zero =
                    matches!(op, BinaryOp::FloorDiv | BinaryOp::Mod) && dtype.is_integer();
                Ok(TypedExpr {
                    name: l.name,
                    dtype,
                    nullable: l.nullable || r.nullable || by_zero,
                })
            }
            Expr::Not(x) => {
                let t = sub(x)?;
                boolean("the operand of ~", &t.dtype)?;
                Ok(TypedExpr {
                    dtype: DataType::Boolean,
                    ..t
                })
            }
            Expr::Neg(x) => {
                let t = sub(x)?;
                if !t.dtype.is_numeric() {
                    return Err(ErrorKind::NotNumeric(t.dtype));
                }
                Ok(t)
            }
            Expr::IsNull(x) | Expr::IsNotNull(x) => Ok(TypedExpr {
                dtype: DataType::Boolean,
                nullable: false,
                ..sub(x)?
            }),
            Expr::FillNull { expr, value } => {
                let (t, v) = (sub(expr)?, sub(value)?);
                Ok(TypedExpr {
                    dtype: supertype(t.dtype, v.dtype, value)?,
                    nullable: v.nullable,
                    name: t.name,
                })
            }
            Expr::When {
                predicate,
                then,
                otherwise,
            } => {
                boolean("the predicate of when()", &sub(predicate)?.dtype)?;
                let (a, b) = (sub(then)?, sub(otherwise)?);
                Ok(TypedExpr {
                    dtype: supertype(a.dtype, b.dtype, otherwise)?,
                    nullable: a.nullable || b.nullable,
                    name: a.name,
                })
            }
            Expr::Cast { expr, dtype } => {
                let t = sub(expr)?;
                if !cast_ok(&t.dtype, dtype) {
                    return Err(ErrorKind::Cast {
                        from: t.dtype,
                        to: dtype.clone(),
                    });
                }
                // A value that does not fit the new type becomes null. So these casts make
                // a nullable column:
                //
                // - a float to an integer
                // - an `Int64` to an `Int32`
                // - a date to a datetime, in any unit, because a date is an `i64` of days
                let lossy = (t.dtype.is_float() && dtype.is_integer())
                    || (t.dtype == DataType::Int64 && *dtype == DataType::Int32)
                    || (t.dtype == DataType::Date && matches!(dtype, DataType::Datetime { .. }));
                let nullable = t.nullable || lossy;
                Ok(TypedExpr {
                    name: t.name,
                    dtype: dtype.clone(),
                    nullable,
                })
            }
            Expr::Dt { expr, part } => {
                let t = sub(expr)?;
                let ok = match part {
                    DtPart::Year | DtPart::Month | DtPart::Day | DtPart::Weekday => {
                        matches!(t.dtype, DataType::Date | DataType::Datetime { .. })
                    }
                    DtPart::Hour | DtPart::Minute | DtPart::Second => {
                        matches!(t.dtype, DataType::Time(_) | DataType::Datetime { .. })
                    }
                    DtPart::Date => matches!(t.dtype, DataType::Datetime { .. }),
                };
                if !ok {
                    return Err(ErrorKind::DtPart {
                        part: *part,
                        dtype: t.dtype,
                    });
                }
                let dtype = if *part == DtPart::Date {
                    DataType::Date
                } else {
                    DataType::Int32
                };
                Ok(TypedExpr { dtype, ..t })
            }
            Expr::Agg { func, expr } => {
                match ctx {
                    ExprContext::AggOuter => {}
                    ExprContext::AggInner => return Err(ErrorKind::NestedAgg),
                    ExprContext::Row | ExprContext::Const => {
                        return Err(ErrorKind::AggOutsideGroupBy);
                    }
                }
                agg_type(*func, self.expr(expr, fields, ExprContext::AggInner)?)
            }
        }
    }
}

fn boolean(what: &'static str, dtype: &DataType) -> Result<(), ErrorKind> {
    if matches!(dtype, DataType::Boolean | DataType::Null) {
        Ok(())
    } else {
        Err(ErrorKind::NotBoolean {
            what,
            dtype: dtype.clone(),
        })
    }
}

fn push_unique(fields: &mut Vec<Field>, t: TypedExpr) -> Result<(), ErrorKind> {
    if fields.iter().any(|f| f.name == t.name) {
        return Err(ErrorKind::DuplicateName(t.name));
    }
    fields.push(t.into());
    Ok(())
}

fn join(left: TableType, right: TableType, on: &str, how: JoinHow) -> Result<TableType, ErrorKind> {
    let f = left
        .field(on)
        .ok_or_else(|| ErrorKind::UnknownColumn(on.to_owned()))?;
    if f.dtype != DataType::String {
        return Err(ErrorKind::JoinColumn {
            column: on.to_owned(),
            dtype: f.dtype.clone(),
        });
    }
    if !matches!(right.key, Key::Source(_)) {
        return Err(ErrorKind::JoinRightKey);
    }
    let mut fields = left.fields;
    for mut g in right.fields {
        if g.name == on {
            continue;
        }
        if fields.iter().any(|h| h.name == g.name) {
            return Err(ErrorKind::DuplicateName(g.name));
        }
        g.nullable |= how == JoinHow::Left;
        fields.push(g);
    }
    Ok(TableType {
        fields,
        key: left.key,
        ordered: left.ordered,
    })
}

/// Returns the type of an arithmetic result on two numbers.
fn numeric_supertype(a: &DataType, b: &DataType) -> Option<DataType> {
    use DataType::{Float32, Float64, Int32, Int64, Null};
    Some(match (a, b) {
        (Null, x) | (x, Null) if x.is_numeric() || *x == Null => x.clone(),
        (Float64, x) | (x, Float64) if x.is_numeric() => Float64,
        (Float32, Float32) => Float32,
        (Float32, x) | (x, Float32) if x.is_integer() => Float64,
        (Int64, x) | (x, Int64) if x.is_integer() => Int64,
        (Int32, Int32) => Int32,
        _ => return None,
    })
}

/// Returns the type that both `a` and `b` fit, for `when().otherwise()` and `fill_null`.
/// `b_expr` is the expression of `b`, to check a string literal against an enum.
fn supertype(a: DataType, b: DataType, b_expr: &Expr) -> Result<DataType, ErrorKind> {
    let found = match (&a, &b) {
        _ if a == b => Some(a.clone()),
        (DataType::Null, x) | (x, DataType::Null) => Some(x.clone()),
        (DataType::Enum(symbols), DataType::String) => match b_expr {
            Expr::Lit(Literal::String(s)) if symbols.contains(s) => Some(a.clone()),
            _ => Some(DataType::String),
        },
        (DataType::String, DataType::Enum(_)) => Some(DataType::String),
        _ => numeric_supertype(&a, &b),
    };
    found.ok_or(ErrorKind::NoSupertype { left: a, right: b })
}

fn binary_type(
    op: BinaryOp,
    l: &DataType,
    r: &DataType,
    le: &Expr,
    re: &Expr,
) -> Result<DataType, ErrorKind> {
    let operands = || ErrorKind::Operands {
        op,
        left: l.clone(),
        right: r.clone(),
    };
    match op {
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::FloorDiv | BinaryOp::Mod => {
            numeric_supertype(l, r).ok_or_else(operands)
        }
        BinaryOp::TrueDiv => match numeric_supertype(l, r) {
            Some(DataType::Float32) => Ok(DataType::Float32),
            Some(_) => Ok(DataType::Float64),
            None => Err(operands()),
        },
        BinaryOp::And | BinaryOp::Or => {
            let b = |t: &DataType| matches!(t, DataType::Boolean | DataType::Null);
            if b(l) && b(r) {
                Ok(DataType::Boolean)
            } else {
                Err(operands())
            }
        }
        BinaryOp::Eq
        | BinaryOp::NotEq
        | BinaryOp::Lt
        | BinaryOp::LtEq
        | BinaryOp::Gt
        | BinaryOp::GtEq => {
            let ordering = !matches!(op, BinaryOp::Eq | BinaryOp::NotEq);
            comparable(l, r, le, re, ordering)?;
            Ok(DataType::Boolean)
        }
    }
}

fn comparable(
    l: &DataType,
    r: &DataType,
    le: &Expr,
    re: &Expr,
    ordering: bool,
) -> Result<(), ErrorKind> {
    let no = || ErrorKind::Compare {
        left: l.clone(),
        right: r.clone(),
    };
    let nested = |t: &DataType| matches!(t, DataType::List(_) | DataType::Map(_));
    if nested(l) || nested(r) || (ordering && !(l.is_orderable() && r.is_orderable())) {
        return Err(no());
    }
    match (l, r) {
        (DataType::Null, _) | (_, DataType::Null) => Ok(()),
        _ if l.is_numeric() && r.is_numeric() => Ok(()),
        (DataType::Enum(symbols), DataType::String)
        | (DataType::String, DataType::Enum(symbols)) => {
            let other = if matches!(l, DataType::Enum(_)) {
                re
            } else {
                le
            };
            match other {
                Expr::Lit(Literal::String(s)) if symbols.contains(s) => Ok(()),
                Expr::Lit(Literal::String(s)) => Err(ErrorKind::UnknownSymbol(s.clone())),
                // Text that meets an enum column: equality by text only.
                _ if !ordering => Ok(()),
                _ => Err(no()),
            }
        }
        // Two datetimes compare only with the same unit and time zone, as other types do.
        _ if l == r => Ok(()),
        _ => Err(no()),
    }
}

fn cast_ok(from: &DataType, to: &DataType) -> bool {
    let num_or_bool = |t: &DataType| t.is_numeric() || *t == DataType::Boolean;
    from == to
        || *from == DataType::Null
        || (num_or_bool(from) && num_or_bool(to))
        || (matches!(from, DataType::Enum(_)) && *to == DataType::String)
        || (matches!(from, DataType::Datetime { .. }) && *to == DataType::Date)
        || (*from == DataType::Date && matches!(to, DataType::Datetime { .. }))
}

fn agg_type(func: AggFn, t: TypedExpr) -> Result<TypedExpr, ErrorKind> {
    let (dtype, nullable) = match func {
        AggFn::Sum if t.dtype.is_integer() || t.dtype == DataType::Boolean => {
            (DataType::Int64, false)
        }
        AggFn::Sum if t.dtype.is_float() => (t.dtype, false),
        AggFn::Mean if t.dtype.is_numeric() || t.dtype == DataType::Boolean => {
            (DataType::Float64, t.nullable)
        }
        AggFn::Min | AggFn::Max if t.dtype.is_orderable() => (t.dtype, t.nullable),
        AggFn::First | AggFn::Last => (t.dtype, t.nullable),
        AggFn::Count => (DataType::Int64, false),
        AggFn::Sum | AggFn::Mean | AggFn::Min | AggFn::Max => {
            return Err(ErrorKind::Agg {
                func,
                dtype: t.dtype,
            });
        }
    };
    Ok(TypedExpr {
        name: t.name,
        dtype,
        nullable,
    })
}
