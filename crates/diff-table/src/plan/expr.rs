//! Expressions: values computed from the columns of one row, from parameters, or, in
//! `group_by().agg()`, from the rows of one group. The shape follows the `Expr` of
//! `polars-plan`.

use std::fmt;
use std::ops;

use crate::data::DataType;
use serde::{Deserialize, Serialize};

/// A constant value.
///
/// An integer also gives the value of a temporal type, in the units of that type. A string also
/// gives a symbol of an enum.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Literal {
    /// No value.
    #[default]
    Null,
    /// A boolean.
    Boolean(bool),
    /// An integer.
    Int(i64),
    /// A float.
    Float(f64),
    /// A string, or a symbol of an enum.
    String(String),
}

impl Literal {
    /// Returns true if this literal can be a value of type `dtype`.
    #[must_use]
    pub fn fits(&self, dtype: &DataType) -> bool {
        match (self, dtype) {
            (_, DataType::List(_) | DataType::Map(_) | DataType::Null) => false,
            (Self::Null, _)
            | (Self::Boolean(_), DataType::Boolean)
            | (Self::String(_), DataType::String) => true,
            (Self::Int(i), DataType::Int32) => i32::try_from(*i).is_ok(),
            (Self::Int(_), t) => t.is_numeric() || t.is_temporal(),
            (Self::Float(_), t) => t.is_float(),
            (Self::String(s), DataType::Enum(symbols)) => symbols.contains(s),
            _ => false,
        }
    }

    /// Returns the type of the literal on its own, before it meets a column or a parameter.
    #[must_use]
    pub fn dtype(&self) -> DataType {
        match self {
            Self::Null => DataType::Null,
            Self::Boolean(_) => DataType::Boolean,
            Self::Int(_) => DataType::Int64,
            Self::Float(_) => DataType::Float64,
            Self::String(_) => DataType::String,
        }
    }
}

impl From<bool> for Literal {
    fn from(v: bool) -> Self {
        Self::Boolean(v)
    }
}

impl From<i64> for Literal {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<i32> for Literal {
    fn from(v: i32) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<f64> for Literal {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

impl From<&str> for Literal {
    fn from(v: &str) -> Self {
        Self::String(v.to_owned())
    }
}

impl From<String> for Literal {
    fn from(v: String) -> Self {
        Self::String(v)
    }
}

impl fmt::Display for Literal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("null"),
            Self::Boolean(v) => write!(f, "{v}"),
            Self::Int(v) => write!(f, "{v}"),
            Self::Float(v) => write!(f, "{v:?}"),
            Self::String(v) => write!(f, "{v:?}"),
        }
    }
}

/// A binary operator. It displays as its Python symbol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum BinaryOp {
    /// `+`
    Add,
    /// `-`
    Sub,
    /// `*`
    Mul,
    /// `/`. The result is always a float, as in Polars.
    TrueDiv,
    /// `//`
    FloorDiv,
    /// `%`
    Mod,
    /// `==`
    Eq,
    /// `!=`
    NotEq,
    /// `<`
    Lt,
    /// `<=`
    LtEq,
    /// `>`
    Gt,
    /// `>=`
    GtEq,
    /// `&`, the logical and.
    And,
    /// `|`, the logical or.
    Or,
}

impl BinaryOp {
    /// Returns the Python symbol of the operator.
    #[must_use]
    pub const fn symbol(self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Sub => "-",
            Self::Mul => "*",
            Self::TrueDiv => "/",
            Self::FloorDiv => "//",
            Self::Mod => "%",
            Self::Eq => "==",
            Self::NotEq => "!=",
            Self::Lt => "<",
            Self::LtEq => "<=",
            Self::Gt => ">",
            Self::GtEq => ">=",
            Self::And => "&",
            Self::Or => "|",
        }
    }

    /// Returns true for `==`, `!=`, `<`, `<=`, `>`, and `>=`.
    #[must_use]
    pub const fn is_comparison(self) -> bool {
        matches!(
            self,
            Self::Eq | Self::NotEq | Self::Lt | Self::LtEq | Self::Gt | Self::GtEq
        )
    }
}

impl fmt::Display for BinaryOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.symbol())
    }
}

/// An aggregation, for `group_by().agg()`. It displays as its method name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum AggFn {
    /// The sum of the values that are not null.
    Sum,
    /// The mean of the values that are not null.
    Mean,
    /// The smallest value.
    Min,
    /// The largest value.
    Max,
    /// The value of the first row, in the order of the row keys.
    First,
    /// The value of the last row, in the order of the row keys.
    Last,
    /// The number of values that are not null.
    Count,
}

impl fmt::Display for AggFn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Sum => "sum",
            Self::Mean => "mean",
            Self::Min => "min",
            Self::Max => "max",
            Self::First => "first",
            Self::Last => "last",
            Self::Count => "count",
        })
    }
}

/// A part of a date or a time, as in `col("ts").dt.year()`. It displays as its method name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum DtPart {
    /// The year.
    Year,
    /// The month, 1 to 12.
    Month,
    /// The day of the month, 1 to 31.
    Day,
    /// The hour, 0 to 23.
    Hour,
    /// The minute, 0 to 59.
    Minute,
    /// The second, 0 to 59.
    Second,
    /// The day of the week, 1 (Monday) to 7 (Sunday), as in Polars.
    Weekday,
    /// The date of a datetime.
    Date,
}

impl fmt::Display for DtPart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Year => "year",
            Self::Month => "month",
            Self::Day => "day",
            Self::Hour => "hour",
            Self::Minute => "minute",
            Self::Second => "second",
            Self::Weekday => "weekday",
            Self::Date => "date",
        })
    }
}

/// An expression. Build one with [`col`], [`lit`], [`param`], [`len`], and [`when`], and with
/// the methods and operators of `Expr`.
///
/// # Examples
///
/// ```
/// use diff_table::plan::{col, lit};
///
/// let amount = (col("price") * col("size")).alias("amount");
/// assert_eq!(amount.to_string(), r#"(col("price") * col("size")).alias("amount")"#);
/// let big = col("size").gt(lit(100)) & !col("region").is_null();
/// assert_eq!(big.to_string(), r#"((col("size") > 100) & ~col("region").is_null())"#);
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Expr {
    /// `col(name)`: the value of a column.
    Col(String),
    /// `lit(value)`: a constant.
    Lit(Literal),
    /// `param(name)`: a parameter of the view. Each viewport has its own value.
    Param(String),
    /// `len()`: the number of rows in the group.
    Len,
    /// `expr.alias(name)`: the same value with another output name.
    Alias {
        /// The value.
        expr: Box<Expr>,
        /// The output name.
        name: String,
    },
    /// `left op right`.
    Binary {
        /// The left operand.
        left: Box<Expr>,
        /// The operator.
        op: BinaryOp,
        /// The right operand.
        right: Box<Expr>,
    },
    /// `~expr`: the logical not.
    Not(Box<Expr>),
    /// `-expr`.
    Neg(Box<Expr>),
    /// `expr.is_null()`.
    IsNull(Box<Expr>),
    /// `expr.is_not_null()`.
    IsNotNull(Box<Expr>),
    /// `expr.fill_null(value)`: `value` where `expr` is null.
    FillNull {
        /// The value.
        expr: Box<Expr>,
        /// The value for nulls.
        value: Box<Expr>,
    },
    /// `when(predicate).then(then).otherwise(otherwise)`. A null predicate gives `otherwise`.
    When {
        /// The condition.
        predicate: Box<Expr>,
        /// The value where the condition is true.
        then: Box<Expr>,
        /// The value where the condition is false or null.
        otherwise: Box<Expr>,
    },
    /// `expr.cast(dtype)`.
    Cast {
        /// The value.
        expr: Box<Expr>,
        /// The type to cast to.
        dtype: DataType,
    },
    /// `expr.dt.part()`: a part of a date or a time.
    Dt {
        /// The date or time.
        expr: Box<Expr>,
        /// The part.
        part: DtPart,
    },
    /// An aggregation over the rows of a group.
    Agg {
        /// The aggregation.
        func: AggFn,
        /// The value to aggregate.
        expr: Box<Expr>,
    },
}

/// Returns `col(name)`, the value of the column `name`.
#[must_use]
pub fn col(name: impl Into<String>) -> Expr {
    Expr::Col(name.into())
}

/// Returns `lit(value)`, a constant.
#[must_use]
pub fn lit(value: impl Into<Literal>) -> Expr {
    Expr::Lit(value.into())
}

/// Returns `param(name)`, the value of the parameter `name` in each viewport.
#[must_use]
pub fn param(name: impl Into<String>) -> Expr {
    Expr::Param(name.into())
}

/// Returns `len()`, the number of rows in a group.
#[must_use]
pub fn len() -> Expr {
    Expr::Len
}

/// Starts `when(predicate).then(a).otherwise(b)`.
pub fn when(predicate: impl Into<Expr>) -> When {
    When {
        predicate: predicate.into(),
    }
}

/// `when(predicate)`, before `then`.
#[derive(Debug, Clone)]
#[must_use = "a `when` has no value until you call `then` and `otherwise`"]
pub struct When {
    predicate: Expr,
}

impl When {
    /// Sets the value where the predicate is true.
    pub fn then(self, value: impl Into<Expr>) -> Then {
        Then {
            predicate: self.predicate,
            then: value.into(),
        }
    }
}

/// `when(predicate).then(value)`, before `otherwise`.
#[derive(Debug, Clone)]
#[must_use = "a `when` has no value until you call `otherwise`"]
pub struct Then {
    predicate: Expr,
    then: Expr,
}

impl Then {
    /// Sets the value where the predicate is false or null, and returns the expression.
    pub fn otherwise(self, value: impl Into<Expr>) -> Expr {
        Expr::When {
            predicate: Box::new(self.predicate),
            then: Box::new(self.then),
            otherwise: Box::new(value.into()),
        }
    }
}

macro_rules! expr_from_literal {
    ($($t:ty),*) => {$(
        impl From<$t> for Expr {
            fn from(v: $t) -> Self {
                Self::Lit(v.into())
            }
        }
    )*};
}

expr_from_literal!(bool, i64, i32, f64, &str, String, Literal);

/// The builders, with the method names of Polars.
///
/// `eq`, `lt`, and the other comparisons build expressions, as in Polars. They are not the
/// methods of `PartialEq` and `PartialOrd`.
#[allow(clippy::should_implement_trait)]
impl Expr {
    fn binary(self, op: BinaryOp, right: impl Into<Self>) -> Self {
        Self::Binary {
            left: Box::new(self),
            op,
            right: Box::new(right.into()),
        }
    }

    fn agg(self, func: AggFn) -> Self {
        Self::Agg {
            func,
            expr: Box::new(self),
        }
    }

    /// Returns `self.alias(name)`.
    #[must_use]
    pub fn alias(self, name: impl Into<String>) -> Self {
        Self::Alias {
            expr: Box::new(self),
            name: name.into(),
        }
    }

    /// Returns `self == other`.
    #[must_use]
    pub fn eq(self, other: impl Into<Self>) -> Self {
        self.binary(BinaryOp::Eq, other)
    }

    /// Returns `self != other`.
    #[must_use]
    pub fn neq(self, other: impl Into<Self>) -> Self {
        self.binary(BinaryOp::NotEq, other)
    }

    /// Returns `self < other`.
    #[must_use]
    pub fn lt(self, other: impl Into<Self>) -> Self {
        self.binary(BinaryOp::Lt, other)
    }

    /// Returns `self <= other`.
    #[must_use]
    pub fn lt_eq(self, other: impl Into<Self>) -> Self {
        self.binary(BinaryOp::LtEq, other)
    }

    /// Returns `self > other`.
    #[must_use]
    pub fn gt(self, other: impl Into<Self>) -> Self {
        self.binary(BinaryOp::Gt, other)
    }

    /// Returns `self >= other`.
    #[must_use]
    pub fn gt_eq(self, other: impl Into<Self>) -> Self {
        self.binary(BinaryOp::GtEq, other)
    }

    /// Returns `self & other`.
    #[must_use]
    pub fn and(self, other: impl Into<Self>) -> Self {
        self.binary(BinaryOp::And, other)
    }

    /// Returns `self | other`.
    #[must_use]
    pub fn or(self, other: impl Into<Self>) -> Self {
        self.binary(BinaryOp::Or, other)
    }

    /// Returns `self // other`.
    #[must_use]
    pub fn floor_div(self, other: impl Into<Self>) -> Self {
        self.binary(BinaryOp::FloorDiv, other)
    }

    /// Returns `self.is_null()`.
    #[must_use]
    pub fn is_null(self) -> Self {
        Self::IsNull(Box::new(self))
    }

    /// Returns `self.is_not_null()`.
    #[must_use]
    pub fn is_not_null(self) -> Self {
        Self::IsNotNull(Box::new(self))
    }

    /// Returns `self.fill_null(value)`.
    #[must_use]
    pub fn fill_null(self, value: impl Into<Self>) -> Self {
        Self::FillNull {
            expr: Box::new(self),
            value: Box::new(value.into()),
        }
    }

    /// Returns `self.cast(dtype)`.
    #[must_use]
    pub fn cast(self, dtype: DataType) -> Self {
        Self::Cast {
            expr: Box::new(self),
            dtype,
        }
    }

    /// Returns `self.dt.part()`.
    #[must_use]
    pub fn dt(self, part: DtPart) -> Self {
        Self::Dt {
            expr: Box::new(self),
            part,
        }
    }

    /// Returns `self.sum()`, for `agg()`.
    #[must_use]
    pub fn sum(self) -> Self {
        self.agg(AggFn::Sum)
    }

    /// Returns `self.mean()`, for `agg()`.
    #[must_use]
    pub fn mean(self) -> Self {
        self.agg(AggFn::Mean)
    }

    /// Returns `self.min()`, for `agg()`.
    #[must_use]
    pub fn min(self) -> Self {
        self.agg(AggFn::Min)
    }

    /// Returns `self.max()`, for `agg()`.
    #[must_use]
    pub fn max(self) -> Self {
        self.agg(AggFn::Max)
    }

    /// Returns `self.first()`, for `agg()`.
    #[must_use]
    pub fn first(self) -> Self {
        self.agg(AggFn::First)
    }

    /// Returns `self.last()`, for `agg()`.
    #[must_use]
    pub fn last(self) -> Self {
        self.agg(AggFn::Last)
    }

    /// Returns `self.count()`, for `agg()`: the number of values that are not null.
    #[must_use]
    pub fn count(self) -> Self {
        self.agg(AggFn::Count)
    }
}

impl Expr {
    /// Calls `f` on this expression and then on each expression inside it, parents first.
    /// `f` can change each expression in place.
    pub fn walk_mut<F: FnMut(&mut Self)>(&mut self, f: &mut F) {
        f(self);
        match self {
            Self::Col(_) | Self::Lit(_) | Self::Param(_) | Self::Len => {}
            Self::Alias { expr, .. }
            | Self::Not(expr)
            | Self::Neg(expr)
            | Self::IsNull(expr)
            | Self::IsNotNull(expr)
            | Self::Cast { expr, .. }
            | Self::Dt { expr, .. }
            | Self::Agg { expr, .. } => expr.walk_mut(f),
            Self::Binary {
                left: a, right: b, ..
            }
            | Self::FillNull { expr: a, value: b } => {
                a.walk_mut(f);
                b.walk_mut(f);
            }
            Self::When {
                predicate,
                then,
                otherwise,
            } => {
                predicate.walk_mut(f);
                then.walk_mut(f);
                otherwise.walk_mut(f);
            }
        }
    }
}

macro_rules! binary_ops {
    ($($tr:ident $method:ident $op:ident),*) => {$(
        impl<T: Into<Expr>> ops::$tr<T> for Expr {
            type Output = Expr;
            fn $method(self, rhs: T) -> Expr {
                self.binary(BinaryOp::$op, rhs)
            }
        }
    )*};
}

binary_ops!(
    Add add Add,
    Sub sub Sub,
    Mul mul Mul,
    Div div TrueDiv,
    Rem rem Mod,
    BitAnd bitand And,
    BitOr bitor Or
);

impl ops::Not for Expr {
    type Output = Self;
    fn not(self) -> Self {
        Self::Not(Box::new(self))
    }
}

impl ops::Neg for Expr {
    type Output = Self;
    fn neg(self) -> Self {
        Self::Neg(Box::new(self))
    }
}

/// The expression in the Python syntax of the client.
impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Col(name) => write!(f, "col({name:?})"),
            Self::Lit(l) => write!(f, "{l}"),
            Self::Param(name) => write!(f, "param({name:?})"),
            Self::Len => f.write_str("len()"),
            Self::Alias { expr, name } => write!(f, "{expr}.alias({name:?})"),
            Self::Binary { left, op, right } => write!(f, "({left} {op} {right})"),
            Self::Not(e) => write!(f, "~{e}"),
            Self::Neg(e) => write!(f, "-{e}"),
            Self::IsNull(e) => write!(f, "{e}.is_null()"),
            Self::IsNotNull(e) => write!(f, "{e}.is_not_null()"),
            Self::FillNull { expr, value } => write!(f, "{expr}.fill_null({value})"),
            Self::When {
                predicate,
                then,
                otherwise,
            } => write!(f, "when({predicate}).then({then}).otherwise({otherwise})"),
            Self::Cast { expr, dtype } => write!(f, "{expr}.cast({dtype})"),
            Self::Dt { expr, part } => write!(f, "{expr}.dt.{part}()"),
            Self::Agg { func, expr } => write!(f, "{expr}.{func}()"),
        }
    }
}
