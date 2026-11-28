//! The plans of diff-table views: tables, expressions, parameters, and the type checker.
//!
//! A client defines a view as a [`Plan`]: a tree of [`Table`] operations over sources, with
//! [`Expr`] expressions and named parameters. The builders have the names of the Polars API,
//! such as [`source`], [`col`], [`Table::filter`], and [`Table::group_by`].
//!
//! - [`check`] finds the type of a plan against a [`Catalog`] of sources, or a [`PlanError`].
//!   [`Checker`] gives a compiler the type of each table and expression.
//! - [`Plan::key`] gives plans that compute the same rows the same [`PlanKey`], so they can
//!   share one node.
//! - [`BindingValues`] encodes the parameter values of one binding, so that equal values have
//!   equal bytes.
//!
//! This module does not know sources, row storage, or dataflow. Every role can use it.
//!
//! # Example
//!
//! ```
//! use diff_table::data::{DataType, Field};
//! use diff_table::plan::{Catalog, ParamDef, Plan, check, col, param, source};
//!
//! let mut catalog = Catalog::new();
//! catalog.add(
//!     "orders",
//!     vec![
//!         Field::new("region", DataType::String, false),
//!         Field::new("size", DataType::Float64, true),
//!     ],
//! );
//!
//! let view = Plan::new("big_orders", source("orders").filter(col("size").gt(param("min"))))
//!     .with_param(ParamDef::new("min", DataType::Float64, 100.0));
//! let ty = check(&view, &catalog)?;
//! assert_eq!(ty.fields.len(), 2);
//! # Ok::<(), diff_table::plan::PlanError>(())
//! ```

mod check;
mod expr;
mod params;
mod prune;
mod table;

pub use check::{
    Catalog, Checker, ErrorKind, ExprContext, Key, PlanError, TableType, TypedExpr, check,
};
pub use expr::{AggFn, BinaryOp, DtPart, Expr, Literal, Then, When, col, len, lit, param, when};
pub use params::{BindingId, BindingValues, DecodeError, ParamError};
pub use table::{GroupBy, JoinHow, ParamDef, Plan, PlanKey, SortKey, Table, source};

// C-SEND-SYNC: a process shares plans and catalogs between threads.
const _: () = {
    const fn send_sync<T: Send + Sync>() {}
    send_sync::<Plan>();
    send_sync::<Catalog>();
    send_sync::<PlanError>();
    send_sync::<ParamError>();
};

#[cfg(test)]
mod tests;
