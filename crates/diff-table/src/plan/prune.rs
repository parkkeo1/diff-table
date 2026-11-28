//! The columns that a join moves.
//!
//! A join sends each left row to the worker of its `on` value. In a cluster of many processes,
//! that row crosses the network, so the join should move only the columns that the plan reads
//! after it. [`Plan::pruned`] finds those columns from the root down, and puts a `select` of
//! them on the left input of each join. The select runs on the worker that holds the row,
//! before the exchange. The output of the plan does not change, because the root keeps all its
//! columns. Polars calls this projection pushdown.

use std::collections::BTreeSet;

use crate::plan::check::{Catalog, Checker, ExprContext, PlanError};
use crate::plan::expr::{Expr, col};
use crate::plan::table::{Plan, Table};

/// A set of column names.
type Names = BTreeSet<String>;

impl Plan {
    /// Returns this plan with a `select` before each join, of only the left columns that the
    /// plan reads after the join. The pruned plan has the same output type.
    ///
    /// # Errors
    ///
    /// Returns an error if the plan is not valid in `catalog`.
    ///
    /// # Examples
    ///
    /// ```
    /// use diff_table::data::{DataType, Field};
    /// use diff_table::plan::{Catalog, JoinHow, Plan, col, source};
    ///
    /// let mut catalog = Catalog::new();
    /// catalog.add(
    ///     "orders",
    ///     vec![
    ///         Field::new("id", DataType::Int64, false),
    ///         Field::new("user", DataType::String, false),
    ///         Field::new("note", DataType::String, true),
    ///     ],
    /// );
    /// catalog.add("users", vec![Field::new("name", DataType::String, false)]);
    ///
    /// let view = source("orders")
    ///     .join(source("users"), "user", JoinHow::Inner)
    ///     .select([col("id"), col("name")]);
    /// let pruned = Plan::new("v", view).pruned(&catalog)?;
    /// let want = source("orders")
    ///     .select([col("id"), col("user")])
    ///     .join(source("users"), "user", JoinHow::Inner)
    ///     .select([col("id"), col("name")]);
    /// assert_eq!(pruned.root, want);
    /// # Ok::<(), diff_table::plan::PlanError>(())
    /// ```
    pub fn pruned(&self, catalog: &Catalog) -> Result<Plan, PlanError> {
        crate::plan::check(self, catalog)?;
        let checker = Checker::new(self, catalog)?;
        Ok(Plan {
            root: table(&self.root, None, &checker)?,
            ..self.clone()
        })
    }
}

/// Returns `t` with its joins pruned. `required` holds the columns of `t` that the plan reads,
/// or it is `None` if the plan reads all of them.
fn table(t: &Table, required: Option<&Names>, checker: &Checker<'_>) -> Result<Table, PlanError> {
    let with = |extra: &mut dyn Iterator<Item = &Expr>| {
        required.map(|r| {
            let mut need = r.clone();
            extra.for_each(|e| refs(e, &mut need));
            need
        })
    };
    let all = |exprs: &mut dyn Iterator<Item = &Expr>| {
        let mut need = Names::new();
        exprs.for_each(|e| refs(e, &mut need));
        need
    };
    Ok(match t {
        Table::Source { .. } => t.clone(),
        Table::Filter { input, predicate } => Table::Filter {
            input: Box::new(table(
                input,
                with(&mut std::iter::once(predicate)).as_ref(),
                checker,
            )?),
            predicate: predicate.clone(),
        },
        Table::Select { input, exprs } => Table::Select {
            input: Box::new(table(input, Some(&all(&mut exprs.iter())), checker)?),
            exprs: exprs.clone(),
        },
        Table::WithColumns { input, exprs } => {
            let need = match required {
                None => None,
                Some(r) => {
                    // A new column hides the input column of its name. So remove the names
                    // first, and then add the columns that the expressions read.
                    let fields = checker.table(input)?.fields;
                    let mut need = r.clone();
                    for e in exprs {
                        if let Ok(typed) = checker.expr(e, &fields, ExprContext::Row) {
                            need.remove(&typed.name);
                        }
                    }
                    exprs.iter().for_each(|e| refs(e, &mut need));
                    Some(need)
                }
            };
            Table::WithColumns {
                input: Box::new(table(input, need.as_ref(), checker)?),
                exprs: exprs.clone(),
            }
        }
        Table::Drop { input, columns } => Table::Drop {
            input: Box::new(table(input, required, checker)?),
            columns: columns.clone(),
        },
        Table::Rename { input, mapping } => {
            let need = required.map(|r| {
                r.iter()
                    .map(|n| {
                        mapping
                            .iter()
                            .find(|(_, to)| to == n)
                            .map_or_else(|| n.clone(), |(from, _)| from.clone())
                    })
                    .collect::<Names>()
            });
            Table::Rename {
                input: Box::new(table(input, need.as_ref(), checker)?),
                mapping: mapping.clone(),
            }
        }
        Table::GroupBy { input, keys, aggs } => Table::GroupBy {
            input: Box::new(table(
                input,
                Some(&all(&mut keys.iter().chain(aggs))),
                checker,
            )?),
            keys: keys.clone(),
            aggs: aggs.clone(),
        },
        Table::Sort { input, by } => Table::Sort {
            input: Box::new(table(
                input,
                with(&mut by.iter().map(|k| &k.expr)).as_ref(),
                checker,
            )?),
            by: by.clone(),
        },
        Table::Slice { input, offset, len } => Table::Slice {
            input: Box::new(table(
                input,
                with(&mut [offset, len].into_iter()).as_ref(),
                checker,
            )?),
            offset: offset.clone(),
            len: len.clone(),
        },
        Table::Join {
            input,
            right,
            on,
            how,
        } => {
            let left = match required {
                None => table(input, None, checker)?,
                Some(r) => {
                    let fields = checker.table(input)?.fields;
                    let keep: Vec<&str> = fields
                        .iter()
                        .map(|f| f.name.as_str())
                        .filter(|n| r.contains(*n) || n == on)
                        .collect();
                    let need: Names = keep.iter().map(ToString::to_string).collect();
                    let pruned = table(input, Some(&need), checker)?;
                    if keep.len() == fields.len() {
                        pruned
                    } else {
                        pruned.select(keep.into_iter().map(col))
                    }
                }
            };
            // The right table keeps the key of its source and all its columns.
            Table::Join {
                input: Box::new(left),
                right: Box::new(table(right, None, checker)?),
                on: on.clone(),
                how: *how,
            }
        }
    })
}

/// Adds the columns that `e` reads to `names`.
fn refs(e: &Expr, names: &mut Names) {
    match e {
        Expr::Col(name) => {
            names.insert(name.clone());
        }
        Expr::Lit(_) | Expr::Param(_) | Expr::Len => {}
        Expr::Alias { expr, .. }
        | Expr::Not(expr)
        | Expr::Neg(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::Cast { expr, .. }
        | Expr::Dt { expr, .. }
        | Expr::Agg { expr, .. } => refs(expr, names),
        Expr::Binary { left, right, .. } => {
            refs(left, names);
            refs(right, names);
        }
        Expr::FillNull { expr, value } => {
            refs(expr, names);
            refs(value, names);
        }
        Expr::When {
            predicate,
            then,
            otherwise,
        } => {
            refs(predicate, names);
            refs(then, names);
            refs(otherwise, names);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::data::{DataType, Field};

    use super::*;
    use crate::plan::expr::lit;
    use crate::plan::table::{JoinHow, source};

    fn catalog() -> Catalog {
        let mut catalog = Catalog::new();
        catalog.add(
            "events",
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("region", DataType::String, true),
                Field::new("size", DataType::Float64, true),
                Field::new("note", DataType::String, true),
            ],
        );
        catalog.add(
            "regions",
            vec![Field::new("category", DataType::String, true)],
        );
        catalog
    }

    fn pruned(root: Table) -> Table {
        let catalog = catalog();
        let view = Plan::new("v", root);
        let out = view.pruned(&catalog).expect("the plan prunes");
        // The output of the plan does not change.
        let before = Checker::new(&view, &catalog).expect("the plan is valid");
        let after = Checker::new(&out, &catalog).expect("the pruned plan is valid");
        assert_eq!(
            after.table(&out.root).expect("a type"),
            before.table(&view.root).expect("a type")
        );
        out.root
    }

    fn right() -> Table {
        source("regions")
    }

    #[test]
    fn a_join_moves_only_the_left_columns_that_the_plan_reads() {
        let root = source("events")
            .join(right(), "region", JoinHow::Inner)
            .filter(col("size").gt(lit(1.0)))
            .select([col("id"), col("category")]);
        let want = source("events")
            .select([col("id"), col("region"), col("size")])
            .join(right(), "region", JoinHow::Inner)
            .filter(col("size").gt(lit(1.0)))
            .select([col("id"), col("category")]);
        assert_eq!(pruned(root), want);
    }

    #[test]
    fn a_join_at_the_root_keeps_every_column() {
        let root = source("events").join(right(), "region", JoinHow::Left);
        assert_eq!(pruned(root.clone()), root);
    }

    #[test]
    fn names_follow_renames_and_new_columns() {
        let root = source("events")
            .join(right(), "region", JoinHow::Inner)
            .rename([("size", "s")])
            .with_columns([(col("s") * lit(2.0)).alias("double")])
            .group_by([col("category")])
            .agg([col("double").sum().alias("total")]);
        let want = source("events")
            .select([col("region"), col("size")])
            .join(right(), "region", JoinHow::Inner)
            .rename([("size", "s")])
            .with_columns([(col("s") * lit(2.0)).alias("double")])
            .group_by([col("category")])
            .agg([col("double").sum().alias("total")]);
        assert_eq!(pruned(root), want);
    }
}
