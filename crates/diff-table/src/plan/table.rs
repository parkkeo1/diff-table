//! Plans and tables: the nodes of a view. The shape follows the `DslPlan` of `polars-plan`.

use std::collections::HashMap;
use std::fmt;

use crate::data::DataType;
use serde::{Deserialize, Serialize};

use crate::plan::expr::{Expr, Literal};

/// A view: its name, its parameters, and its root table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    /// The name of the view. Plans that differ only in their names can share a node.
    pub name: String,
    /// The parameters, in order.
    pub params: Vec<ParamDef>,
    /// The root table.
    pub root: Table,
}

impl Plan {
    /// Creates a plan with no parameters.
    #[must_use]
    pub fn new(name: impl Into<String>, root: Table) -> Self {
        Self {
            name: name.into(),
            params: Vec::new(),
            root,
        }
    }

    /// Adds the parameter `param` after the others.
    #[must_use]
    pub fn with_param(mut self, param: ParamDef) -> Self {
        self.params.push(param);
        self
    }

    /// Returns the key of the plan. Plans with equal keys compute the same rows for the same
    /// parameter values, so they can share one node.
    ///
    /// The key leaves out the name of the view, the names of the parameters, and their
    /// defaults. It keeps the types of the parameters, and whether each one can be null.
    /// Compute the key of a plan after it passes [`check`](crate::plan::check), because the key of a
    /// plan with an unknown parameter can match the key of another plan.
    #[must_use]
    pub fn key(&self) -> PlanKey {
        let index: HashMap<&str, usize> = self
            .params
            .iter()
            .enumerate()
            .map(|(i, p)| (p.name.as_str(), i))
            .collect();
        let mut root = self.root.clone();
        root.walk_exprs_mut(&mut |e| {
            if let Expr::Param(name) = e
                && let Some(i) = index.get(name.as_str())
            {
                *name = format!("${i}");
            }
        });
        let types: Vec<(&DataType, bool)> = self
            .params
            .iter()
            .map(|p| (&p.dtype, p.nullable()))
            .collect();
        let bytes = postcard::to_allocvec(&(types, &root))
            .expect("postcard encodes every plan, because plans have only plain data");
        PlanKey(bytes.into_boxed_slice())
    }
}

/// The key of a plan, from [`Plan::key`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct PlanKey(Box<[u8]>);

/// A parameter of a view.
///
/// A client sends a record parameter as one parameter for each field, such as `page.offset`
/// and `page.limit`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ParamDef {
    /// The name.
    pub name: String,
    /// The type of the values.
    pub dtype: DataType,
    /// The value for a viewport that does not set the parameter.
    pub default: Literal,
}

impl ParamDef {
    /// Creates the parameter `name` of type `dtype`, with the default `default`.
    #[must_use]
    pub fn new(name: impl Into<String>, dtype: DataType, default: impl Into<Literal>) -> Self {
        Self {
            name: name.into(),
            dtype,
            default: default.into(),
        }
    }

    /// Returns true if the parameter can be null. It can be null only when its default is
    /// null, so a client cannot set null for a parameter with another default.
    #[must_use]
    pub fn nullable(&self) -> bool {
        matches!(self.default, Literal::Null)
    }
}

/// One key of a sort.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SortKey {
    /// The value to sort by.
    pub expr: Expr,
    /// True to put the largest value first.
    pub descending: bool,
    /// True to put nulls after the other values.
    pub nulls_last: bool,
}

impl SortKey {
    /// Creates an ascending key, with nulls first.
    #[must_use]
    pub fn new(expr: impl Into<Expr>) -> Self {
        Self {
            expr: expr.into(),
            descending: false,
            nulls_last: false,
        }
    }

    /// Puts the largest value first.
    #[must_use]
    pub fn descending(mut self) -> Self {
        self.descending = true;
        self
    }

    /// Puts nulls after the other values.
    #[must_use]
    pub fn nulls_last(mut self) -> Self {
        self.nulls_last = true;
        self
    }
}

impl fmt::Display for SortKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.expr)?;
        if self.descending {
            f.write_str(" desc")?;
        }
        if self.nulls_last {
            f.write_str(" nulls_last")?;
        }
        Ok(())
    }
}

/// A table of a plan: a source, or an operation on an input table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Table {
    /// A source or a published node, by name.
    Source {
        /// The published name.
        name: String,
    },
    /// The rows where `predicate` is true.
    Filter {
        /// The input table.
        input: Box<Table>,
        /// The condition.
        predicate: Expr,
    },
    /// Only the columns of `exprs`.
    Select {
        /// The input table.
        input: Box<Table>,
        /// The output columns.
        exprs: Vec<Expr>,
    },
    /// The input columns, with the columns of `exprs` added or replaced.
    WithColumns {
        /// The input table.
        input: Box<Table>,
        /// The columns to add or replace.
        exprs: Vec<Expr>,
    },
    /// The input without `columns`.
    Drop {
        /// The input table.
        input: Box<Table>,
        /// The columns to remove.
        columns: Vec<String>,
    },
    /// The input with columns renamed.
    Rename {
        /// The input table.
        input: Box<Table>,
        /// Pairs of an old name and a new name.
        mapping: Vec<(String, String)>,
    },
    /// One row for each group of `keys`, with the aggregations `aggs`.
    GroupBy {
        /// The input table.
        input: Box<Table>,
        /// The group keys.
        keys: Vec<Expr>,
        /// The aggregations.
        aggs: Vec<Expr>,
    },
    /// The input, sorted by `by`.
    Sort {
        /// The input table.
        input: Box<Table>,
        /// The sort keys, most important first.
        by: Vec<SortKey>,
    },
    /// The rows `offset .. offset + len` of a sorted table.
    Slice {
        /// The sorted input table.
        input: Box<Table>,
        /// The first row.
        offset: Expr,
        /// The number of rows.
        len: Expr,
    },
    /// A lookup join. Each row of `input` meets the row of `right` whose key is the value of
    /// the column `on`.
    ///
    /// `right` keeps the key of its source, so each row of `input` meets one row of `right`
    /// at most. So the output has the key of `input`.
    Join {
        /// The left table.
        input: Box<Table>,
        /// The right table.
        right: Box<Table>,
        /// The string column of the left table that holds keys of the right table.
        on: String,
        /// What happens to a left row that meets no right row.
        how: JoinHow,
    },
}

/// What a join does with a left row that meets no right row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub enum JoinHow {
    /// The output does not have the row.
    #[default]
    Inner,
    /// The output has the row, with nulls in the right columns.
    Left,
}

/// Returns `source(name)`, the table of the source or published node `name`.
#[must_use]
pub fn source(name: impl Into<String>) -> Table {
    Table::Source { name: name.into() }
}

/// The builders, with the method names of Polars.
impl Table {
    /// Returns `self.filter(predicate)`.
    #[must_use]
    pub fn filter(self, predicate: impl Into<Expr>) -> Self {
        Self::Filter {
            input: Box::new(self),
            predicate: predicate.into(),
        }
    }

    /// Returns `self.select(exprs)`.
    #[must_use]
    pub fn select(self, exprs: impl IntoIterator<Item = Expr>) -> Self {
        Self::Select {
            input: Box::new(self),
            exprs: exprs.into_iter().collect(),
        }
    }

    /// Returns `self.with_columns(exprs)`.
    #[must_use]
    pub fn with_columns(self, exprs: impl IntoIterator<Item = Expr>) -> Self {
        Self::WithColumns {
            input: Box::new(self),
            exprs: exprs.into_iter().collect(),
        }
    }

    /// Returns `self.drop(columns)`.
    #[must_use]
    pub fn drop<S: Into<String>>(self, columns: impl IntoIterator<Item = S>) -> Self {
        Self::Drop {
            input: Box::new(self),
            columns: columns.into_iter().map(Into::into).collect(),
        }
    }

    /// Returns `self.rename(mapping)`, from pairs of an old name and a new name.
    #[must_use]
    pub fn rename<A: Into<String>, B: Into<String>>(
        self,
        mapping: impl IntoIterator<Item = (A, B)>,
    ) -> Self {
        Self::Rename {
            input: Box::new(self),
            mapping: mapping
                .into_iter()
                .map(|(a, b)| (a.into(), b.into()))
                .collect(),
        }
    }

    /// Starts `self.group_by(keys)`. Then call [`GroupBy::agg`].
    pub fn group_by(self, keys: impl IntoIterator<Item = Expr>) -> GroupBy {
        GroupBy {
            input: self,
            keys: keys.into_iter().collect(),
        }
    }

    /// Returns `self.sort(by, descending)`. `descending` has one entry for each key, or one
    /// entry for all the keys. Nulls come first.
    ///
    /// # Panics
    ///
    /// Panics if `descending` has more than one entry, but not one for each key. Polars raises
    /// an error in this case.
    #[must_use]
    pub fn sort(self, by: impl IntoIterator<Item = Expr>, descending: &[bool]) -> Self {
        let by: Vec<Expr> = by.into_iter().collect();
        assert!(
            descending.len() <= 1 || descending.len() == by.len(),
            "sort has {} keys and {} descending flags",
            by.len(),
            descending.len()
        );
        let by = by.into_iter().enumerate().map(|(i, expr)| {
            let descending = descending
                .get(i)
                .or(descending.first())
                .copied()
                .unwrap_or(false);
            SortKey {
                expr,
                descending,
                nulls_last: false,
            }
        });
        self.sort_by(by)
    }

    /// Returns the table sorted by the keys `by`, most important first.
    #[must_use]
    pub fn sort_by(self, by: impl IntoIterator<Item = SortKey>) -> Self {
        Self::Sort {
            input: Box::new(self),
            by: by.into_iter().collect(),
        }
    }

    /// Returns `self.slice(offset, len)` of a sorted table.
    #[must_use]
    pub fn slice(self, offset: impl Into<Expr>, len: impl Into<Expr>) -> Self {
        Self::Slice {
            input: Box::new(self),
            offset: offset.into(),
            len: len.into(),
        }
    }

    /// Returns `self.head(n)`, the first `n` rows of a sorted table.
    #[must_use]
    pub fn head(self, n: impl Into<Expr>) -> Self {
        self.slice(0, n)
    }

    /// Returns `self.join(right, on, how)`, a lookup join (see [`Table::Join`]).
    #[must_use]
    pub fn join(self, right: Self, on: impl Into<String>, how: JoinHow) -> Self {
        Self::Join {
            input: Box::new(self),
            right: Box::new(right),
            on: on.into(),
            how,
        }
    }
}

impl Table {
    /// Calls `f` on each expression of this table and of its inputs, and on each expression
    /// inside them (see [`Expr::walk_mut`]). `f` can change each expression in place.
    pub fn walk_exprs_mut<F: FnMut(&mut Expr)>(&mut self, f: &mut F) {
        match self {
            Self::Source { .. } => {}
            Self::Filter { input, predicate } => {
                input.walk_exprs_mut(f);
                predicate.walk_mut(f);
            }
            Self::Select { input, exprs } | Self::WithColumns { input, exprs } => {
                input.walk_exprs_mut(f);
                exprs.iter_mut().for_each(|e| e.walk_mut(f));
            }
            Self::Drop { input, .. } | Self::Rename { input, .. } => input.walk_exprs_mut(f),
            Self::GroupBy { input, keys, aggs } => {
                input.walk_exprs_mut(f);
                keys.iter_mut().chain(aggs).for_each(|e| e.walk_mut(f));
            }
            Self::Sort { input, by } => {
                input.walk_exprs_mut(f);
                by.iter_mut().for_each(|k| k.expr.walk_mut(f));
            }
            Self::Slice { input, offset, len } => {
                input.walk_exprs_mut(f);
                offset.walk_mut(f);
                len.walk_mut(f);
            }
            Self::Join { input, right, .. } => {
                input.walk_exprs_mut(f);
                right.walk_exprs_mut(f);
            }
        }
    }
}

/// `table.group_by(keys)`, before `agg`.
#[derive(Debug, Clone)]
#[must_use = "a `group_by` is not a table until you call `agg`"]
pub struct GroupBy {
    input: Table,
    keys: Vec<Expr>,
}

impl GroupBy {
    /// Returns the table with one row for each group, and the aggregations `aggs`.
    pub fn agg(self, aggs: impl IntoIterator<Item = Expr>) -> Table {
        Table::GroupBy {
            input: Box::new(self.input),
            keys: self.keys,
            aggs: aggs.into_iter().collect(),
        }
    }
}

/// Displays items with `, ` between them, with no allocation.
struct List<'a, T>(&'a [T]);

impl<T: fmt::Display> fmt::Display for List<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, item) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{item}")?;
        }
        Ok(())
    }
}

impl Table {
    fn write_tree(&self, f: &mut fmt::Formatter<'_>, depth: usize) -> fmt::Result {
        write!(f, "{:1$}", "", 2 * depth)?;
        let input = match self {
            Self::Source { name } => return writeln!(f, "SOURCE {name:?}"),
            Self::Filter { input, predicate } => {
                writeln!(f, "FILTER {predicate}")?;
                input
            }
            Self::Select { input, exprs } => {
                writeln!(f, "SELECT [{}]", List(exprs))?;
                input
            }
            Self::WithColumns { input, exprs } => {
                writeln!(f, "WITH_COLUMNS [{}]", List(exprs))?;
                input
            }
            Self::Drop { input, columns } => {
                writeln!(f, "DROP [{}]", List(columns))?;
                input
            }
            Self::Rename { input, mapping } => {
                f.write_str("RENAME [")?;
                for (i, (from, to)) in mapping.iter().enumerate() {
                    let sep = if i > 0 { ", " } else { "" };
                    write!(f, "{sep}{from} -> {to}")?;
                }
                writeln!(f, "]")?;
                input
            }
            Self::GroupBy { input, keys, aggs } => {
                writeln!(f, "GROUP_BY [{}] AGG [{}]", List(keys), List(aggs))?;
                input
            }
            Self::Sort { input, by } => {
                writeln!(f, "SORT BY [{}]", List(by))?;
                input
            }
            Self::Slice { input, offset, len } => {
                writeln!(f, "SLICE offset={offset} len={len}")?;
                input
            }
            Self::Join {
                input,
                right,
                on,
                how,
            } => {
                writeln!(f, "JOIN {how:?} ON {on:?}")?;
                input.write_tree(f, depth + 1)?;
                return right.write_tree(f, depth + 1);
            }
        };
        input.write_tree(f, depth + 1)
    }
}

/// The table as a tree, root first, as `explain()` in Polars prints it.
impl fmt::Display for Table {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.write_tree(f, 0)
    }
}
