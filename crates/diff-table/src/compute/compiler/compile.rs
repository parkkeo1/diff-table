//! Compiles checked plans to differential dataflow.
//!
//! The row operations (`filter`, `select`, `with_columns`, `drop`, and `rename`) are fused.
//! The compiler replaces each column reference with the expression that computes the column,
//! so a chain of row operations becomes one row program over the input row, with no rows in
//! between. A source is read in place, from its arrangement.

use std::collections::HashMap;
use std::fmt;
use std::rc::Rc;

use crate::data::{DataType, Dictionaries, Encoding, Field, Layout, RowWriter, Schema};
use crate::plan::{
    AggFn, BinaryOp, BindingId, Catalog, Checker, ErrorKind, Expr, ExprContext, JoinHow, Literal,
    Plan, PlanError, SortKey, Table, TableType,
};
use differential_dataflow::collection::VecCollection;
use differential_dataflow::operators::arrange::arrangement::Arranged;

use super::agg::{AggPlan, Contributor, Finisher, Slot, aggregate};
use super::cross::{Bindings, Guarded, RowLogic, cross};
use super::dicts::{DictCache, DictSlot, PlanDicts};
use super::eval::{CExpr, Input, Read, V, Write, read_of, write, write_of};
use super::join::{Concat, JoinKind, OnValue, join};
use super::page::{PageSpec, Reader, SortSpec, page};
use crate::compute::fault::Fault;
use crate::compute::trace::{Diff, Row, RowTrace, Rows, Time, arrange_rows};

/// A node that a plan can read: its arrangement of rows and its schema.
pub(crate) struct InputNode<'s> {
    /// The rows of the node, by key.
    pub(crate) arranged: Arranged<'s, RowTrace>,
    /// The columns of the rows.
    pub(crate) schema: Schema,
}

impl fmt::Debug for InputNode<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InputNode")
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

/// The rows of a compiled plan.
pub(crate) enum Output<'s> {
    /// The plan only reads an input node, so its rows are the arrangement of that node, with
    /// no copy.
    Arranged(Arranged<'s, RowTrace>),
    /// New rows, which the node host arranges.
    Rows(Rows<'s>),
}

/// A compiled plan: its rows, and how to read them.
pub(crate) struct Compiled<'s> {
    /// The rows. If `bound`, each key starts with the 8-byte big-endian ID of its binding.
    pub(crate) output: Output<'s>,
    /// True if the rows of each binding are separate (see `output`).
    pub(crate) bound: bool,
    /// The type of the output.
    pub(crate) ty: TableType,
    /// The encoding of each output column, in the order of the fields.
    pub(crate) encodings: Vec<Encoding>,
}

impl fmt::Debug for Compiled<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Compiled")
            .field("bound", &self.bound)
            .field("ty", &self.ty)
            .field("encodings", &self.encodings)
            .finish_non_exhaustive()
    }
}

impl Compiled<'_> {
    /// Returns the schema of the output.
    ///
    /// # Panics
    ///
    /// Panics if the compiler made an encoding that does not fit its type, which is a bug.
    pub(crate) fn schema(&self) -> Schema {
        let columns = self
            .ty
            .fields
            .iter()
            .zip(&self.encodings)
            .map(|(f, e)| crate::data::Column {
                field: f.clone(),
                encoding: e.clone(),
            })
            .collect();
        Schema::new(columns).expect("the compiler makes encodings that fit their types")
    }
}

/// Why a plan does not compile.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum CompileError {
    /// The plan is not valid.
    #[error(transparent)]
    Plan(#[from] PlanError),
    /// The plan reads a node that does not run on this worker.
    #[error("the node {0:?} does not run")]
    NotRunning(String),
    /// The plan reads a node with parameters. The rows of such a node belong to the bindings
    /// of each session, so no other node can read them.
    #[error("the node {0:?} has parameters, so a plan cannot read it")]
    ReadsBound(String),
    /// The plan is valid, but the compiler does not support it yet.
    #[error("{at}: {what} is not supported yet")]
    NotYet {
        /// The place in the plan.
        at: String,
        /// What is not supported.
        what: String,
    },
}

fn not_yet(at: &str, what: &str) -> CompileError {
    CompileError::NotYet {
        at: at.to_string(),
        what: what.to_string(),
    }
}

fn plan_err(at: &str, kind: ErrorKind) -> CompileError {
    CompileError::Plan(PlanError {
        at: at.to_string(),
        kind,
    })
}

/// Checks and compiles `view`, which reads the nodes `inputs`. A view that reads parameters
/// needs its `bindings`. The dictionaries of the columns are in `dicts`. The row logic of the
/// view runs inside `fault`.
///
/// # Errors
///
/// Returns an error if the plan is not valid, if it reads a node that does not run, or if the
/// compiler does not support it yet.
pub(crate) fn compile<'s>(
    view: &Plan,
    inputs: &HashMap<String, InputNode<'s>>,
    bindings: Option<&Bindings<'s>>,
    dicts: &Dictionaries,
    fault: &Fault,
) -> Result<Compiled<'s>, CompileError> {
    let catalog: Catalog = inputs
        .iter()
        .map(|(name, n)| {
            let fields = n.schema.columns().iter().map(|c| c.field.clone()).collect();
            (name.clone(), fields)
        })
        .collect();
    // A join moves only the left columns that the plan reads after it.
    let view = &view.pruned(&catalog)?;
    let mut c = Compiler {
        checker: Checker::new(view, &catalog)?,
        inputs,
        dicts,
        plan_dicts: PlanDicts::default(),
        fault: fault.clone(),
        slots: None,
        bindings: bindings.cloned(),
        param_types: view.params.iter().map(|p| p.dtype.clone()).collect(),
    };
    let node = c.node(&view.root)?;
    c.finish(node)
}

/// The base rows of a node.
enum Base<'s> {
    Arranged(Arranged<'s, RowTrace>),
    Rows(Rows<'s>),
}

/// A table: base rows, and the fused row operations on them that do not run yet.
struct Node<'s> {
    base: Base<'s>,
    /// The encodings of the base rows.
    base_encodings: Vec<Encoding>,
    ty: TableType,
    /// For each column of `ty`, how to compute it from a base row.
    outputs: Vec<CExpr>,
    /// The encoding of each column of `ty`.
    encodings: Vec<Encoding>,
    /// A base row passes when all of these are true.
    filters: Vec<CExpr>,
    /// True if the outputs are the base row as it is.
    identity: bool,
    /// True if each base key starts with the 8-byte ID of a binding.
    bound: bool,
}

/// The row program of a node: it filters each base row and writes the output row.
///
/// Each worker has its own copy, with its own buffers and its own dictionary cache. So a row
/// allocates only its output row.
#[derive(Debug)]
struct Program {
    layout: Layout,
    /// The columns that the filters and the outputs read, for `Layout::spans_of`.
    cols: Vec<usize>,
    filters: Vec<CExpr>,
    outputs: Vec<(CExpr, Write)>,
    cache: DictCache,
    spans: Vec<Option<(usize, usize)>>,
    writer: RowWriter,
}

impl Program {
    /// Runs the program on `row`. Returns the output row, or `None` if the row does not pass
    /// the filters.
    fn run(&mut self, row: &[u8], params: &[V<'_>]) -> Option<Row> {
        let Program {
            layout,
            cols,
            filters,
            outputs,
            cache,
            spans,
            writer,
        } = self;
        layout.spans_of(row, cols, spans);
        let input = Input {
            row,
            spans,
            slots: &[],
            params,
        };
        if !filters
            .iter()
            .all(|f| f.eval(input, cache) == V::Bool(true))
        {
            return None;
        }
        writer.clear();
        for (e, out) in outputs.iter() {
            let v = e.eval(input, cache);
            write(writer, &v, out, cache);
        }
        Some(Row::from(writer.finish()))
    }
}

impl RowLogic for Program {
    type Out = (Vec<u8>, Row);

    fn apply(
        &mut self,
        prefix: Option<BindingId>,
        key: &[u8],
        row: &[u8],
        params: &[V<'static>],
    ) -> Option<Self::Out> {
        let out = self.run(row, params)?;
        let key = match prefix {
            Some(id) => [&id.get().to_be_bytes()[..], key].concat(),
            None => key.to_vec(),
        };
        Some((key, out))
    }

    fn apply_owned(&mut self, key: Vec<u8>, row: &[u8]) -> Option<Self::Out> {
        Some((key, self.run(row, &[])?))
    }
}

struct Compiler<'a, 's> {
    checker: Checker<'a>,
    inputs: &'a HashMap<String, InputNode<'s>>,
    dicts: &'a Dictionaries,
    plan_dicts: PlanDicts,
    fault: Fault,
    /// The slots of the `agg()` expression that compiles now, if any.
    slots: Option<Vec<Slot>>,
    bindings: Option<Bindings<'s>>,
    /// The types of the parameters of the view, in order.
    param_types: Rc<[DataType]>,
}

impl<'s> Compiler<'_, 's> {
    /// Returns how to read a column with the encoding `encoding` and the type `dtype`.
    fn read(
        &mut self,
        encoding: &Encoding,
        dtype: &DataType,
        at: &str,
    ) -> Result<Read, CompileError> {
        let slot = self.dict_slot(encoding, at)?;
        Ok(read_of(encoding, dtype, slot))
    }

    /// Returns the slot of the dictionary of a `Dict` column.
    fn dict_slot(
        &mut self,
        encoding: &Encoding,
        at: &str,
    ) -> Result<Option<DictSlot>, CompileError> {
        match encoding {
            Encoding::Dict(id) => {
                self.plan_dicts
                    .slot(*id, self.dicts)
                    .map(Some)
                    .ok_or_else(|| {
                        not_yet(
                            at,
                            &format!("the dictionary {id}, which this process does not have,"),
                        )
                    })
            }
            _ => Ok(None),
        }
    }

    /// Makes the row program of `node`.
    fn program(&mut self, node: &Node<'_>) -> Result<Program, CompileError> {
        let mut outputs = Vec::with_capacity(node.outputs.len());
        for (e, enc) in node.outputs.iter().zip(&node.encodings) {
            let slot = self.dict_slot(enc, "output")?;
            outputs.push((e.clone(), write_of(enc, slot)));
        }
        let cols = CExpr::cols_of(node.filters.iter().chain(node.outputs.iter()));
        Ok(Program {
            layout: Layout::new(node.base_encodings.clone()),
            cols,
            filters: node.filters.clone(),
            outputs,
            cache: self.plan_dicts.cache(),
            spans: Vec::new(),
            writer: RowWriter::new(node.outputs.len()),
        })
    }

    /// Runs the pending row operations of `node`, and returns its rows.
    fn finish(&mut self, node: Node<'s>) -> Result<Compiled<'s>, CompileError> {
        let crossing = node
            .filters
            .iter()
            .chain(&node.outputs)
            .any(CExpr::uses_params);
        let output = match node.base {
            Base::Arranged(ref a) if node.identity => Output::Arranged(a.clone()),
            Base::Rows(ref r) if node.identity => Output::Rows(r.clone()),
            _ => {
                let program = self.program(&node)?;
                Output::Rows(self.map_rows(node.base, node.bound, crossing, program))
            }
        };
        Ok(Compiled {
            output,
            bound: node.bound || crossing,
            ty: node.ty,
            encodings: node.encodings,
        })
    }

    /// Runs `logic` on each row of `base`, inside the fault of the view. If `crossing`, it runs
    /// once for each pair of a row and a binding (see [`cross`]). If `bound`, the keys of
    /// `base` start with a binding ID.
    fn map_rows<L: RowLogic>(
        &self,
        base: Base<'s>,
        bound: bool,
        crossing: bool,
        logic: L,
    ) -> VecCollection<'s, Time, L::Out, Diff> {
        let mut logic = Guarded {
            logic,
            fault: self.fault.clone(),
        };
        if crossing {
            let bindings = self
                .bindings
                .as_ref()
                .expect("a plan with parameters compiles only with bindings");
            let arranged = match base {
                Base::Arranged(a) => a,
                Base::Rows(r) => arrange_rows(r, "CrossRows"),
            };
            let types = Rc::clone(&self.param_types);
            return cross(arranged, bindings, types, bound, logic, self.fault.clone());
        }
        match base {
            Base::Arranged(a) => {
                a.flat_map_ref(move |key: &[u8], row: &Row| logic.apply(None, key, row, &[]))
            }
            Base::Rows(r) => r.flat_map(move |(key, row)| logic.apply_owned(key, &row)),
        }
    }

    /// Returns the column expressions of a node whose outputs are its base row.
    fn columns(
        &mut self,
        fields: &[Field],
        encodings: &[Encoding],
    ) -> Result<Vec<CExpr>, CompileError> {
        fields
            .iter()
            .zip(encodings)
            .enumerate()
            .map(|(col, (f, e))| {
                Ok(CExpr::Col {
                    col,
                    read: self.read(e, &f.dtype, &f.name)?,
                })
            })
            .collect()
    }

    fn node(&mut self, t: &Table) -> Result<Node<'s>, CompileError> {
        let ty = self.checker.table(t)?;
        match t {
            Table::Source { name } => {
                let input = self
                    .inputs
                    .get(name)
                    .ok_or_else(|| CompileError::NotRunning(name.clone()))?;
                let encodings = input.schema.encodings();
                let outputs = self.columns(&ty.fields, &encodings)?;
                Ok(Node {
                    base: Base::Arranged(input.arranged.clone()),
                    base_encodings: encodings.clone(),
                    ty,
                    outputs,
                    encodings,
                    filters: Vec::new(),
                    identity: true,
                    bound: false,
                })
            }
            Table::Filter { input, predicate } => {
                let mut n = self.node(input)?;
                let p = self.expr(predicate, &n, "filter")?;
                n.filters.push(p);
                n.identity = false;
                n.ty = ty;
                Ok(n)
            }
            Table::Select { input, exprs } => {
                let mut n = self.node(input)?;
                let mut outputs = Vec::with_capacity(exprs.len());
                let mut encodings = Vec::with_capacity(exprs.len());
                for (i, (e, f)) in exprs.iter().zip(&ty.fields).enumerate() {
                    let c = self.expr(e, &n, &format!("select[{i}]"))?;
                    encodings.push(encoding_of(&c, &f.dtype, &n.base_encodings));
                    outputs.push(c);
                }
                n.outputs = outputs;
                n.encodings = encodings;
                n.ty = ty;
                n.identity = false;
                Ok(n)
            }
            Table::WithColumns { input, exprs } => {
                let mut n = self.node(input)?;
                let mut added = Vec::with_capacity(exprs.len());
                for (i, e) in exprs.iter().enumerate() {
                    let at = format!("with_columns[{i}]");
                    let name = self
                        .checker
                        .expr(e, &n.ty.fields, ExprContext::Row)
                        .map_err(|kind| plan_err(&at, kind))?
                        .name;
                    added.push((name, self.expr(e, &n, &at)?));
                }
                for (name, e) in added {
                    match n.ty.fields.iter().position(|f| f.name == name) {
                        Some(i) => n.outputs[i] = e,
                        None => n.outputs.push(e),
                    }
                }
                n.encodings = n
                    .outputs
                    .iter()
                    .zip(&ty.fields)
                    .map(|(e, f)| encoding_of(e, &f.dtype, &n.base_encodings))
                    .collect();
                n.ty = ty;
                n.identity = false;
                Ok(n)
            }
            Table::Drop { input, columns } => {
                let mut n = self.node(input)?;
                let keep: Vec<bool> =
                    n.ty.fields
                        .iter()
                        .map(|f| !columns.contains(&f.name))
                        .collect();
                let mut keep_iter = keep.iter();
                n.outputs
                    .retain(|_| *keep_iter.next().expect("one flag for each column"));
                let mut keep_iter = keep.iter();
                n.encodings
                    .retain(|_| *keep_iter.next().expect("one flag for each column"));
                n.ty = ty;
                n.identity = false;
                Ok(n)
            }
            Table::Rename { input, .. } => {
                let mut n = self.node(input)?;
                n.ty = ty;
                Ok(n)
            }
            Table::GroupBy { input, keys, aggs } => {
                let n = self.node(input)?;
                self.group_by(n, keys, aggs, ty)
            }
            Table::Sort { .. } => Err(not_yet(
                "sort",
                "a sort with no slice, because the rank of each row changes on each insert,",
            )),
            Table::Slice { input, offset, len } => {
                let Table::Sort { input: sorted, by } = input.as_ref() else {
                    return Err(not_yet("slice", "a row operation between sort and slice"));
                };
                let n = self.node(sorted)?;
                self.slice(n, by, offset, len, ty)
            }
            Table::Join {
                input,
                right,
                on,
                how,
            } => {
                let left = self.node(input)?;
                let right = self.node(right)?;
                self.join(left, right, on, *how, ty)
            }
        }
    }

    /// Compiles `group_by(keys).agg(aggs)` over `n`, whose type is `ty`.
    fn group_by(
        &mut self,
        n: Node<'s>,
        keys: &[Expr],
        aggs: &[Expr],
        ty: TableType,
    ) -> Result<Node<'s>, CompileError> {
        let mut encodings = Vec::with_capacity(ty.fields.len());
        let mut key_exprs = Vec::with_capacity(keys.len());
        for (i, (k, f)) in keys.iter().zip(&ty.fields).enumerate() {
            let at = format!("group_by.keys[{i}]");
            let e = self.expr(k, &n, &at)?;
            let encoding = encoding_of(&e, &f.dtype, &n.base_encodings);
            let slot = self.dict_slot(&encoding, &at)?;
            key_exprs.push((e, write_of(&encoding, slot)));
            encodings.push(encoding);
        }
        self.slots = Some(Vec::new());
        let mut post = Vec::with_capacity(aggs.len());
        for (i, (a, f)) in aggs.iter().zip(&ty.fields[keys.len()..]).enumerate() {
            let at = format!("group_by.aggs[{i}]");
            let e = self.expr(a, &n, &at)?;
            // A min, max, first, or last keeps the encoding of its input, so a dictionary
            // column stays a dictionary column.
            let slots = self.slots.as_ref().expect("set above");
            let encoding = match &e {
                CExpr::Slot(j) => match &slots[*j] {
                    Slot::Agg {
                        func: AggFn::Min | AggFn::Max | AggFn::First | AggFn::Last,
                        encoding,
                        ..
                    } => encoding.clone(),
                    _ => Encoding::of(&f.dtype),
                },
                _ => Encoding::of(&f.dtype),
            };
            let slot = self.dict_slot(&encoding, &at)?;
            post.push((e, write_of(&encoding, slot)));
            encodings.push(encoding);
        }
        let plan = AggPlan::new(self.slots.take().expect("set above"));
        if post.iter().any(|(e, _)| e.uses_params()) {
            return Err(not_yet(
                "group_by.aggs",
                "a parameter in agg() outside an aggregation",
            ));
        }

        // Make the caches after all the dictionaries of the node have their slots.
        let reads: Vec<&CExpr> = n
            .filters
            .iter()
            .chain(key_exprs.iter().map(|(e, _)| e))
            .chain(plan.inputs())
            .collect();
        let crossing = reads.iter().any(|e| e.uses_params());
        let bound = n.bound || crossing;
        let contributor = Contributor {
            layout: Layout::new(n.base_encodings.clone()),
            cols: CExpr::cols_of(reads.iter().copied()),
            filters: n.filters.clone(),
            keys: key_exprs,
            plan: plan.clone(),
            cache: self.plan_dicts.cache(),
            spans: Vec::new(),
            key_writer: RowWriter::new(keys.len()),
            scratch: RowWriter::new(1),
            bound: n.bound,
        };
        let finisher = Finisher {
            key_layout: Layout::new(encodings[..keys.len()].to_vec()),
            keys: keys.len(),
            post,
            cache: self.plan_dicts.cache(),
            writer: RowWriter::new(encodings.len()),
            spans: Vec::new(),
            bound,
        };
        let contributions = self.map_rows(n.base, n.bound, crossing, contributor);
        let rows = aggregate(contributions, plan, finisher, self.fault.clone());
        let outputs = self.columns(&ty.fields, &encodings)?;
        Ok(Node {
            base: Base::Rows(rows),
            base_encodings: encodings.clone(),
            ty,
            outputs,
            encodings,
            filters: Vec::new(),
            identity: true,
            bound,
        })
    }

    /// Runs the pending row operations of `n`, and returns a node whose rows are the result.
    fn materialize(&mut self, n: Node<'s>) -> Result<Node<'s>, CompileError> {
        let compiled = self.finish(n)?;
        let base = match compiled.output {
            Output::Arranged(a) => Base::Arranged(a),
            Output::Rows(r) => Base::Rows(r),
        };
        let outputs = self.columns(&compiled.ty.fields, &compiled.encodings)?;
        Ok(Node {
            base,
            base_encodings: compiled.encodings.clone(),
            ty: compiled.ty,
            outputs,
            encodings: compiled.encodings,
            filters: Vec::new(),
            identity: true,
            bound: compiled.bound,
        })
    }

    /// Compiles `sort(by).slice(offset, len)` over `n`, whose type is `ty`.
    ///
    /// When the row operations of `n` read no parameter, the page sorts the base rows of `n`,
    /// and the operations run after it, on the rows of the page only. So the page keeps
    /// pointers to the shared base rows, and a change outside the page costs no projection.
    /// Otherwise, the operations run first, once for each binding.
    fn slice(
        &mut self,
        n: Node<'s>,
        by: &[SortKey],
        offset: &Expr,
        len: &Expr,
        ty: TableType,
    ) -> Result<Node<'s>, CompileError> {
        let reads_params = n.filters.iter().chain(&n.outputs).any(CExpr::uses_params);
        let mut n = if reads_params {
            self.materialize(n)?
        } else {
            n
        };
        let mut keys = Vec::with_capacity(by.len());
        for (i, k) in by.iter().enumerate() {
            let at = format!("sort.by[{i}]");
            let e = self.expr(&k.expr, &n, &at)?;
            if e.uses_params() {
                return Err(not_yet(&at, "a parameter in a sort key"));
            }
            let dtype = self
                .checker
                .expr(&k.expr, &n.ty.fields, ExprContext::Row)
                .map_err(|kind| plan_err(&at, kind))?
                .dtype;
            let encoding = encoding_of(&e, &dtype, &n.base_encodings);
            let slot = self.dict_slot(&encoding, &at)?;
            keys.push(SortSpec {
                expr: e,
                write: write_of(&encoding, slot),
                descending: k.descending,
                nulls_last: k.nulls_last,
            });
        }
        let offset = self.expr(offset, &n, "slice.offset")?;
        let len = self.expr(len, &n, "slice.len")?;
        let per_binding = n.bound || offset.uses_params() || len.uses_params();
        let filters = std::mem::take(&mut n.filters);
        let spec = PageSpec {
            cols: CExpr::cols_of(filters.iter().chain(keys.iter().map(|k| &k.expr))),
            keys,
            filters,
            offset,
            len,
            layout: Layout::new(n.base_encodings.clone()),
            types: Rc::clone(&self.param_types),
            input_bound: n.bound,
            per_binding,
        };
        // The page shows the outputs of `n`, which it computes only for the rows it sends.
        let mut show = (!n.identity).then(|| self.program(&n)).transpose()?;
        let readers = [(); 2].map(|()| Reader {
            cache: self.plan_dicts.cache(),
            spans: Vec::new(),
        });
        let arranged = match n.base {
            Base::Arranged(a) => a,
            Base::Rows(r) => arrange_rows(r, "PageRows"),
        };
        let show = move |row: &Row| match show.as_mut() {
            Some(program) => program.run(row, &[]),
            None => Some(Row::clone(row)),
        };
        let rows = page(
            arranged,
            self.bindings.as_ref(),
            spec,
            readers,
            show,
            &self.fault,
        );
        let outputs = self.columns(&ty.fields, &n.encodings)?;
        Ok(Node {
            base: Base::Rows(rows),
            base_encodings: n.encodings.clone(),
            ty,
            outputs,
            encodings: n.encodings,
            filters: Vec::new(),
            identity: true,
            bound: per_binding,
        })
    }

    /// Compiles `left.join(right, on, how)`, whose type is `ty` (see [`join`]).
    fn join(
        &mut self,
        left: Node<'s>,
        mut right: Node<'s>,
        on: &str,
        how: JoinHow,
        ty: TableType,
    ) -> Result<Node<'s>, CompileError> {
        let reads_params =
            |n: &Node<'_>| n.filters.iter().chain(&n.outputs).any(CExpr::uses_params);
        if left.bound || right.bound || reads_params(&left) || reads_params(&right) {
            return Err(not_yet("join", "a parameter before a join"));
        }
        // The output has no right column with the name of the join column.
        if let Some(i) = right.ty.fields.iter().position(|f| f.name == on) {
            right.ty.fields.remove(i);
            right.outputs.remove(i);
            right.encodings.remove(i);
            right.identity = false;
        }
        let on_col = left
            .ty
            .fields
            .iter()
            .position(|f| f.name == on)
            .ok_or_else(|| plan_err("join", ErrorKind::UnknownColumn(on.to_string())))?;
        let on_dtype = left.ty.fields[on_col].dtype.clone();
        let left = self.materialize(left)?;
        let right = self.materialize(right)?;
        let left_encodings = left.encodings.clone();
        let right_encodings = right.encodings.clone();
        let read = self.read(&left_encodings[on_col], &on_dtype, on)?;
        let mut on_value = OnValue {
            layout: Layout::new(left_encodings.clone()),
            col: on_col,
            read,
            cache: self.plan_dicts.cache(),
        };
        let fault = self.fault.clone();
        let left_rows = match left.base {
            Base::Arranged(a) => {
                a.as_collection(|key: &[u8], row: &Row| (key.to_vec(), Row::clone(row)))
            }
            Base::Rows(r) => r,
        };
        let by_value = left_rows.clone().flat_map(move |(key, row)| {
            let value = fault.run(|| on_value.get(&row)).flatten()?;
            Some((value, (key, row)))
        });
        let right_rows = match right.base {
            Base::Arranged(a) => {
                a.as_collection(|key: &[u8], row: &Row| (key.to_vec(), Row::clone(row)))
            }
            Base::Rows(r) => r,
        };
        let concat = [(); 2].map(|()| {
            Concat::new(
                Layout::new(left_encodings.clone()),
                Layout::new(right_encodings.clone()),
            )
        });
        let kind = match how {
            JoinHow::Inner => JoinKind::Inner,
            JoinHow::Left => JoinKind::Left { all: left_rows },
        };
        let rows = join(by_value, kind, right_rows, concat, &self.fault);
        let encodings: Vec<Encoding> = left_encodings.into_iter().chain(right_encodings).collect();
        let outputs = self.columns(&ty.fields, &encodings)?;
        Ok(Node {
            base: Base::Rows(rows),
            base_encodings: encodings.clone(),
            ty,
            outputs,
            encodings,
            filters: Vec::new(),
            identity: true,
            bound: false,
        })
    }

    /// Returns the slot of the aggregation `func` of `input`, an expression over one row of `n`.
    fn agg_slot(
        &mut self,
        func: AggFn,
        input: &Expr,
        n: &Node<'_>,
        at: &str,
    ) -> Result<Slot, CompileError> {
        let dtype = self
            .checker
            .expr(input, &n.ty.fields, ExprContext::Row)
            .map_err(|kind| plan_err(at, kind))?
            .dtype;
        let input = self.expr(input, n, at)?;
        let encoding = encoding_of(&input, &dtype, &n.base_encodings);
        let slot = self.dict_slot(&encoding, at)?;
        Ok(Slot::Agg {
            func,
            int: dtype.is_integer() || dtype == DataType::Boolean,
            read: read_of(&encoding, &dtype, slot),
            write: write_of(&encoding, slot),
            encoding,
            input,
        })
    }

    /// Compiles the expression `e` over the outputs of `n`.
    fn expr(&mut self, e: &Expr, n: &Node<'_>, at: &str) -> Result<CExpr, CompileError> {
        let dtype = |c: &Self, e: &Expr| {
            let ctx = if c.slots.is_some() {
                ExprContext::AggOuter
            } else {
                ExprContext::Row
            };
            c.checker
                .expr(e, &n.ty.fields, ctx)
                .map(|t| t.dtype)
                .map_err(|kind| plan_err(at, kind))
        };
        Ok(match e {
            Expr::Col(name) => {
                let i =
                    n.ty.fields
                        .iter()
                        .position(|f| &f.name == name)
                        .ok_or_else(|| plan_err(at, ErrorKind::UnknownColumn(name.clone())))?;
                n.outputs[i].clone()
            }
            Expr::Lit(l) => CExpr::Lit(lit(l)),
            Expr::Param(name) => {
                if self.bindings.is_none() {
                    return Err(not_yet(at, "a parameter in a plan with no bindings"));
                }
                let i = self
                    .checker
                    .param_index(name)
                    .ok_or_else(|| plan_err(at, ErrorKind::UnknownParam(name.clone())))?;
                CExpr::Param(i)
            }
            Expr::Len => {
                let slots = self.slots.as_mut().ok_or_else(|| outside_agg(at))?;
                slots.push(Slot::Len);
                CExpr::Slot(slots.len() - 1)
            }
            Expr::Agg { func, expr } => {
                // The input of an aggregation is an expression over one row.
                let slots = self.slots.take().ok_or_else(|| outside_agg(at))?;
                let slot = self.agg_slot(*func, expr, n, at);
                let slots = self.slots.insert(slots);
                slots.push(slot?);
                CExpr::Slot(slots.len() - 1)
            }
            Expr::Alias { expr, .. } => self.expr(expr, n, at)?,
            Expr::Binary { left, op, right } => {
                let lt = dtype(self, left)?;
                let rt = dtype(self, right)?;
                let l = self.expr(left, n, at)?;
                let r = self.expr(right, n, at)?;
                let b = self.binary(*op, l, &lt, r, &rt, at)?;
                wrap32(b, &dtype(self, e)?)
            }
            Expr::Not(x) => CExpr::Not(Box::new(self.expr(x, n, at)?)),
            Expr::Neg(x) => wrap32(CExpr::Neg(Box::new(self.expr(x, n, at)?)), &dtype(self, e)?),
            Expr::IsNull(x) => CExpr::IsNull {
                expr: Box::new(self.expr(x, n, at)?),
                negate: false,
            },
            Expr::IsNotNull(x) => CExpr::IsNull {
                expr: Box::new(self.expr(x, n, at)?),
                negate: true,
            },
            Expr::FillNull { expr, value } => CExpr::FillNull {
                expr: Box::new(self.expr(expr, n, at)?),
                value: Box::new(self.expr(value, n, at)?),
            },
            Expr::When {
                predicate,
                then,
                otherwise,
            } => CExpr::When {
                predicate: Box::new(self.expr(predicate, n, at)?),
                then: Box::new(self.expr(then, n, at)?),
                otherwise: Box::new(self.expr(otherwise, n, at)?),
            },
            Expr::Cast { expr, dtype: to } => CExpr::Cast {
                from: dtype(self, expr)?,
                expr: Box::new(self.expr(expr, n, at)?),
                to: to.clone(),
            },
            Expr::Dt { expr, part } => CExpr::Dt {
                from: dtype(self, expr)?,
                expr: Box::new(self.expr(expr, n, at)?),
                part: *part,
            },
        })
    }

    /// Compiles a binary operation. A comparison of a dictionary column with a string literal
    /// compares IDs, and a comparison of an enum with a string literal compares indexes. Both
    /// find the ID or index once, when the plan compiles.
    fn binary(
        &mut self,
        op: BinaryOp,
        l: CExpr,
        lt: &DataType,
        r: CExpr,
        rt: &DataType,
        at: &str,
    ) -> Result<CExpr, CompileError> {
        let eq = matches!(op, BinaryOp::Eq | BinaryOp::NotEq);
        // Put a literal on the right. Only comparisons swap, and an ordering flips.
        let (l, lt, r, op) = match (&l, &r) {
            (CExpr::Lit(V::Str(_)), _) if op.is_comparison() => (r, rt, l, flip(op)),
            _ => (l, lt, r, op),
        };
        Ok(match (l, r) {
            (
                CExpr::Col {
                    col,
                    read: Read::Dict(slot),
                },
                CExpr::Lit(V::Str(text)),
            ) if eq => {
                let id = self.plan_dicts.get(slot).intern(&text).map_err(|e| {
                    not_yet(
                        at,
                        &format!("a comparison while the dictionary fails ({e})"),
                    )
                })?;
                CExpr::DictEq {
                    col,
                    id,
                    negate: op == BinaryOp::NotEq,
                }
            }
            (l, CExpr::Lit(V::Str(text))) if matches!(lt, DataType::Enum(_)) => {
                let DataType::Enum(symbols) = lt else {
                    unreachable!("the guard matched an enum")
                };
                let index = symbols.iter().position(|s| s.as_bytes() == text.as_ref());
                // The checker rejects a string that is not a symbol of the enum.
                let i = index.ok_or_else(|| {
                    plan_err(
                        at,
                        ErrorKind::UnknownSymbol(String::from_utf8_lossy(&text).into_owned()),
                    )
                })?;
                CExpr::Binary {
                    op,
                    left: Box::new(l),
                    right: Box::new(CExpr::Lit(V::Int(
                        i64::try_from(i).expect("an enum has fewer than 2^63 symbols"),
                    ))),
                }
            }
            (l, r) => CExpr::Binary {
                op,
                left: Box::new(l),
                right: Box::new(r),
            },
        })
    }
}

/// Wraps the integer result of an `Int32` operation to 32 bits.
fn wrap32(e: CExpr, dtype: &DataType) -> CExpr {
    if *dtype == DataType::Int32 {
        CExpr::Wrap32(Box::new(e))
    } else {
        e
    }
}

/// The checker allows aggregations only in `agg()`, so this error is a bug in the checker.
fn outside_agg(at: &str) -> CompileError {
    not_yet(at, "an aggregation outside agg()")
}

/// Returns the operation with its operands swapped: `a < b` is `b > a`.
fn flip(op: BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::LtEq => BinaryOp::GtEq,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::GtEq => BinaryOp::LtEq,
        op => op,
    }
}

/// Returns the encoding of the value of `e`, which has the type `dtype`. A column keeps the
/// encoding of the base row, so a dictionary column stays a dictionary column. A computed
/// value gets the default encoding of its type.
fn encoding_of(e: &CExpr, dtype: &DataType, base: &[Encoding]) -> Encoding {
    match e {
        CExpr::Col { col, .. } => base[*col].clone(),
        _ => Encoding::of(dtype),
    }
}

fn lit(l: &Literal) -> V<'static> {
    match l {
        Literal::Null => V::Null,
        Literal::Boolean(b) => V::Bool(*b),
        Literal::Int(i) => V::Int(*i),
        Literal::Float(f) => V::Float(*f),
        Literal::String(s) => V::Str(s.as_bytes().to_vec().into()),
    }
}
