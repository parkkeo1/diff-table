//! Base nodes: the source nodes and built-in dataflows that every worker group builds when a
//! generation starts.
//!
//! An application lists its base nodes in [`BaseNodes`]. Base node `i` is node `i` of the
//! cluster, and the other nodes of the graph get the IDs after them. Every worker group of a
//! cluster must list the same base nodes, with the same names and schemas, in the same order.
//!
//! A **built-in dataflow** is a node that the application writes in Rust, with the operators of
//! timely and differential dataflow. It reads the arrangements of earlier base nodes, and it
//! gives an arrangement of rows by key. To the rest of the graph, it looks like any other
//! node: it has a published name and a schema, and plans read it by its name.

use std::fmt;
use std::sync::Arc;

use diff_table_data::{Dictionaries, Schema};
use diff_table_link::NodeId;
use differential_dataflow::operators::arrange::Arranged;
use timely::dataflow::Scope;

use crate::source::SourceFactory;
use crate::trace::{RowTrace, Time};

/// What a worker gives a factory when the factory builds its part of a base node.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct BuildContext<'a> {
    /// The index of the worker.
    pub index: usize,
    /// The number of workers in the cluster.
    pub peers: usize,
    /// The dictionaries of the process. A node that writes a dictionary column interns its
    /// strings in them.
    pub dictionaries: &'a Arc<Dictionaries>,
}

impl<'a> BuildContext<'a> {
    /// Creates the context of worker `index` of `peers`.
    #[must_use]
    pub fn new(index: usize, peers: usize, dictionaries: &'a Arc<Dictionaries>) -> Self {
        Self {
            index,
            peers,
            dictionaries,
        }
    }
}

/// An input of a built-in dataflow: the arrangement of a base node, imported into the scope of
/// the dataflow, and the schema of its rows.
#[non_exhaustive]
pub struct BuiltinInput<'scope> {
    /// The rows of the input node by key.
    pub arranged: Arranged<'scope, RowTrace>,
    /// The columns of the rows.
    pub schema: Schema,
}

impl fmt::Debug for BuiltinInput<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BuiltinInput")
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

/// A node that an application writes in Rust (see the [module docs](self)).
///
/// Every worker calls [`build`](BuiltinDataflow::build) once when it starts, with the same
/// inputs. All the workers share one value.
///
/// The rows of the output must have the encodings of [`schema`](BuiltinDataflow::schema). Use
/// a [`RowWriter`](diff_table_data::RowWriter) to write them, and
/// [`arrange_rows`](crate::trace::arrange_rows) to arrange them.
///
/// The code of a built-in dataflow runs inside the timely workers, so a panic stops every
/// worker of the worker group. The view nodes of plans fail alone, but a built-in dataflow is
/// part of the application, as a source kind is.
///
/// # Examples
///
/// A dataflow that keeps the rows of `orders` whose first column is at least 10:
///
/// ```
/// use diff_table_compute::base::{BuildContext, BuiltinDataflow, BuiltinInput};
/// use diff_table_compute::timely::dataflow::Scope;
/// use diff_table_compute::trace::{Row, RowTrace, Time, arrange_rows};
/// use diff_table_compute::differential_dataflow::operators::arrange::Arranged;
/// use diff_table_data::{Layout, Schema};
///
/// struct BigOrders {
///     inputs: Vec<String>,
///     schema: Schema,
/// }
///
/// impl BuiltinDataflow for BigOrders {
///     fn name(&self) -> &str {
///         "big_orders"
///     }
///
///     fn inputs(&self) -> &[String] {
///         &self.inputs
///     }
///
///     fn schema(&self) -> &Schema {
///         &self.schema
///     }
///
///     fn build<'scope>(
///         &self,
///         _scope: Scope<'scope, Time>,
///         mut inputs: Vec<BuiltinInput<'scope>>,
///         _context: &BuildContext<'_>,
///     ) -> Arranged<'scope, RowTrace> {
///         let orders = inputs.remove(0);
///         let layout = Layout::new(orders.schema.encodings());
///         let big = orders.arranged.flat_map_ref(move |key: &[u8], row: &Row| {
///             let size = layout.int(row, 0).unwrap_or(0);
///             (size >= 10).then(|| (key.to_vec(), Row::clone(row)))
///         });
///         arrange_rows(big, "BigOrders")
///     }
/// }
/// ```
pub trait BuiltinDataflow: Send + Sync {
    /// Returns the published name of the node.
    fn name(&self) -> &str;

    /// Returns the names of the base nodes that the dataflow reads, in the order of the inputs
    /// of [`build`](BuiltinDataflow::build). Each one must come before this node in
    /// [`BaseNodes`].
    fn inputs(&self) -> &[String];

    /// Returns the schema of the rows of the output.
    fn schema(&self) -> &Schema;

    /// Builds the part of the dataflow of one worker in `scope`. `inputs` are the arrangements
    /// of the input nodes, in the order of [`inputs`](BuiltinDataflow::inputs).
    ///
    /// Every worker must build the same dataflow, so this method does not fail.
    fn build<'scope>(
        &self,
        scope: Scope<'scope, Time>,
        inputs: Vec<BuiltinInput<'scope>>,
        context: &BuildContext<'_>,
    ) -> Arranged<'scope, RowTrace>;
}

/// One base node, as a worker builds it.
#[derive(Clone)]
pub(crate) enum Base {
    Source(Arc<dyn SourceFactory>),
    /// A built-in dataflow, with the nodes of its inputs.
    Dataflow(Arc<dyn BuiltinDataflow>, Vec<NodeId>),
}

/// The base nodes of a cluster, in order (see the [module docs](self)).
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
///
/// use diff_table_compute::base::BaseNodes;
/// use diff_table_compute::source::FeedSource;
/// use diff_table_data::{Column, DataType, Field, Schema};
/// use diff_table_link::NodeId;
///
/// let schema = Schema::new(vec![Column::new(Field::new("size", DataType::Int64, false))])?;
/// let mut base = BaseNodes::new();
/// let orders = base.add_source(Arc::new(FeedSource::new("orders", schema)))?;
/// assert_eq!(orders, NodeId::new(0));
/// assert_eq!(base.schemas()[0].0, "orders");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Default)]
pub struct BaseNodes {
    nodes: Vec<Base>,
}

impl fmt::Debug for BaseNodes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list()
            .entries(self.nodes.iter().map(|b| self.name_of(b)))
            .finish()
    }
}

/// Why a base node does not fit in [`BaseNodes`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum BaseError {
    /// Another base node has the same name.
    #[error("two base nodes have the name {0:?}")]
    Duplicate(String),
    /// A built-in dataflow reads a node that does not come before it.
    #[error(
        "the built-in dataflow {dataflow:?} reads {input:?}, which is not an earlier base node"
    )]
    UnknownInput {
        /// The name of the dataflow.
        dataflow: String,
        /// The name of the input.
        input: String,
    },
}

impl BaseNodes {
    /// Creates an empty list.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a source node, and returns its node.
    ///
    /// # Errors
    ///
    /// Returns an error if another base node has the same name.
    pub fn add_source(&mut self, factory: Arc<dyn SourceFactory>) -> Result<NodeId, BaseError> {
        self.check_name(factory.name())?;
        self.nodes.push(Base::Source(factory));
        Ok(self.last())
    }

    /// Adds a built-in dataflow, and returns its node.
    ///
    /// # Errors
    ///
    /// Returns an error if another base node has the same name, or if an input is not an
    /// earlier base node.
    pub fn add_dataflow(
        &mut self,
        dataflow: Arc<dyn BuiltinDataflow>,
    ) -> Result<NodeId, BaseError> {
        self.check_name(dataflow.name())?;
        let inputs = dataflow
            .inputs()
            .iter()
            .map(|input| {
                self.find(input).ok_or_else(|| BaseError::UnknownInput {
                    dataflow: dataflow.name().to_owned(),
                    input: input.clone(),
                })
            })
            .collect::<Result<_, _>>()?;
        self.nodes.push(Base::Dataflow(dataflow, inputs));
        Ok(self.last())
    }

    /// Returns the name and the schema of each base node, in order. The coordinator and the
    /// join message of a worker group take this list.
    #[must_use]
    pub fn schemas(&self) -> Vec<(String, Schema)> {
        self.nodes
            .iter()
            .map(|b| {
                let schema = match b {
                    Base::Source(f) => f.schema(),
                    Base::Dataflow(d, _) => d.schema(),
                };
                (self.name_of(b).to_owned(), schema.clone())
            })
            .collect()
    }

    /// Returns the number of base nodes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// Returns true if there are no base nodes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Returns the base nodes with their nodes, in order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (NodeId, &Base)> {
        (0u64..).map(NodeId::new).zip(&self.nodes)
    }

    fn name_of<'a>(&self, base: &'a Base) -> &'a str {
        match base {
            Base::Source(f) => f.name(),
            Base::Dataflow(d, _) => d.name(),
        }
    }

    fn find(&self, name: &str) -> Option<NodeId> {
        self.iter()
            .find(|(_, b)| self.name_of(b) == name)
            .map(|(node, _)| node)
    }

    fn check_name(&self, name: &str) -> Result<(), BaseError> {
        match self.find(name) {
            Some(_) => Err(BaseError::Duplicate(name.to_owned())),
            None => Ok(()),
        }
    }

    fn last(&self) -> NodeId {
        NodeId::new(u64::try_from(self.nodes.len() - 1).expect("a count fits in u64"))
    }
}

#[cfg(test)]
mod tests {
    use diff_table_data::{Column, DataType, Field};
    use differential_dataflow::operators::arrange::Arranged;

    use super::*;
    use crate::source::FeedSource;

    struct Copy {
        name: String,
        inputs: Vec<String>,
        schema: Schema,
    }

    impl BuiltinDataflow for Copy {
        fn name(&self) -> &str {
            &self.name
        }
        fn inputs(&self) -> &[String] {
            &self.inputs
        }
        fn schema(&self) -> &Schema {
            &self.schema
        }
        fn build<'scope>(
            &self,
            _scope: Scope<'scope, Time>,
            mut inputs: Vec<BuiltinInput<'scope>>,
            _context: &BuildContext<'_>,
        ) -> Arranged<'scope, RowTrace> {
            inputs.remove(0).arranged
        }
    }

    fn schema() -> Schema {
        Schema::new(vec![Column::new(Field::new("x", DataType::Int64, false))]).expect("valid")
    }

    fn copy(name: &str, input: &str) -> Arc<dyn BuiltinDataflow> {
        Arc::new(Copy {
            name: name.into(),
            inputs: vec![input.into()],
            schema: schema(),
        })
    }

    #[test]
    fn base_nodes_take_ids_in_order_and_read_only_earlier_nodes() {
        let mut base = BaseNodes::new();
        let orders = base.add_source(Arc::new(FeedSource::new("orders", schema())));
        assert_eq!(orders, Ok(NodeId::new(0)));
        assert_eq!(base.add_dataflow(copy("a", "orders")), Ok(NodeId::new(1)));
        assert_eq!(base.add_dataflow(copy("b", "a")), Ok(NodeId::new(2)));
        assert_eq!(
            base.add_dataflow(copy("c", "d")),
            Err(BaseError::UnknownInput {
                dataflow: "c".into(),
                input: "d".into()
            })
        );
        assert_eq!(
            base.add_dataflow(copy("a", "orders")),
            Err(BaseError::Duplicate("a".into()))
        );
        let names: Vec<String> = base.schemas().into_iter().map(|(name, _)| name).collect();
        assert_eq!(names, ["orders", "a", "b"]);
    }
}
