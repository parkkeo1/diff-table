//! The messages between a view server and its clients.
//!
//! The [client protocol](crate::protocol) converts its messages to and from these types at the
//! edge, so the hub does not depend on the wire format.

use std::fmt;
use std::sync::{Arc, OnceLock};

use crate::link::{NodeSchema, Time};
use crate::plan::{Literal, Plan};

use crate::view::arrow::{self, EncodeError, Encoder};

/// A client session of a view server. The runtime gives these IDs.
pub type ClientId = u64;

macro_rules! id {
    ($(#[$doc:meta])* $name:ident($inner:ty)) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name($inner);

        impl $name {
            /// Creates the ID with the number `n`.
            #[must_use]
            pub const fn new(n: $inner) -> Self {
                Self(n)
            }

            /// Returns the number of the ID.
            #[must_use]
            pub const fn get(self) -> $inner {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }
    };
}

id!(
    /// A node as the clients of one view server know it. The view server gives these IDs, and
    /// they stay the same for its life, also when its compute session starts again.
    NodeId(u64)
);

id!(
    /// A viewport of a client session. The client picks these IDs, so it can change or close
    /// a viewport before the view server answers. An ID must be unique in its client session.
    ViewportId(u32)
);

/// A key or a row in the row format.
pub(crate) type RowBytes = Arc<[u8]>;

/// Rows of a node in key order, as keys and rows in the row format. A clone shares the rows.
///
/// For a node with parameters, the keys do not have the binding ID.
///
/// The hub does not encode rows. The runtime calls [`Rows::parts`] where blocking is allowed.
/// The first call encodes the rows, and the other viewports of the same change share the
/// result.
#[derive(Clone, Default)]
pub struct Rows(Option<Arc<RowsInner>>);

struct RowsInner {
    rows: Vec<(RowBytes, RowBytes)>,
    encoder: Arc<Encoder>,
    parts: OnceLock<Result<Vec<bytes::Bytes>, EncodeError>>,
}

impl Rows {
    pub(crate) fn new(rows: Vec<(RowBytes, RowBytes)>, encoder: &Arc<Encoder>) -> Self {
        if rows.is_empty() {
            return Self(None);
        }
        Self(Some(Arc::new(RowsInner {
            rows,
            encoder: Arc::clone(encoder),
            parts: OnceLock::new(),
        })))
    }

    fn pairs(&self) -> &[(RowBytes, RowBytes)] {
        self.0.as_ref().map_or(&[], |r| &r.rows)
    }

    /// Returns the number of rows.
    #[must_use]
    pub fn len(&self) -> usize {
        self.pairs().len()
    }

    /// Returns true if there are no rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.pairs().is_empty()
    }

    /// Returns the key and the row of each row, in key order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&[u8], &[u8])> {
        self.pairs().iter().map(|(k, r)| (&k[..], &r[..]))
    }

    /// Returns the rows as Arrow IPC streams of at most [`arrow::PART_BYTES`] each, in key
    /// order (see [`crate::view::arrow`]). No rows give no parts.
    ///
    /// The first call encodes the rows, so it can take long for many rows. The other calls
    /// wait for the first, and then return the same parts. A clone of a part shares its bytes.
    ///
    /// # Errors
    ///
    /// Returns an error if a value does not encode, or if one row does not fit in a part.
    pub fn parts(&self) -> Result<&[bytes::Bytes], &EncodeError> {
        let Some(r) = &self.0 else {
            return Ok(&[]);
        };
        r.parts
            .get_or_init(|| Ok(shared(r.encoder.parts(&r.rows)?)))
            .as_deref()
    }
}

fn shared(parts: Vec<Vec<u8>>) -> Vec<bytes::Bytes> {
    parts.into_iter().map(bytes::Bytes::from).collect()
}

impl PartialEq for Rows {
    fn eq(&self, other: &Self) -> bool {
        self.pairs() == other.pairs()
    }
}

impl Eq for Rows {}

impl fmt::Debug for Rows {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Rows")
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}

/// Keys of rows to remove, in key order. A clone shares the keys.
///
/// Like [`Rows`], the keys encode to Arrow on the first call of [`Keys::parts`], and the
/// viewports of the same change share the result.
#[derive(Clone, Default)]
pub struct Keys(Option<Arc<KeysInner>>);

struct KeysInner {
    keys: Vec<RowBytes>,
    parts: OnceLock<Result<Vec<bytes::Bytes>, EncodeError>>,
}

impl Keys {
    pub(crate) fn new(keys: Vec<RowBytes>) -> Self {
        if keys.is_empty() {
            return Self(None);
        }
        Self(Some(Arc::new(KeysInner {
            keys,
            parts: OnceLock::new(),
        })))
    }

    fn keys(&self) -> &[RowBytes] {
        self.0.as_ref().map_or(&[], |k| &k.keys)
    }

    /// Returns the number of keys.
    #[must_use]
    pub fn len(&self) -> usize {
        self.keys().len()
    }

    /// Returns true if there are no keys.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.keys().is_empty()
    }

    /// Returns the keys, in key order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &[u8]> {
        self.keys().iter().map(|k| &k[..])
    }

    /// Returns the keys as Arrow IPC streams of at most [`arrow::PART_BYTES`] each, with only
    /// the key column (see [`arrow::key_parts`]). No keys give no parts.
    ///
    /// # Errors
    ///
    /// Returns an error if one key does not fit in a part.
    pub fn parts(&self) -> Result<&[bytes::Bytes], &EncodeError> {
        let Some(k) = &self.0 else {
            return Ok(&[]);
        };
        k.parts
            .get_or_init(|| Ok(shared(arrow::key_parts(&k.keys)?)))
            .as_deref()
    }
}

impl PartialEq for Keys {
    fn eq(&self, other: &Self) -> bool {
        self.keys() == other.keys()
    }
}

impl Eq for Keys {}

impl fmt::Debug for Keys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Keys")
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}

/// A request of a client.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ClientRequest {
    /// Lists the catalog: the base nodes and the published nodes.
    List {
        /// The number of the request, for the answer.
        request: u64,
    },
    /// Defines a node from a plan. With a name, the node is published. A plan that only reads
    /// a node by its name, such as `source("orders")`, is that node. Without a compute
    /// session, the define waits for the next session. A new name for a node that the view
    /// server already has fails at once instead.
    Define {
        /// The number of the request, for the answer.
        request: u64,
        /// The plan.
        plan: Plan,
        /// The name to publish the node under, if any.
        name: Option<String>,
    },
    /// The client does not use a node that it defined any more. Its viewports on the node stay.
    Release {
        /// The node.
        node: NodeId,
    },
    /// Opens a viewport on a node that the client defined. `params` sets parameters by name,
    /// and the others take their defaults.
    Open {
        /// The viewport.
        viewport: ViewportId,
        /// The node.
        node: NodeId,
        /// Parameter values by name.
        params: Vec<(String, Literal)>,
    },
    /// Changes some parameter values of a viewport, for example to scroll a page. The others
    /// keep their values.
    Set {
        /// The viewport.
        viewport: ViewportId,
        /// Parameter values by name.
        params: Vec<(String, Literal)>,
    },
    /// Closes a viewport.
    Close {
        /// The viewport.
        viewport: ViewportId,
    },
}

/// An event for a client.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ClientEvent {
    /// The answer to a list request.
    Catalog {
        /// The number of the request.
        request: u64,
        /// The nodes, in the order of their names.
        nodes: Vec<CatalogNode>,
    },
    /// The answer to a define request.
    Defined {
        /// The number of the request.
        request: u64,
        /// The node.
        node: NodeId,
        /// The published name of the node, if it has one.
        name: Option<String>,
        /// The output of the node.
        schema: NodeSchema,
    },
    /// A request failed.
    Error {
        /// The number of the request, if it has one.
        request: Option<u64>,
        /// The viewport of the request, if any.
        viewport: Option<ViewportId>,
        /// What went wrong.
        message: String,
    },
    /// A node failed, or it is gone after the compute session started again. The view server
    /// closed the viewports of the client on the node, and the client does not hold it any
    /// more.
    Failed {
        /// The node.
        node: NodeId,
        /// Why.
        reason: String,
    },
    /// Whether the rows are live. They are not live while the view server has no compute
    /// session. When a new session opens, each viewport gets a new snapshot.
    Status {
        /// True if the view server has a compute session.
        live: bool,
    },
    /// The changes of every viewport of the client at one time.
    Update {
        /// The time. Every viewport in the update shows its rows at this time.
        time: Time,
        /// The changes, in the order of the viewport IDs.
        viewports: Vec<ViewportUpdate>,
    },
}

/// A node of the catalog, as a client sees it.
#[derive(Debug, Clone, PartialEq)]
pub struct CatalogNode {
    /// The name.
    pub name: String,
    /// The output of the node.
    pub schema: NodeSchema,
}

/// The change of one viewport in an update.
#[derive(Debug, Clone, PartialEq)]
pub struct ViewportUpdate {
    /// The viewport.
    pub viewport: ViewportId,
    /// The parameter values of the viewport, in the order of the parameters. They come with
    /// the first snapshot of a node with parameters, and after the values change.
    pub params: Option<Vec<Literal>>,
    /// The rows.
    pub change: Change,
}

/// The rows of a viewport update.
#[derive(Debug, Clone, PartialEq)]
pub enum Change {
    /// All the rows. They replace the rows that the client has.
    Snapshot(Rows),
    /// Rows to remove by key, and rows to add or replace.
    Diff {
        /// The keys of the rows to remove.
        remove: Keys,
        /// The rows to add or replace.
        upsert: Rows,
    },
}
