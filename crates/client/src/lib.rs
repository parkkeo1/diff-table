//! The Rust client of the diff-table client protocol.
//!
//! [`connect`] opens a session on a view server, and returns two halves. A [`Client`] sends
//! requests, and [`Events`] receives the events of the session: answers, rows, and status.
//! You can use the two halves in different tasks. The session closes when you drop `Events`.
//!
//! The answers to requests come as events. [`Client::list`] and [`Client::define`] return the
//! ID of their request, and the answer event has the same ID. The view server answers a request
//! that it refuses with an [`Event::Error`], so an `Err` from a call means only that the call
//! failed.
//!
//! Rows come as [`Change`] events, one or more for each viewport, and then a [`Event::Tick`].
//! Apply the changes when the tick comes, so that every viewport shows the same time.
//!
//! ```no_run
//! # async fn run() -> Result<(), diff_table_client::Error> {
//! use diff_table_client::{Event, ViewportId, connect};
//! use diff_table_plan::{Plan, source};
//!
//! let (client, mut events) = connect("http://127.0.0.1:8080").await?;
//! let request = client.define(Plan::new("orders", source("orders")), None).await?;
//! while let Some(event) = events.next().await? {
//!     if let Event::Defined { request: r, node, .. } = event
//!         && r == request
//!     {
//!         client.open(ViewportId::new(0), node, Vec::new()).await?;
//!     }
//! }
//! # Ok(())
//! # }
//! ```

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_schema::ArrowError;
use bytes::Bytes;
use connectrpc::ConnectError;
pub use connectrpc::client::HttpClient;
use connectrpc::client::{ClientConfig, ClientTransport, ServerStream};
use diff_table_api::ConvertError;
use diff_table_api::proto::diff_table::v1 as pb;
use diff_table_data::Field;
use diff_table_plan::{Literal, ParamDef, Plan};

use pb::session_event::Event as Kind;

/// Why a call of the client failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A URL is not valid.
    #[error("the URL is not valid")]
    Url(#[from] http::uri::InvalidUri),
    /// The call failed, or the server ended the session with an error.
    #[error(transparent)]
    Rpc(#[from] ConnectError),
    /// The server sent a message that does not convert to the plan IR.
    #[error("the server sent a message that does not convert")]
    Convert(#[from] ConvertError),
    /// The server did not follow the protocol.
    #[error("the server did not follow the protocol: {0}")]
    Protocol(&'static str),
}

/// Makes a newtype for the ID of one kind of thing, so that IDs of different kinds do not mix.
macro_rules! id {
    ($(#[$doc:meta])* $name:ident($int:ty)) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name($int);

        impl $name {
            /// Makes the ID with the number `id`.
            #[must_use]
            pub const fn new(id: $int) -> Self {
                Self(id)
            }

            /// Returns the number of the ID.
            #[must_use]
            pub const fn get(self) -> $int {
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
    /// The ID of a session in its view server.
    SessionId(u64)
);
id!(
    /// The ID of a request of [`Client::list`] or [`Client::define`]. Its answer has the same
    /// ID.
    RequestId(u64)
);
id!(
    /// The ID of a node in the view server. [`Event::Defined`] gives it.
    NodeId(u64)
);
id!(
    /// The ID of a viewport, which the client picks. It is unique in its session.
    ViewportId(u32)
);

type Stream = ServerStream<
    <HttpClient as ClientTransport>::ResponseBody,
    pb::__buffa::view::SessionEventView<'static>,
>;

/// Opens a session on the view server at `url`, such as `http://127.0.0.1:8080`, over plain
/// HTTP. For TLS or other settings, use [`connect_with`].
///
/// The client then sends its requests to the address that the view server gives in the first
/// event of the session.
///
/// # Errors
///
/// Returns an error if a URL is not valid, if the call fails, or if the first event is not
/// the one that opens the session.
pub async fn connect(url: &str) -> Result<(Client, Events), Error> {
    connect_with(HttpClient::plaintext(), url).await
}

/// Opens a session as [`connect`] does, with the HTTP client `http`, for example one with TLS.
///
/// # Errors
///
/// Returns an error if a URL is not valid, if the call fails, or if the first event is not
/// the one that opens the session.
pub async fn connect_with(http: HttpClient, url: &str) -> Result<(Client, Events), Error> {
    let rpc = pb::ViewServiceClient::new(http.clone(), ClientConfig::new(url.parse()?));
    let mut stream = rpc.session(pb::SessionRequest::default()).await?;
    let first = stream
        .message()
        .await?
        .ok_or(Error::Protocol("the session ended before it opened"))?
        .to_owned_message();
    let Some(Kind::Opened(opened)) = first.event else {
        return Err(Error::Protocol("the first event does not open the session"));
    };
    let rpc = pb::ViewServiceClient::new(http, ClientConfig::new(opened.address.parse()?));
    let client = Client {
        rpc,
        session: SessionId::new(opened.session),
        next_request: AtomicU64::new(0),
    };
    Ok((client, Events { stream }))
}

/// Sends the requests of a session. See the [crate docs](crate).
pub struct Client {
    rpc: pb::ViewServiceClient<HttpClient>,
    session: SessionId,
    next_request: AtomicU64,
}

impl Client {
    /// Returns the ID of the session in its view server.
    #[must_use]
    pub fn session(&self) -> SessionId {
        self.session
    }

    fn request(&self) -> RequestId {
        RequestId::new(self.next_request.fetch_add(1, Ordering::Relaxed))
    }

    /// Asks for the catalog: the base nodes and the published nodes. The answer is an
    /// [`Event::Catalog`] with the returned request ID.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub async fn list(&self) -> Result<RequestId, Error> {
        let request = self.request();
        self.rpc
            .list(pb::ListRequest {
                session: self.session.get(),
                request: request.get(),
                ..Default::default()
            })
            .await?;
        Ok(request)
    }

    /// Defines a node from `plan`. With a `name`, the view server publishes the node. The
    /// answer is an [`Event::Defined`] or an [`Event::Error`] with the returned request ID.
    /// While the last [`Event::Status`] has `live: false`, the answer waits. A new name for a
    /// node that the view server already has fails at once instead.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub async fn define(&self, plan: Plan, name: Option<String>) -> Result<RequestId, Error> {
        let request = self.request();
        self.rpc
            .define(pb::DefineRequest {
                session: self.session.get(),
                request: request.get(),
                plan: Some(pb::Plan::from(plan)).into(),
                name,
                ..Default::default()
            })
            .await?;
        Ok(request)
    }

    /// Releases a node that this session defined. Its viewports stay open.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub async fn release(&self, node: NodeId) -> Result<(), Error> {
        self.rpc
            .release(pb::ReleaseRequest {
                session: self.session.get(),
                node: node.get(),
                ..Default::default()
            })
            .await?;
        Ok(())
    }

    /// Opens the viewport `viewport` on `node`, a node that this session defined. You pick the
    /// ID of each viewport, and it must be unique in the session. `params` sets parameters by
    /// name, and the others take their defaults.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub async fn open(
        &self,
        viewport: ViewportId,
        node: NodeId,
        params: Vec<(String, Literal)>,
    ) -> Result<(), Error> {
        self.rpc
            .open(pb::OpenRequest {
                session: self.session.get(),
                viewport: viewport.get(),
                node: node.get(),
                params: named(params),
                ..Default::default()
            })
            .await?;
        Ok(())
    }

    /// Changes some parameter values of a viewport, for example to scroll a page. The other
    /// parameters keep their values.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub async fn set(
        &self,
        viewport: ViewportId,
        params: Vec<(String, Literal)>,
    ) -> Result<(), Error> {
        self.rpc
            .set(pb::SetRequest {
                session: self.session.get(),
                viewport: viewport.get(),
                params: named(params),
                ..Default::default()
            })
            .await?;
        Ok(())
    }

    /// Closes a viewport.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub async fn close(&self, viewport: ViewportId) -> Result<(), Error> {
        self.rpc
            .close(pb::CloseRequest {
                session: self.session.get(),
                viewport: viewport.get(),
                ..Default::default()
            })
            .await?;
        Ok(())
    }
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("session", &self.session)
            .finish_non_exhaustive()
    }
}

fn named(params: Vec<(String, Literal)>) -> Vec<pb::NamedValue> {
    params
        .into_iter()
        .map(|(name, value)| pb::NamedValue {
            name,
            value: Some(pb::Literal::from(value)).into(),
            ..Default::default()
        })
        .collect()
}

/// Receives the events of a session. A drop closes the session.
#[derive(Debug)]
pub struct Events {
    stream: Stream,
}

impl Events {
    /// Returns the next event, or `None` after the session ends.
    ///
    /// # Errors
    ///
    /// Returns an error if the server ends the session with an error, if it sends a message
    /// that does not convert, or if it does not follow the protocol.
    pub async fn next(&mut self) -> Result<Option<Event>, Error> {
        let Some(message) = self.stream.message().await? else {
            return Ok(None);
        };
        let kind = message
            .to_owned_message()
            .event
            .ok_or(Error::Protocol("an event has no kind"))?;
        Ok(Some(Event::try_from(kind)?))
    }
}

/// An event of a session.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Event {
    /// Whether the rows are live. They are not live while the view server has no compute
    /// session. When it gets a new one, each viewport gets a new snapshot.
    Status {
        /// True if the rows are live.
        live: bool,
    },
    /// The answer to [`Client::list`].
    Catalog {
        /// The ID of the request.
        request: RequestId,
        /// The nodes, in the order of their names.
        nodes: Vec<CatalogNode>,
    },
    /// The answer to [`Client::define`].
    Defined {
        /// The ID of the request.
        request: RequestId,
        /// The ID of the new node, for [`Client::open`] and [`Client::release`].
        node: NodeId,
        /// The published name of the node, if it has one.
        name: Option<String>,
        /// The output of the node.
        schema: NodeSchema,
    },
    /// A request failed.
    Error {
        /// The ID of the request, if it has one.
        request: Option<RequestId>,
        /// The viewport of the request, if any.
        viewport: Option<ViewportId>,
        /// What went wrong.
        message: String,
    },
    /// A node failed. Its viewports are closed, and the session does not hold it any more.
    Failed {
        /// The ID of the node.
        node: NodeId,
        /// Why the node failed.
        reason: String,
    },
    /// A part of the change of one viewport.
    Change(Change),
    /// The end of an update. Apply the changes since the last tick now.
    Tick {
        /// The time of the update.
        time: u64,
    },
}

/// A node of the catalog.
#[derive(Debug, Clone, PartialEq)]
pub struct CatalogNode {
    /// The name of the node in the catalog.
    pub name: String,
    /// The output of the node.
    pub schema: NodeSchema,
}

/// The output of a node.
#[derive(Debug, Clone, PartialEq)]
pub struct NodeSchema {
    /// The columns, after the key column.
    pub fields: Vec<Field>,
    /// True if the order of the keys is the order of the rows.
    pub ordered: bool,
    /// The parameters of the plan of the node, in order.
    pub params: Vec<ParamDef>,
}

/// A part of the change of one viewport.
///
/// Apply the parts of a viewport in order. If `snapshot` is set, first remove every row of the
/// viewport. Then remove the rows of the keys in `removed`, and add or replace the rows in
/// `rows`.
#[derive(Debug, Clone, PartialEq)]
pub struct Change {
    /// The viewport.
    pub viewport: ViewportId,
    /// The parameter values of the viewport, in the order of the parameters. They come with
    /// the first snapshot of a node with parameters, and after the values change.
    pub params: Option<Vec<Literal>>,
    /// True in the first part of a snapshot.
    pub snapshot: bool,
    /// Keys of rows to remove, as an Arrow IPC stream with the one column `__key`.
    pub removed: Bytes,
    /// Rows as an Arrow IPC stream. The first column, `__key`, holds the key of each row.
    pub rows: Bytes,
}

impl Change {
    /// Decodes the keys of the rows to remove. Returns `None` if the change removes no keys.
    ///
    /// # Errors
    ///
    /// Returns an error if the bytes are not an Arrow IPC stream.
    pub fn removed_batch(&self) -> Result<Option<RecordBatch>, ArrowError> {
        decode(&self.removed)
    }

    /// Decodes the rows to add or replace. Returns `None` if the change has no rows.
    ///
    /// # Errors
    ///
    /// Returns an error if the bytes are not an Arrow IPC stream.
    pub fn rows_batch(&self) -> Result<Option<RecordBatch>, ArrowError> {
        decode(&self.rows)
    }
}

/// Decodes an IPC stream of one record batch. The view server sends one batch in each stream.
fn decode(ipc: &[u8]) -> Result<Option<RecordBatch>, ArrowError> {
    if ipc.is_empty() {
        return Ok(None);
    }
    StreamReader::try_new(ipc, None)?.next().transpose()
}

impl TryFrom<Kind> for Event {
    type Error = Error;

    fn try_from(kind: Kind) -> Result<Self, Error> {
        Ok(match kind {
            Kind::Opened(_) => return Err(Error::Protocol("a session opened twice")),
            Kind::Status(s) => Self::Status { live: s.live },
            Kind::Catalog(c) => Self::Catalog {
                request: RequestId::new(c.request),
                nodes: c
                    .nodes
                    .into_iter()
                    .map(|n| {
                        Ok(CatalogNode {
                            name: n.name,
                            schema: schema(n.schema.into_option())?,
                        })
                    })
                    .collect::<Result<_, Error>>()?,
            },
            Kind::Defined(d) => Self::Defined {
                request: RequestId::new(d.request),
                node: NodeId::new(d.node),
                name: d.name,
                schema: schema(d.schema.into_option())?,
            },
            Kind::Error(e) => Self::Error {
                request: e.request.map(RequestId::new),
                viewport: e.viewport.map(ViewportId::new),
                message: e.message,
            },
            Kind::Failed(f) => Self::Failed {
                node: NodeId::new(f.node),
                reason: f.reason,
            },
            Kind::Change(c) => Self::Change(Change {
                viewport: ViewportId::new(c.viewport),
                params: c
                    .params
                    .into_option()
                    .map(|p| p.values.into_iter().map(Literal::from).collect()),
                snapshot: c.snapshot,
                removed: c.removed,
                rows: c.rows,
            }),
            Kind::Tick(t) => Self::Tick { time: t.time },
        })
    }
}

fn schema(schema: Option<pb::NodeSchema>) -> Result<NodeSchema, Error> {
    let schema = schema.ok_or(Error::Protocol("a node has no schema"))?;
    Ok(NodeSchema {
        fields: schema
            .fields
            .into_iter()
            .map(Field::try_from)
            .collect::<Result<_, _>>()?,
        ordered: schema.ordered,
        params: schema
            .params
            .into_iter()
            .map(ParamDef::try_from)
            .collect::<Result<_, _>>()?,
    })
}

// C-SEND-SYNC: an application uses the two halves in different tasks.
const _: () = {
    const fn send_sync<T: Send + Sync>() {}
    send_sync::<Client>();
    send_sync::<Error>();
};
