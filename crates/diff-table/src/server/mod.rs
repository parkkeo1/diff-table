//! The client protocol of a diff-table view server, as an axum router.
//!
//! A [`Server`] serves the `ViewService` of the [client protocol](crate::protocol) over the client sessions of one
//! view server. Each call of `Session` opens a client session and streams its events. The
//! unary calls send requests for a session, and their answers come on the stream.
//!
//! The application owns the runtime and the listener. It gets the router from
//! [`Server::router`], adds its own routes if it wants, and serves it with axum:
//!
//! ```no_run
//! # async fn run(cluster: diff_table::LocalCluster) -> std::io::Result<()> {
//! use diff_table::server::Server;
//!
//! let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
//! let server = Server::new(cluster.clients().clone(), "http://127.0.0.1:8080");
//! axum::serve(listener, server.router()).await
//! # }
//! ```

mod event;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};

use crate::plan::{Literal, Plan};
use crate::protocol::proto::diff_table::v1 as pb;
use crate::view::{ClientEvent, ClientId, ClientRequest, NodeId, ViewportId};
use crate::{ClientSender, Clients, LocalClient, Stopped};
use connectrpc::{
    ConnectError, RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream,
};
use futures_util::stream;
use rustc_hash::FxHashMap;

/// Serves the client protocol for one view server. See the [crate docs](crate).
#[derive(Debug, Clone)]
pub struct Server {
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    clients: Clients,
    address: String,
    /// The open sessions. A session leaves when its stream ends.
    sessions: Mutex<FxHashMap<ClientId, ClientSender>>,
}

impl Server {
    /// Creates a server that opens its sessions with `clients`. `address` is the URL at which
    /// clients reach this view server. The first event of each session gives it, and the
    /// client sends the unary calls of the session there. So a load balancer in front of many
    /// view servers needs no sticky routing.
    #[must_use]
    pub fn new(clients: Clients, address: impl Into<String>) -> Self {
        Self {
            shared: Arc::new(Shared {
                clients,
                address: address.into(),
                sessions: Mutex::default(),
            }),
        }
    }

    /// Returns the axum router of the `ViewService`.
    pub fn router(self) -> axum::Router {
        connectrpc::Router::new()
            .add_service(Arc::new(self))
            .into_axum_router()
    }

    /// Sends a request for the session `session`.
    fn send(&self, session: u64, request: ClientRequest) -> Result<(), ConnectError> {
        let sender = self
            .shared
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&session)
            .cloned()
            .ok_or_else(|| ConnectError::not_found(format!("there is no session {session}")))?;
        sender
            .send(request)
            .map_err(|Stopped| ConnectError::unavailable(Stopped.to_string()))
    }
}

/// Removes a session from the server when its stream ends.
struct Guard {
    shared: Arc<Shared>,
    session: ClientId,
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.shared
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.session);
    }
}

/// The state of the event stream of a session.
struct Session {
    client: LocalClient,
    _guard: Guard,
    /// Messages to send before the next event.
    pending: VecDeque<pb::SessionEvent>,
    /// True after the stream sent an error. The stream then ends.
    failed: bool,
}

impl Session {
    /// Returns the next message, or `None` after an error.
    async fn next(&mut self) -> Option<Result<pb::SessionEvent, ConnectError>> {
        loop {
            if let Some(message) = self.pending.pop_front() {
                return Some(Ok(message));
            }
            if self.failed {
                return None;
            }
            let Ok(event) = self.client.events().recv_async().await else {
                // Only the client ends a session normally. The view server stopped, or the
                // client read too slowly, so the client should connect again.
                self.failed = true;
                return Some(Err(ConnectError::unavailable(
                    "the view server closed the session",
                )));
            };
            let messages = if event::has_rows(&event) {
                tokio::task::spawn_blocking(|| convert(event))
                    .await
                    .unwrap_or_else(|e| Err(e.to_string()))
            } else {
                convert(event)
            };
            match messages {
                Ok(messages) => self.pending.extend(messages),
                Err(message) => {
                    // The client cannot show the rows of this update, so its viewports would
                    // be wrong from here on. The session ends with the error.
                    tracing::warn!(session = self.client.id(), error = %message, "a session ends");
                    self.failed = true;
                    return Some(Err(ConnectError::internal(message)));
                }
            }
        }
    }
}

fn convert(event: ClientEvent) -> Result<Vec<pb::SessionEvent>, String> {
    let mut out = Vec::new();
    event::messages(event, &mut out)?;
    Ok(out)
}

fn params(params: Vec<pb::NamedValue>) -> Vec<(String, Literal)> {
    params
        .into_iter()
        .map(|p| (p.name, p.value.into_option().unwrap_or_default().into()))
        .collect()
}

fn ok<T: Default>() -> ServiceResult<T> {
    Response::ok(T::default())
}

// The methods return concrete types where the trait has `impl Trait`. Callers of the trait
// see no difference.
#[allow(refining_impl_trait, reason = "concrete response types")]
impl pb::ViewService for Server {
    async fn session(
        &self,
        _ctx: RequestContext,
        _request: ServiceRequest<'_, pb::SessionRequest>,
    ) -> ServiceResult<ServiceStream<pb::SessionEvent>> {
        let client = self.shared.clients.connect();
        let session = client.id();
        self.shared
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(session, client.sender().clone());
        let state = Session {
            client,
            _guard: Guard {
                shared: Arc::clone(&self.shared),
                session,
            },
            pending: VecDeque::from([event::opened(session, &self.shared.address)]),
            failed: false,
        };
        let events = stream::unfold(state, |mut state| async move {
            let message = state.next().await?;
            Some((message, state))
        });
        Response::ok(Box::pin(events))
    }

    async fn list(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, pb::ListRequest>,
    ) -> ServiceResult<pb::ListResponse> {
        let r = request.to_owned_message();
        self.send(r.session, ClientRequest::List { request: r.request })?;
        ok()
    }

    async fn define(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, pb::DefineRequest>,
    ) -> ServiceResult<pb::DefineResponse> {
        let r = request.to_owned_message();
        let plan = r
            .plan
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("the request has no plan"))?;
        let plan =
            Plan::try_from(plan).map_err(|e| ConnectError::invalid_argument(e.to_string()))?;
        self.send(
            r.session,
            ClientRequest::Define {
                request: r.request,
                plan,
                name: r.name,
            },
        )?;
        ok()
    }

    async fn release(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, pb::ReleaseRequest>,
    ) -> ServiceResult<pb::ReleaseResponse> {
        let r = request.to_owned_message();
        self.send(
            r.session,
            ClientRequest::Release {
                node: NodeId::new(r.node),
            },
        )?;
        ok()
    }

    async fn open(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, pb::OpenRequest>,
    ) -> ServiceResult<pb::OpenResponse> {
        let r = request.to_owned_message();
        self.send(
            r.session,
            ClientRequest::Open {
                viewport: ViewportId::new(r.viewport),
                node: NodeId::new(r.node),
                params: params(r.params),
            },
        )?;
        ok()
    }

    async fn set(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, pb::SetRequest>,
    ) -> ServiceResult<pb::SetResponse> {
        let r = request.to_owned_message();
        self.send(
            r.session,
            ClientRequest::Set {
                viewport: ViewportId::new(r.viewport),
                params: params(r.params),
            },
        )?;
        ok()
    }

    async fn close(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, pb::CloseRequest>,
    ) -> ServiceResult<pb::CloseResponse> {
        let r = request.to_owned_message();
        self.send(
            r.session,
            ClientRequest::Close {
                viewport: ViewportId::new(r.viewport),
            },
        )?;
        ok()
    }
}

// C-SEND-SYNC: axum shares the server between its tasks.
const _: () = {
    const fn send_sync<T: Send + Sync>() {}
    send_sync::<Server>();
};
