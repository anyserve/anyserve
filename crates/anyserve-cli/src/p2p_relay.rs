//! Embedded, authenticated `iroh-relay` server mounted inside `anyserve serve`
//! (under `/p2p/relay`, `/p2p/ping`, `/p2p/generate_204`) or run standalone via
//! `anyserve p2p relay`.
//!
//! Authentication plugs directly into AnyServe's [`AuthPolicy`] (accepting any
//! valid client/worker bearer token or an optional dedicated `[p2p].relay_auth_token`)
//! and enforces a bounded concurrent client limit (`max_clients`).

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use anyhow::{Context as _, Result};
use anyserve_core::auth::{AuthPolicy, constant_time_eq};
use axum::Router;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Request, State};
use axum::http::header::{ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use bytes::Bytes;
use futures::{Sink, Stream};
use iroh_relay::http::{
    CLIENT_AUTH_HEADER, ProtocolVersion, RELAY_PROBE_RELATIVE_PATH, RELAY_RELATIVE_PATH,
};
use iroh_relay::protos::handshake;
use iroh_relay::protos::streams::StreamError;
use iroh_relay::server::client::Config as RelayClientConfig;
use iroh_relay::server::clients::Clients;
use iroh_relay::server::streams::RelayedStream;
use iroh_relay::server::{
    Access, AccessControl, ClientRequest, ConnectionId, DynAccessControl, Metrics as RelayMetrics,
};
use iroh_relay::{ExportKeyingMaterial, KeyCache};
use tracing::{debug, info, trace, warn};

const KEY_CACHE_CAPACITY: usize = 4096;
const NO_CONTENT_CHALLENGE_HEADER: &str = "X-Iroh-Challenge";
const NO_CONTENT_RESPONSE_HEADER: &str = "X-Iroh-Response";
pub(crate) const DEFAULT_MAX_RELAY_CLIENTS: usize = 4096;

/// Snapshot of live embedded `iroh-relay` metrics exported on `/metrics`.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct P2pRelayMetricsSnapshot {
    pub(crate) active_clients: usize,
    pub(crate) max_clients: usize,
    pub(crate) accepts: u64,
    pub(crate) disconnects: u64,
    pub(crate) bytes_sent: u64,
    pub(crate) bytes_recv: u64,
    pub(crate) send_packets_sent: u64,
    pub(crate) send_packets_recv: u64,
    pub(crate) send_packets_dropped: u64,
}

/// Access control hook for the embedded `iroh-relay` server.
#[derive(Clone)]
pub(crate) struct AnyserveRelayAccess {
    auth: Arc<AuthPolicy>,
    dedicated_token: Option<String>,
    max_clients: usize,
    active_clients: Arc<AtomicUsize>,
}

impl std::fmt::Debug for AnyserveRelayAccess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AnyserveRelayAccess")
            .field("auth_enabled", &self.auth.is_enabled())
            .field("has_dedicated_token", &self.dedicated_token.is_some())
            .field("max_clients", &self.max_clients)
            .field(
                "active_clients",
                &self.active_clients.load(Ordering::Relaxed),
            )
            .finish()
    }
}

impl AnyserveRelayAccess {
    pub(crate) fn new(
        auth: Arc<AuthPolicy>,
        dedicated_token: Option<String>,
        max_clients: usize,
    ) -> Self {
        Self {
            auth,
            dedicated_token: dedicated_token.filter(|t| !t.trim().is_empty()),
            max_clients: max_clients.max(1),
            active_clients: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn is_token_authorized(&self, candidate: Option<&str>) -> bool {
        let requires_auth = self.dedicated_token.is_some() || self.auth.is_enabled();
        if !requires_auth {
            return true;
        }
        let Some(token) = candidate.map(str::trim).filter(|t| !t.is_empty()) else {
            return false;
        };
        if let Some(expected) = self.dedicated_token.as_deref()
            && constant_time_eq(expected, token)
        {
            return true;
        }
        self.auth.is_enabled() && self.auth.principal_for_token(token).is_some()
    }

    fn try_acquire_slot(&self) -> bool {
        let mut current = self.active_clients.load(Ordering::Relaxed);
        loop {
            if current >= self.max_clients {
                return false;
            }
            match self.active_clients.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(next) => current = next,
            }
        }
    }

    pub(crate) fn active_clients(&self) -> usize {
        self.active_clients.load(Ordering::Relaxed)
    }

    pub(crate) fn max_clients(&self) -> usize {
        self.max_clients
    }
}

impl AccessControl for AnyserveRelayAccess {
    async fn on_connect(&self, request: &ClientRequest) -> Access {
        let token = request.auth_token();
        if !self.is_token_authorized(token.as_deref()) {
            self.auth.record_rejection();
            debug!(
                endpoint_id = %request.endpoint_id().fmt_short(),
                "rejected unauthorized P2P relay client"
            );
            return Access::Deny {
                reason: Some("unauthorized".to_owned()),
            };
        }
        if !self.try_acquire_slot() {
            warn!(
                max_clients = self.max_clients,
                "rejected P2P relay client: max_relay_clients reached"
            );
            return Access::Deny {
                reason: Some("relay client capacity exceeded".to_owned()),
            };
        }
        Access::Allow
    }

    fn on_disconnect(
        &self,
        _endpoint_id: anyserve_client::direct::EndpointId,
        _connection_id: ConnectionId,
    ) {
        self.active_clients.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Shared state for an embedded `iroh-relay` mounted inside an Axum HTTP server.
#[derive(Clone, Debug)]
pub(crate) struct EmbeddedP2pRelay {
    key_cache: KeyCache,
    access: Arc<AnyserveRelayAccess>,
    dyn_access: Arc<dyn DynAccessControl>,
    metrics: Arc<RelayMetrics>,
    clients: Clients,
}

impl EmbeddedP2pRelay {
    pub(crate) fn new(
        auth: Arc<AuthPolicy>,
        dedicated_token: Option<String>,
        max_clients: usize,
    ) -> Self {
        let access = Arc::new(AnyserveRelayAccess::new(auth, dedicated_token, max_clients));
        let dyn_access: Arc<dyn DynAccessControl> = access.clone();
        Self {
            key_cache: KeyCache::new(KEY_CACHE_CAPACITY),
            access,
            dyn_access,
            metrics: Arc::new(RelayMetrics::default()),
            clients: Clients::default(),
        }
    }

    /// Mounts `/p2p/relay`, `/p2p/ping`, and `/p2p/generate_204` for embedding into `anyserve serve`.
    pub(crate) fn router(self) -> Router {
        Router::new()
            .route(&format!("/p2p/{RELAY_RELATIVE_PATH}"), get(relay_handler))
            .route(
                &format!("/p2p/{RELAY_PROBE_RELATIVE_PATH}"),
                get(ping_handler),
            )
            .route("/p2p/generate_204", get(generate_204_handler))
            .with_state(self)
    }

    /// Mounts both root (`/relay`, `/ping`, `/generate_204`) and `/p2p/*` paths plus `/healthz`
    /// for standalone `anyserve p2p relay`.
    pub(crate) fn standalone_router(self) -> Router {
        Router::new()
            .route("/healthz", get(|| async { StatusCode::NO_CONTENT }))
            .route(&format!("/{RELAY_RELATIVE_PATH}"), get(relay_handler))
            .route(&format!("/{RELAY_PROBE_RELATIVE_PATH}"), get(ping_handler))
            .route("/generate_204", get(generate_204_handler))
            .route(&format!("/p2p/{RELAY_RELATIVE_PATH}"), get(relay_handler))
            .route(
                &format!("/p2p/{RELAY_PROBE_RELATIVE_PATH}"),
                get(ping_handler),
            )
            .route("/p2p/generate_204", get(generate_204_handler))
            .with_state(self)
    }

    pub(crate) fn metrics_snapshot(&self) -> P2pRelayMetricsSnapshot {
        P2pRelayMetricsSnapshot {
            active_clients: self.access.active_clients(),
            max_clients: self.access.max_clients(),
            accepts: self.metrics.accepts.get(),
            disconnects: self.metrics.disconnects.get(),
            bytes_sent: self.metrics.bytes_sent.get(),
            bytes_recv: self.metrics.bytes_recv.get(),
            send_packets_sent: self.metrics.send_packets_sent.get(),
            send_packets_recv: self.metrics.send_packets_recv.get(),
            send_packets_dropped: self.metrics.send_packets_dropped.get(),
        }
    }
}

async fn relay_handler(
    State(state): State<EmbeddedP2pRelay>,
    request: Request,
) -> std::result::Result<Response, StatusCode> {
    let (mut parts, _body) = request.into_parts();
    let ws = WebSocketUpgrade::from_request_parts(&mut parts, &state)
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let client_auth_header = parts.headers.get(CLIENT_AUTH_HEADER).cloned();
    let ws = ws.protocols([ProtocolVersion::V2.to_str()]);
    Ok(ws.on_upgrade(move |socket| async move {
        if let Err(error) = handle_relay_websocket(socket, state, parts, client_auth_header).await {
            debug!(%error, "embedded P2P relay websocket ended");
        }
    }))
}

async fn ping_handler() -> impl IntoResponse {
    (StatusCode::OK, [(ACCESS_CONTROL_ALLOW_ORIGIN, "*")])
}

async fn generate_204_handler(headers: HeaderMap) -> Response {
    let mut response = StatusCode::NO_CONTENT.into_response();
    if let Some(challenge) = headers.get(NO_CONTENT_CHALLENGE_HEADER)
        && let Ok(raw) = challenge.to_str()
        && !raw.is_empty()
        && raw.len() < 64
        && raw
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        && let Ok(val) = HeaderValue::from_str(&format!("response {raw}"))
    {
        response
            .headers_mut()
            .insert(NO_CONTENT_RESPONSE_HEADER, val);
    }
    response
}

/// Bridges axum 0.7's [`WebSocket`] to iroh-relay's `BytesStreamSink`.
struct AxumWebSocketAdapter {
    inner: Pin<Box<WebSocket>>,
}

impl AxumWebSocketAdapter {
    fn new(socket: WebSocket) -> Self {
        Self {
            inner: Box::pin(socket),
        }
    }
}

impl Stream for AxumWebSocketAdapter {
    type Item = std::result::Result<Bytes, StreamError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            return match self.inner.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(Message::Binary(data)))) => {
                    Poll::Ready(Some(Ok(Bytes::from(data))))
                }
                Poll::Ready(Some(Ok(Message::Close(_)))) => Poll::Ready(None),
                Poll::Ready(Some(Ok(_))) => continue,
                Poll::Ready(Some(Err(error))) => {
                    Poll::Ready(Some(Err(StreamError::from_std(error))))
                }
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            };
        }
    }
}

impl Sink<Bytes> for AxumWebSocketAdapter {
    type Error = StreamError;

    fn poll_ready(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner
            .as_mut()
            .poll_ready(cx)
            .map_err(StreamError::from_std)
    }

    fn start_send(mut self: Pin<&mut Self>, item: Bytes) -> std::result::Result<(), Self::Error> {
        self.inner
            .as_mut()
            .start_send(Message::Binary(item.to_vec()))
            .map_err(StreamError::from_std)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner
            .as_mut()
            .poll_flush(cx)
            .map_err(StreamError::from_std)
    }

    fn poll_close(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner
            .as_mut()
            .poll_close(cx)
            .map_err(StreamError::from_std)
    }
}

// Axum WebSocket handlers do not expose raw TLS keying material; iroh-relay
// automatically falls back to challenge-response Ed25519 peer authentication.
impl ExportKeyingMaterial for AxumWebSocketAdapter {
    fn export_keying_material<T: AsMut<[u8]>>(
        &self,
        _output: T,
        _label: &[u8],
        _context: Option<&[u8]>,
    ) -> Option<T> {
        None
    }
}

async fn handle_relay_websocket(
    socket: WebSocket,
    state: EmbeddedP2pRelay,
    request_parts: axum::http::request::Parts,
    client_auth_header: Option<HeaderValue>,
) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut adapter = AxumWebSocketAdapter::new(socket);
    let authentication = handshake::serverside(&mut adapter, client_auth_header).await?;
    trace!(?authentication.mechanism, "verified P2P relay handshake");

    let request = ClientRequest::new(
        authentication.client_key,
        ProtocolVersion::V2,
        request_parts,
    );
    let guard = authentication
        .authorize_with(&request, &state.dyn_access, &mut adapter)
        .await?;
    trace!(
        endpoint_id = %request.endpoint_id().fmt_short(),
        "authorized P2P relay client"
    );

    let stream = RelayedStream::new(adapter, state.key_cache.clone());
    let config = RelayClientConfig::new(guard, stream, ProtocolVersion::V2);
    state.clients.register(config, state.metrics.clone());
    Ok(())
}

/// Runs a standalone `iroh-relay` server (`anyserve p2p relay`).
pub(crate) async fn run_standalone_relay(
    listen: SocketAddr,
    auth_token: Option<String>,
    max_clients: usize,
) -> Result<()> {
    let relay = EmbeddedP2pRelay::new(
        Arc::new(AuthPolicy::default()),
        auth_token.clone(),
        max_clients,
    );
    let listener = tokio::net::TcpListener::bind(listen)
        .await
        .with_context(|| format!("bind standalone P2P relay on {listen}"))?;
    let local = listener.local_addr().unwrap_or(listen);
    info!(
        listen = %local,
        auth_enabled = auth_token.as_deref().is_some_and(|t| !t.trim().is_empty()),
        max_clients,
        "standalone iroh P2P relay ready"
    );
    eprintln!(
        "AnyServe P2P relay ready\n  Listen:      http://{local}\n  Relay URL:   http://{local}/p2p\n  Auth:        {}\n  Max clients: {max_clients}",
        if auth_token.as_deref().is_some_and(|t| !t.trim().is_empty()) {
            "enabled (bearer token)"
        } else {
            "disabled (anonymous)"
        }
    );
    axum::serve(listener, relay.standalone_router())
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .context("run standalone P2P relay server")
}
