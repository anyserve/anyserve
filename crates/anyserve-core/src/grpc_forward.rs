#![allow(
    clippy::result_large_err,
    reason = "tonic::Status is the transport error type"
)]
//! Shared persistent gRPC channel pool and forwarding helpers for standby
//! leader routing and stateless gateway peer forwarding.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use ahash::AHashMap;
use anyserve_proto::v2::{client_client::ClientClient, worker_client::WorkerClient};
use anyserve_proto::wire::FORWARD_HOP_HEADER;
use futures::Stream;
use parking_lot::Mutex;
use pin_project_lite::pin_project;
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Extensions, Request, Status, Streaming};

use crate::runtime::Runtime;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(20);

/// Caches persistent HTTP/2 `Channel` handles per target endpoint so forwarded
/// RPCs and gateway peer calls reuse connections instead of re-dialing per RPC.
#[derive(Clone, Default)]
pub(crate) struct ChannelPool {
    channels: Arc<Mutex<AHashMap<String, Channel>>>,
}

impl ChannelPool {
    pub(crate) async fn get_or_connect(
        &self,
        endpoint: &str,
        label: &str,
    ) -> Result<Channel, Status> {
        if let Some(channel) = self.channels.lock().get(endpoint).cloned() {
            return Ok(channel);
        }
        let mut transport = Endpoint::from_shared(endpoint.to_owned())
            .map_err(|error| Status::unavailable(format!("invalid {label} endpoint: {error}")))?
            .tcp_nodelay(true)
            .connect_timeout(CONNECT_TIMEOUT)
            .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
            .keep_alive_while_idle(true);
        if endpoint
            .get(..8)
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case("https://"))
        {
            transport = transport
                .tls_config(ClientTlsConfig::new().with_enabled_roots())
                .map_err(|error| Status::unavailable(format!("configure {label} TLS: {error}")))?;
        }
        let channel = transport
            .connect()
            .await
            .map_err(|error| Status::unavailable(format!("connect {label}: {error}")))?;
        Ok(self
            .channels
            .lock()
            .entry(endpoint.to_owned())
            .or_insert(channel)
            .clone())
    }

    pub(crate) fn evict(&self, endpoint: &str) {
        self.channels.lock().remove(endpoint);
    }

    /// Evicts the cached channel if the RPC failed with a transport error.
    pub(crate) fn finish<T>(&self, endpoint: &str, result: Result<T, Status>) -> Result<T, Status> {
        if let Err(ref status) = result
            && is_transport_error(status)
        {
            self.evict(endpoint);
        }
        result
    }
}

pub(crate) fn is_transport_error(status: &Status) -> bool {
    use std::error::Error as _;
    status.code() == Code::Unavailable
        || (status.code() == Code::Unknown && status.source().is_some())
}

pub(crate) fn client(channel: Channel) -> ClientClient<Channel> {
    ClientClient::new(channel)
        .max_decoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
        .max_encoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
}

pub(crate) fn worker_client(channel: Channel) -> WorkerClient<Channel> {
    WorkerClient::new(channel)
        .max_decoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
        .max_encoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
}

pub(crate) fn has_forward_hop(metadata: &MetadataMap) -> bool {
    metadata.get(FORWARD_HOP_HEADER).is_some()
}

fn insert_forward_hop(metadata: &mut MetadataMap) {
    metadata.insert(FORWARD_HOP_HEADER, MetadataValue::from_static("1"));
}

/// Forwards a unary request in place without cloning its payload, clearing
/// server-side extensions and marking the hop header.
pub(crate) fn forwarded_request<T>(request: Request<T>) -> Request<T> {
    let (mut metadata, _, inner) = request.into_parts();
    insert_forward_hop(&mut metadata);
    Request::from_parts(metadata, Extensions::new(), inner)
}

pub(crate) fn clone_request<T: Clone>(request: &Request<T>) -> Request<T> {
    let mut cloned = Request::new(request.get_ref().clone());
    *cloned.metadata_mut() = request.metadata().clone();
    cloned
}

pub(crate) fn strip_extensions<T>(request: Request<T>) -> Request<T> {
    let (metadata, _, inner) = request.into_parts();
    Request::from_parts(metadata, Extensions::new(), inner)
}

/// Returns `Ok(None)` when `runtime` is the active leader; otherwise resolves
/// and connects (or reuses) the shard leader's channel, rejecting second hops.
pub(crate) async fn standby_leader_channel(
    pool: &ChannelPool,
    runtime: &Runtime,
    has_hop: bool,
) -> Result<Option<(String, Channel)>, Status> {
    if runtime.ensure_active_leader().is_ok() {
        return Ok(None);
    }
    if has_hop {
        return Err(Status::unavailable("shard peer is not the active leader"));
    }
    let endpoint = runtime
        .leader_endpoint()
        .await
        .ok_or_else(|| Status::unavailable("shard leader endpoint is unavailable"))?;
    let channel = pool.get_or_connect(&endpoint, "shard leader").await?;
    Ok(Some((endpoint, channel)))
}

pin_project! {
    /// Adapts `tonic::Streaming<T>` directly into a `Stream<Item = T>` for
    /// outbound client-streaming RPCs without spawning a relay task or channel.
    pub(crate) struct InboundForwardStream<T> {
        #[pin]
        inner: Streaming<T>,
        prefix: Option<T>,
    }
}

impl<T> Stream for InboundForwardStream<T> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        if let Some(first) = this.prefix.take() {
            return Poll::Ready(Some(first));
        }
        match this.inner.poll_next(cx) {
            Poll::Ready(Some(Ok(item))) => Poll::Ready(Some(item)),
            Poll::Ready(Some(Err(_)) | None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

pub(crate) fn forward_stream<T: Send + 'static>(
    request: Request<Streaming<T>>,
    add_hop: bool,
) -> Request<InboundForwardStream<T>> {
    let (mut metadata, _, inner) = request.into_parts();
    if add_hop {
        insert_forward_hop(&mut metadata);
    }
    Request::from_parts(
        metadata,
        Extensions::new(),
        InboundForwardStream {
            inner,
            prefix: None,
        },
    )
}

pub(crate) async fn forward_stream_with_first<T: Send + 'static>(
    request: Request<Streaming<T>>,
    timeout: Duration,
    missing_msg: &'static str,
) -> Result<Request<InboundForwardStream<T>>, Status> {
    let (mut metadata, _, mut inner) = request.into_parts();
    let first = match tokio::time::timeout(timeout, inner.message()).await {
        Ok(Ok(Some(message))) => message,
        Ok(Ok(None)) => return Err(Status::invalid_argument(missing_msg)),
        Ok(Err(status)) => return Err(status),
        Err(_) => return Err(Status::deadline_exceeded(missing_msg)),
    };
    insert_forward_hop(&mut metadata);
    Ok(Request::from_parts(
        metadata,
        Extensions::new(),
        InboundForwardStream {
            inner,
            prefix: Some(first),
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forward_hop_marks_metadata_and_clears_extensions() {
        let mut req = Request::new(42u32);
        req.metadata_mut()
            .insert("x-test", MetadataValue::from_static("ok"));
        req.extensions_mut().insert("server-only");
        assert!(!has_forward_hop(req.metadata()));

        let forwarded = forwarded_request(req);
        assert!(has_forward_hop(forwarded.metadata()));
        assert_eq!(
            forwarded
                .metadata()
                .get("x-test")
                .and_then(|v| v.to_str().ok()),
            Some("ok")
        );
        assert!(forwarded.extensions().get::<&str>().is_none());
        assert_eq!(*forwarded.get_ref(), 42);
    }

    #[tokio::test]
    async fn channel_pool_rejects_invalid_and_unreachable_endpoints() {
        let pool = ChannelPool::default();
        let err = pool.get_or_connect("://bad", "peer").await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);

        let err = pool
            .get_or_connect("http://127.0.0.1:1", "peer")
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(pool.channels.lock().is_empty());
    }
}
