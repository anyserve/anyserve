//! `iroh`-backed peer-to-peer direct data plane (`anyserve+iroh://`) for static
//! large objects (`anyserve/direct/1`) and full-duplex live streaming (`anyserve/p2p-stream/1`).

mod endpoint;
mod store;
pub mod stream;

#[cfg(test)]
mod tests;

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use sha2::{Digest as _, Sha256};
use tokio::sync::watch;
use url::Url;

pub use iroh::endpoint::Connection as IrohConnection;
pub use iroh::{EndpointAddr, EndpointId, RelayUrl, TransportAddr};

pub use endpoint::{
    DIRECT_ALPN, DIRECT_PING_ALPN, DefaultPathClassifier, DirectEndpoint, LazyDirectEndpoint,
    ObservedPath, PathClassifier, generate_or_load_endpoint_id, load_endpoint_id,
};
pub use store::{DirectObjectStore, InputLeaseGuard};
pub use stream::{
    DIRECT_STREAM_ALPN, DirectStreamFrame, DirectStreamInput, DirectStreamRendezvousGuard,
    DirectStreamReport, P2pClientStream, P2pWorkerStream,
};

pub const DIRECT_RELAY_URL_ENV: &str = "ANYSERVE_DIRECT_RELAY_URL";
pub const DIRECT_RELAY_TOKEN_ENV: &str = "ANYSERVE_DIRECT_RELAY_TOKEN";
pub const DIRECT_SECRET_KEY_PATH_ENV: &str = "ANYSERVE_DIRECT_SECRET_KEY_PATH";

pub const DEFAULT_DIRECT_THRESHOLD_BYTES: usize = 1024 * 1024;
pub const DEFAULT_INLINE_FALLBACK_LIMIT_BYTES: usize = 8 * 1024 * 1024;
pub const DEFAULT_UPGRADE_WINDOW: Duration = Duration::from_millis(1_500);
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_INPUT_TOKEN_TTL: Duration = Duration::from_secs(300);
pub const DEFAULT_OUTPUT_CACHE_MAX_BYTES: usize = 512 * 1024 * 1024;
pub const DEFAULT_OUTPUT_CACHE_TTL: Duration = Duration::from_secs(60);
pub const DEFAULT_MAX_CONCURRENT_CONNECTIONS: usize = 64;
pub const DEFAULT_MAX_POOLED_CONNECTIONS: usize = 64;
pub const DEFAULT_MAX_STREAMS_PER_CONNECTION: usize = 16;
pub const DEFAULT_MAX_CONCURRENT_FETCHES_PER_TOKEN: u32 = 2;
pub const DEFAULT_MAX_OBJECT_BYTES: usize = 1024 * 1024 * 1024;
pub const DEFAULT_MAX_PENDING_STREAMS: usize = 256;
pub const DEFAULT_STREAM_RENDEZVOUS_TTL: Duration = Duration::from_secs(120);
pub const DEFAULT_MAX_STREAM_FRAME_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_INPUT_FETCHES_LIMIT: u32 = 20;

pub(crate) type TokenDigest = [u8; 32];
pub(crate) const CANCEL_VARINT_CODE: u32 = 1;
pub(crate) const MAX_TOKEN_WIRE_LEN: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DirectPath {
    Direct,
    Relay,
}

impl DirectPath {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Relay => "relay",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectTransferReport {
    pub path: DirectPath,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectEndpointInfo {
    pub endpoint_id: EndpointId,
    pub direct_addrs: Vec<SocketAddr>,
    pub relay_urls: Vec<String>,
    pub pooled_connections: usize,
    pub staged_inputs: usize,
    pub cached_outputs: usize,
    pub cached_output_bytes: usize,
    pub pending_streams: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectPingReport {
    pub peer_id: EndpointId,
    pub path: DirectPath,
    pub rtt: Duration,
}

/// Cooperative cancellation signal bridged into active QUIC streams.
#[derive(Clone, Debug)]
pub struct DirectCancel {
    tx: Arc<watch::Sender<bool>>,
    rx: watch::Receiver<bool>,
}

impl Default for DirectCancel {
    fn default() -> Self {
        Self::new()
    }
}

impl DirectCancel {
    pub fn new() -> Self {
        let (tx, rx) = watch::channel(false);
        Self {
            tx: Arc::new(tx),
            rx,
        }
    }

    pub fn cancel(&self) {
        let _ = self.tx.send(true);
    }

    pub fn is_cancelled(&self) -> bool {
        *self.rx.borrow()
    }

    pub async fn cancelled(&self) {
        let mut rx = self.rx.clone();
        if *rx.borrow_and_update() {
            return;
        }
        while rx.changed().await.is_ok() {
            if *rx.borrow() {
                return;
            }
        }
    }
}

/// Configuration for an `iroh` direct P2P data-plane endpoint.
#[derive(Clone)]
pub struct DirectConfig {
    pub relay_url: Option<String>,
    pub relay_auth_token: Option<String>,
    pub disable_relays: bool,
    pub bind_addr: Option<SocketAddr>,
    pub secret_key_path: Option<PathBuf>,
    pub allowed_peers: Option<Vec<EndpointId>>,
    pub advertise_direct_addrs: bool,
    pub threshold_bytes: usize,
    pub inline_fallback_limit_bytes: usize,
    pub upgrade_window: Duration,
    pub idle_timeout: Duration,
    pub input_token_ttl: Duration,
    pub output_cache_max_bytes: usize,
    pub output_cache_ttl: Duration,
    pub max_concurrent_connections: usize,
    pub max_pooled_connections: usize,
    pub max_streams_per_connection: usize,
    pub max_concurrent_fetches_per_token: u32,
    pub max_object_bytes: usize,
    pub max_pending_streams: usize,
    pub stream_rendezvous_ttl: Duration,
    pub max_stream_frame_bytes: usize,
    pub fallback_to_relay: bool,
    pub path_classifier: Arc<dyn PathClassifier>,
}

fn env_opt(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

impl Default for DirectConfig {
    fn default() -> Self {
        Self {
            relay_url: env_opt(DIRECT_RELAY_URL_ENV),
            relay_auth_token: env_opt(DIRECT_RELAY_TOKEN_ENV),
            disable_relays: false,
            bind_addr: None,
            secret_key_path: env_opt(DIRECT_SECRET_KEY_PATH_ENV).map(PathBuf::from),
            allowed_peers: None,
            advertise_direct_addrs: true,
            threshold_bytes: DEFAULT_DIRECT_THRESHOLD_BYTES,
            inline_fallback_limit_bytes: DEFAULT_INLINE_FALLBACK_LIMIT_BYTES,
            upgrade_window: DEFAULT_UPGRADE_WINDOW,
            idle_timeout: DEFAULT_IDLE_TIMEOUT,
            input_token_ttl: DEFAULT_INPUT_TOKEN_TTL,
            output_cache_max_bytes: DEFAULT_OUTPUT_CACHE_MAX_BYTES,
            output_cache_ttl: DEFAULT_OUTPUT_CACHE_TTL,
            max_concurrent_connections: DEFAULT_MAX_CONCURRENT_CONNECTIONS,
            max_pooled_connections: DEFAULT_MAX_POOLED_CONNECTIONS,
            max_streams_per_connection: DEFAULT_MAX_STREAMS_PER_CONNECTION,
            max_concurrent_fetches_per_token: DEFAULT_MAX_CONCURRENT_FETCHES_PER_TOKEN,
            max_object_bytes: DEFAULT_MAX_OBJECT_BYTES,
            max_pending_streams: DEFAULT_MAX_PENDING_STREAMS,
            stream_rendezvous_ttl: DEFAULT_STREAM_RENDEZVOUS_TTL,
            max_stream_frame_bytes: DEFAULT_MAX_STREAM_FRAME_BYTES,
            fallback_to_relay: true,
            path_classifier: Arc::new(DefaultPathClassifier),
        }
    }
}

impl fmt::Debug for DirectConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DirectConfig")
            .field("relay_url", &self.relay_url)
            .field(
                "relay_auth_token",
                &self.relay_auth_token.as_ref().map(|_| "[configured]"),
            )
            .field("disable_relays", &self.disable_relays)
            .field("bind_addr", &self.bind_addr)
            .field(
                "secret_key_path",
                &self.secret_key_path.as_ref().map(|_| "[configured]"),
            )
            .field(
                "allowed_peers_count",
                &self.allowed_peers.as_ref().map(Vec::len),
            )
            .field("advertise_direct_addrs", &self.advertise_direct_addrs)
            .field("threshold_bytes", &self.threshold_bytes)
            .field("fallback_to_relay", &self.fallback_to_relay)
            .finish_non_exhaustive()
    }
}

/// Structured errors returned by the direct data plane.
#[derive(Debug, Clone)]
pub enum DirectError {
    InvalidUri(String),
    InvalidConfig(String),
    Bind(String),
    Connect(String),
    PeerRejected(String),
    NotFoundOrExpired,
    FetchLimitExceeded,
    ConcurrencyLimitExceeded,
    PublicRelayThrottled { detail: String },
    Sha256Mismatch { expected: String, actual: String },
    SizeMismatch { expected: u64, actual: u64 },
    ObjectTooLarge { size: u64, limit: usize },
    OutputCacheExceeded { size: usize, limit: usize },
    Cancelled,
    IdleTimeout,
    Protocol(String),
}

impl DirectError {
    pub fn error_code(&self) -> &'static str {
        match self {
            Self::PublicRelayThrottled { .. } => crate::ERROR_CODE_DIRECT_PUBLIC_RELAY_THROTTLED,
            Self::PeerRejected(_) => "direct_peer_rejected",
            Self::NotFoundOrExpired => "direct_token_expired",
            Self::FetchLimitExceeded => "direct_fetch_limit_exceeded",
            Self::Sha256Mismatch { .. } => "direct_sha256_mismatch",
            Self::SizeMismatch { .. } => "direct_size_mismatch",
            Self::Cancelled => "cancelled",
            Self::IdleTimeout => "direct_idle_timeout",
            _ => "direct_transfer_failed",
        }
    }

    pub fn to_attempt_failure_outcome(&self) -> crate::v2::finish::Outcome {
        crate::v2::finish::Outcome::Failed(crate::v2::ErrorInfo {
            code: self.error_code().to_owned(),
            message: self.to_string(),
            retryable: false,
        })
    }

    pub fn into_status(self) -> tonic::Status {
        use tonic::Code;
        let code = match &self {
            Self::InvalidUri(_) | Self::InvalidConfig(_) => Code::InvalidArgument,
            Self::Cancelled => Code::Cancelled,
            Self::IdleTimeout => Code::DeadlineExceeded,
            Self::PublicRelayThrottled { .. }
            | Self::NotFoundOrExpired
            | Self::FetchLimitExceeded
            | Self::PeerRejected(_) => Code::FailedPrecondition,
            Self::ConcurrencyLimitExceeded
            | Self::ObjectTooLarge { .. }
            | Self::OutputCacheExceeded { .. } => Code::ResourceExhausted,
            Self::Sha256Mismatch { .. } | Self::SizeMismatch { .. } => Code::DataLoss,
            Self::Bind(_) | Self::Connect(_) | Self::Protocol(_) => Code::Unavailable,
        };
        tonic::Status::new(code, self.to_string())
    }
}

impl fmt::Display for DirectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUri(m) => write!(f, "invalid direct URI: {m}"),
            Self::InvalidConfig(m) => write!(f, "invalid direct config: {m}"),
            Self::Bind(m) => write!(f, "failed to bind direct iroh endpoint: {m}"),
            Self::Connect(m) => write!(f, "failed to connect to direct peer: {m}"),
            Self::PeerRejected(m) => write!(f, "direct peer rejected connection: {m}"),
            Self::NotFoundOrExpired => write!(f, "direct object token not found or expired"),
            Self::FetchLimitExceeded => write!(f, "direct object token fetch limit exceeded"),
            Self::ConcurrencyLimitExceeded => {
                write!(f, "direct object token concurrent fetch limit exceeded")
            }
            Self::PublicRelayThrottled { detail } => write!(
                f,
                "direct transfer blocked on rate-limited public n0 relay ({detail}); configure {DIRECT_RELAY_URL_ENV} or unblock UDP"
            ),
            Self::Sha256Mismatch { expected, actual } => {
                write!(
                    f,
                    "direct object sha256 mismatch: expected {expected}, got {actual}"
                )
            }
            Self::SizeMismatch { expected, actual } => write!(
                f,
                "direct object size mismatch: expected {expected} bytes, got {actual} bytes"
            ),
            Self::ObjectTooLarge { size, limit } => write!(
                f,
                "direct object size {size} bytes exceeds configured max_object_bytes ({limit})"
            ),
            Self::OutputCacheExceeded { size, limit } => write!(
                f,
                "direct output size {size} bytes exceeds output_cache_max_bytes ({limit})"
            ),
            Self::Cancelled => write!(f, "direct transfer cancelled"),
            Self::IdleTimeout => write!(f, "direct transfer idle timeout"),
            Self::Protocol(m) => write!(f, "direct protocol error: {m}"),
        }
    }
}

impl std::error::Error for DirectError {}

/// Decoded `anyserve+iroh://<endpoint-id>/<token>?relay=<url>&addr=<ip:port>`.
#[derive(Clone, PartialEq, Eq)]
pub struct ParsedDirectUri {
    pub endpoint_id: EndpointId,
    pub token: String,
    pub addrs: Vec<TransportAddr>,
}

impl ParsedDirectUri {
    pub fn endpoint_addr(&self) -> EndpointAddr {
        EndpointAddr::from_parts(self.endpoint_id, self.addrs.clone())
    }
}

impl fmt::Debug for ParsedDirectUri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        struct RedactedAddr<'a>(&'a TransportAddr);
        impl fmt::Debug for RedactedAddr<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self.0 {
                    TransportAddr::Ip(_) => f.write_str("Ip([redacted])"),
                    TransportAddr::Relay(url) => write!(f, "Relay({url})"),
                    _ => f.write_str("[other]"),
                }
            }
        }
        struct RedactedList<'a>(&'a [TransportAddr]);
        impl fmt::Debug for RedactedList<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_list()
                    .entries(self.0.iter().map(RedactedAddr))
                    .finish()
            }
        }
        f.debug_struct("ParsedDirectUri")
            .field("endpoint_id", &self.endpoint_id)
            .field("token", &"[redacted]")
            .field("addrs", &RedactedList(&self.addrs))
            .finish()
    }
}

pub fn encode_direct_uri(
    addr: &EndpointAddr,
    token: &str,
    advertise_direct_addrs: bool,
) -> Result<String, DirectError> {
    validate_token(token)?;
    let mut url = Url::parse(&format!(
        "{}://{}/{token}",
        crate::DIRECT_URI_SCHEME,
        addr.id
    ))
    .map_err(|e| DirectError::InvalidUri(e.to_string()))?;
    let mut has_q = false;
    {
        let mut q = url.query_pairs_mut();
        for relay in addr.relay_urls() {
            q.append_pair("relay", relay.as_str());
            has_q = true;
        }
        if advertise_direct_addrs {
            for ip in addr.ip_addrs() {
                q.append_pair("addr", &ip.to_string());
                has_q = true;
            }
        }
    }
    if !has_q {
        url.set_query(None);
    }
    Ok(url.into())
}

pub fn decode_direct_uri(raw: &str) -> Result<ParsedDirectUri, DirectError> {
    let url = Url::parse(raw).map_err(|e| DirectError::InvalidUri(e.to_string()))?;
    if url.scheme() != crate::DIRECT_URI_SCHEME {
        return Err(DirectError::InvalidUri(format!(
            "expected scheme '{}', got '{}'",
            crate::DIRECT_URI_SCHEME,
            url.scheme()
        )));
    }
    let endpoint_id: EndpointId = url
        .host_str()
        .ok_or_else(|| DirectError::InvalidUri("missing endpoint id".into()))?
        .parse()
        .map_err(|e| DirectError::InvalidUri(format!("invalid endpoint id: {e}")))?;
    let token = url.path().trim_start_matches('/').to_owned();
    validate_token(&token)?;

    let mut addrs = Vec::new();
    for (k, v) in url.query_pairs() {
        match k.as_ref() {
            "relay" => addrs
                .push(TransportAddr::Relay(v.parse().map_err(|e| {
                    DirectError::InvalidUri(format!("invalid relay url: {e}"))
                })?)),
            "addr" => addrs
                .push(TransportAddr::Ip(v.parse().map_err(|e| {
                    DirectError::InvalidUri(format!("invalid socket addr: {e}"))
                })?)),
            _ => {}
        }
    }
    Ok(ParsedDirectUri {
        endpoint_id,
        token,
        addrs,
    })
}

fn validate_token(token: &str) -> Result<(), DirectError> {
    if token.is_empty()
        || token.len() > MAX_TOKEN_WIRE_LEN
        || !token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(DirectError::InvalidUri(format!(
            "object token must be 1..={MAX_TOKEN_WIRE_LEN} ASCII [a-zA-Z0-9_-] characters"
        )));
    }
    Ok(())
}

/// Derives per-job input token fetch allowance from `ExecutionPolicy::max_attempts` (`3..=20`).
pub fn derive_input_max_fetches(policy_max_attempts: Option<u32>) -> u32 {
    policy_max_attempts
        .filter(|&n| n > 0)
        .unwrap_or(3)
        .clamp(3, MAX_INPUT_FETCHES_LIMIT)
}

pub(crate) fn token_digest(token: &str) -> TokenDigest {
    Sha256::digest(token.as_bytes()).into()
}

pub(crate) fn generate_token() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

pub(crate) fn sha256_hex(data: &[u8]) -> String {
    hex_lower(&Sha256::digest(data))
}

pub(crate) fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub(crate) async fn send_status_and_finish(send: &mut iroh::endpoint::SendStream, status: u8) {
    let _ = send.write_all(&[status]).await;
    let _ = send.finish();
}

pub(crate) async fn io_ok<T, E>(
    fut: impl std::future::Future<Output = Result<T, E>>,
    timeout: Duration,
) -> bool {
    matches!(tokio::time::timeout(timeout, fut).await, Ok(Ok(_)))
}

pub(crate) async fn io_checked<T, E: fmt::Display>(
    fut: impl std::future::Future<Output = Result<T, E>>,
    timeout: Duration,
    cancel: &DirectCancel,
) -> Result<T, DirectError> {
    tokio::select! {
        _ = cancel.cancelled() => Err(DirectError::Cancelled),
        res = tokio::time::timeout(timeout, fut) => match res {
            Ok(Ok(val)) => Ok(val),
            Ok(Err(e)) => {
                let msg = e.to_string();
                if msg.contains("peer_not_allowed") || msg.contains("application closed") {
                    Err(DirectError::PeerRejected(msg))
                } else {
                    Err(DirectError::Protocol(msg))
                }
            }
            Err(_) => Err(DirectError::IdleTimeout),
        }
    }
}

pub(crate) async fn resolve_direct_outputs(
    endpoint: &DirectEndpoint,
    cancel: &DirectCancel,
    outputs: &mut [crate::v2::Object],
    mut reports: Option<&mut Vec<DirectTransferReport>>,
) -> Result<(), DirectError> {
    for obj in outputs {
        let uri = match &obj.body {
            Some(crate::v2::object::Body::Uri(u)) if crate::is_direct_uri(u) => u.clone(),
            _ => continue,
        };
        let (bytes, report) = endpoint.fetch_object(&uri, &obj.metadata, cancel).await?;
        obj.body = Some(crate::v2::object::Body::Inline(bytes));
        if let Some(list) = reports.as_deref_mut() {
            list.push(report);
        }
    }
    Ok(())
}
