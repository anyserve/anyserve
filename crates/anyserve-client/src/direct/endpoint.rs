use std::collections::{HashMap, HashSet};
use std::io::SeekFrom;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::StreamExt as _;
use iroh::endpoint::{
    AfterHandshakeOutcome, BeforeConnectOutcome, Connection, EndpointHooks, RecvStream, SendStream,
    presets,
};
use iroh::{
    Endpoint, EndpointAddr, EndpointId, RelayConfig, RelayMap, RelayMode, RelayUrl, SecretKey,
    TransportAddr,
};
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::{OnceCell, Semaphore, mpsc};
use tokio::task::JoinHandle;

use super::store::{DirectObjectStore, EntryKind, InputLeaseGuard, StoredPayload};
use super::stream::{
    DIRECT_STREAM_ALPN, DirectStreamRendezvousGuard, P2pClientStream, P2pWorkerStream,
    StreamRendezvousRegistry,
};
use super::uri::{decode_direct_uri, encode_direct_uri};
use super::{
    DirectCancel, DirectConfig, DirectEndpointInfo, DirectError, DirectPath, DirectPingReport,
    DirectTransferReport, hex_lower, sha256_hex,
};
use crate::{
    DIRECT_CAPABILITY_KEY, DIRECT_CAPABILITY_VALUE, DIRECT_STREAM_CAPABILITY_KEY,
    OBJECT_SHA256_METADATA_KEY, OBJECT_SIZE_METADATA_KEY, redact_direct_uri,
};

/// ALPN identifier for AnyServe's direct object transfer protocol over `iroh`.
pub const DIRECT_ALPN: &[u8] = b"anyserve/direct/1";
/// ALPN identifier for lightweight P2P reachability & RTT probes (`anyserve p2p ping`).
pub const DIRECT_PING_ALPN: &[u8] = b"anyserve/ping/1";

const PROTO_VERSION: u8 = 1;
const STATUS_OK: u8 = 0;
const STATUS_NOT_FOUND_OR_EXPIRED: u8 = 1;
const STATUS_FETCH_LIMIT_EXCEEDED: u8 = 2;
const STATUS_CONCURRENCY_LIMIT_EXCEEDED: u8 = 3;
const STATUS_INVALID_REQUEST: u8 = 4;
const ACK_VERIFIED: u8 = 1;

const CHUNK_BYTES: usize = 256 * 1024;
const MAX_TOKEN_WIRE_LEN: usize = 128;
const CANCEL_VARINT_CODE: u32 = 1;
const REJECTED_PEER_CODE: u32 = 2;
const ACK_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
const PATH_POLL_INTERVAL: Duration = Duration::from_millis(50);
const MAX_OBJECT_RESUME_ATTEMPTS: usize = 1;

/// Path classification returned after inspecting a live `iroh` connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObservedPath {
    DirectIp,
    CustomRelay,
    PublicRelayOnly,
}

/// Classifies an established `iroh` connection's active path. Injectable so
/// tests can exercise public-relay-only protection hermetically without WAN calls.
pub trait PathClassifier: Send + Sync + std::fmt::Debug {
    fn classify(&self, conn: &Connection, has_custom_relay: bool) -> ObservedPath;
}

/// Default path classifier inspecting `Connection::paths()`.
#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultPathClassifier;

impl PathClassifier for DefaultPathClassifier {
    fn classify(&self, conn: &Connection, has_custom_relay: bool) -> ObservedPath {
        let mut saw_public_relay = false;
        let mut saw_custom_relay = false;
        for path in conn.paths().iter() {
            if !path.is_selected() {
                continue;
            }
            match path.remote_addr() {
                TransportAddr::Ip(_) => return ObservedPath::DirectIp,
                TransportAddr::Relay(url) => {
                    if has_custom_relay || !is_n0_public_relay(url) {
                        saw_custom_relay = true;
                    } else {
                        saw_public_relay = true;
                    }
                }
                _ => {}
            }
        }
        if saw_custom_relay {
            ObservedPath::CustomRelay
        } else if saw_public_relay {
            ObservedPath::PublicRelayOnly
        } else {
            ObservedPath::DirectIp
        }
    }
}

fn is_n0_public_relay(url: &RelayUrl) -> bool {
    let host = url.to_string();
    host.contains(".relay.n0.iroh.link") || host.contains(".iroh-relay.iroh.link")
}

#[derive(Debug)]
struct AllowedPeersHook {
    allowed: Arc<HashSet<EndpointId>>,
}

impl EndpointHooks for AllowedPeersHook {
    async fn before_connect(
        &self,
        remote_addr: &EndpointAddr,
        _alpn: &[u8],
    ) -> BeforeConnectOutcome {
        if self.allowed.contains(&remote_addr.id) {
            BeforeConnectOutcome::Accept
        } else {
            tracing::warn!(
                remote_peer = %remote_addr.id,
                "blocked outbound direct connect to peer outside allowed_peers"
            );
            BeforeConnectOutcome::Reject
        }
    }

    async fn after_handshake(&self, conn: &Connection) -> AfterHandshakeOutcome {
        let peer = conn.remote_id();
        if self.allowed.contains(&peer) {
            AfterHandshakeOutcome::Accept
        } else {
            tracing::warn!(remote_peer = %peer, "rejected unauthorized direct peer in TLS hook");
            AfterHandshakeOutcome::Reject {
                error_code: REJECTED_PEER_CODE.into(),
                reason: b"peer_not_allowed".to_vec(),
            }
        }
    }
}

struct PooledConn {
    conn: Connection,
    last_used: Instant,
}

type PoolKey = (EndpointId, &'static [u8]);

#[derive(Clone)]
struct ConnectionPool {
    inner: Arc<Mutex<HashMap<PoolKey, PooledConn>>>,
    max_entries: usize,
}

impl ConnectionPool {
    fn new(max_entries: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
            max_entries,
        }
    }

    fn get(&self, peer_id: EndpointId, alpn: &'static [u8]) -> Option<Connection> {
        if self.max_entries == 0 {
            return None;
        }
        let mut map = self.inner.lock().expect("direct pool lock poisoned");
        let entry = map.get_mut(&(peer_id, alpn))?;
        if entry.conn.close_reason().is_some() {
            map.remove(&(peer_id, alpn));
            return None;
        }
        entry.last_used = Instant::now();
        Some(entry.conn.clone())
    }

    fn insert(&self, peer_id: EndpointId, alpn: &'static [u8], conn: Connection) {
        if self.max_entries == 0 {
            return;
        }
        let mut map = self.inner.lock().expect("direct pool lock poisoned");
        map.retain(|_, v| v.conn.close_reason().is_none());
        if map.len() >= self.max_entries
            && !map.contains_key(&(peer_id, alpn))
            && let Some(oldest_key) = map.iter().min_by_key(|(_, v)| v.last_used).map(|(k, _)| *k)
        {
            map.remove(&oldest_key);
        }
        map.insert(
            (peer_id, alpn),
            PooledConn {
                conn,
                last_used: Instant::now(),
            },
        );
    }

    fn remove(&self, peer_id: EndpointId, alpn: &'static [u8]) {
        let mut map = self.inner.lock().expect("direct pool lock poisoned");
        map.remove(&(peer_id, alpn));
    }

    fn len(&self) -> usize {
        let mut map = self.inner.lock().expect("direct pool lock poisoned");
        map.retain(|_, v| v.conn.close_reason().is_none());
        map.len()
    }

    fn clear(&self) {
        let mut map = self.inner.lock().expect("direct pool lock poisoned");
        map.clear();
    }
}

/// Long-lived, reusable `iroh` endpoint serving and fetching `anyserve+iroh://`
/// static objects (`anyserve/direct/1`), full-duplex live P2P streams
/// (`anyserve/p2p-stream/1`), and reachability probes (`anyserve/ping/1`).
/// Share a single instance per client or worker process so cold `online()`
/// startup and QUIC peer connections are amortized across calls.
pub struct DirectEndpoint {
    endpoint: Endpoint,
    config: DirectConfig,
    store: DirectObjectStore,
    streams: StreamRendezvousRegistry,
    pool: ConnectionPool,
    has_custom_relay: bool,
    accept_task: JoinHandle<()>,
}

impl DirectEndpoint {
    /// Binds a new `iroh` endpoint using `presets::Minimal` (no n0 DNS/Pkarr
    /// discovery service), installs optional Ed25519 peer allowlist hooks,
    /// spawns its bounded multi-ALPN accept loop, and logs the public `EndpointId`.
    pub async fn bind(config: DirectConfig) -> Result<Arc<Self>, DirectError> {
        let (relay_mode, has_custom_relay) = resolve_relay_mode(&config)?;
        let secret_key = match config.secret_key_path.as_deref() {
            Some(path) => Some(load_or_create_secret_key(path)?),
            None => None,
        };
        let allowed_peers: Option<Arc<HashSet<EndpointId>>> = config
            .allowed_peers
            .as_ref()
            .map(|list| Arc::new(list.iter().copied().collect()));

        let mut builder = Endpoint::builder(presets::Minimal)
            .relay_mode(relay_mode)
            .alpns(vec![
                DIRECT_ALPN.to_vec(),
                DIRECT_STREAM_ALPN.to_vec(),
                DIRECT_PING_ALPN.to_vec(),
            ]);
        if let Some(addr) = config.bind_addr {
            builder = builder.clear_ip_transports().bind_addr(addr).map_err(|e| {
                DirectError::InvalidConfig(format!("invalid bind_addr {addr}: {e}"))
            })?;
        }
        if let Some(sk) = secret_key {
            builder = builder.secret_key(sk);
        }
        if let Some(ref allowed) = allowed_peers {
            builder = builder.hooks(AllowedPeersHook {
                allowed: Arc::clone(allowed),
            });
        }
        let endpoint = builder
            .bind()
            .await
            .map_err(|e| DirectError::Bind(e.to_string()))?;

        if !config.disable_relays {
            let _ = tokio::time::timeout(Duration::from_secs(5), endpoint.online()).await;
        }

        let endpoint_id = endpoint.id();
        tracing::info!(
            endpoint_id = %endpoint_id,
            persistent_identity = config.secret_key_path.is_some(),
            allowed_peers_enabled = config.allowed_peers.is_some(),
            advertise_direct_addrs = config.advertise_direct_addrs,
            custom_relay = has_custom_relay,
            "anyserve direct iroh endpoint ready"
        );

        let store = DirectObjectStore::new(
            config.output_cache_max_bytes,
            config.max_concurrent_fetches_per_token,
        );
        let streams = StreamRendezvousRegistry::new(
            config.max_pending_streams,
            config.idle_timeout,
            config.max_stream_frame_bytes,
        );
        let pool = ConnectionPool::new(config.max_pooled_connections);

        let conn_sem = Arc::new(Semaphore::new(config.max_concurrent_connections.max(1)));
        let max_streams = config.max_streams_per_connection.max(1);
        let idle_timeout = config.idle_timeout;
        let accept_ep = endpoint.clone();
        let accept_store = store.clone();
        let accept_streams = streams.clone();
        let path_classifier = Arc::clone(&config.path_classifier);

        let accept_task = tokio::spawn(async move {
            while let Some(incoming) = accept_ep.accept().await {
                let Ok(conn_permit) = conn_sem.clone().try_acquire_owned() else {
                    tracing::warn!("direct endpoint concurrent connection limit reached; dropping");
                    continue;
                };
                let store = accept_store.clone();
                let streams = accept_streams.clone();
                let allowed = allowed_peers.clone();
                let classifier = Arc::clone(&path_classifier);
                tokio::spawn(async move {
                    let _conn_permit = conn_permit;
                    let Ok(conn) = incoming.await else {
                        return;
                    };
                    let peer = conn.remote_id();
                    if let Some(allowlist) = &allowed
                        && !allowlist.contains(&peer)
                    {
                        tracing::warn!(remote_peer = %peer, "rejected unauthorized direct peer");
                        conn.close(REJECTED_PEER_CODE.into(), b"peer_not_allowed");
                        return;
                    }
                    match conn.alpn() {
                        DIRECT_ALPN => {
                            serve_object_connection(conn, store, max_streams, idle_timeout).await;
                        }
                        DIRECT_STREAM_ALPN => {
                            let observed = classifier.classify(&conn, has_custom_relay);
                            let path = match observed {
                                ObservedPath::DirectIp => DirectPath::Direct,
                                ObservedPath::CustomRelay | ObservedPath::PublicRelayOnly => {
                                    DirectPath::Relay
                                }
                            };
                            serve_stream_connection(conn, streams, peer, path, max_streams).await;
                        }
                        DIRECT_PING_ALPN => {
                            serve_ping_connection(conn, idle_timeout).await;
                        }
                        other => {
                            tracing::debug!(
                                alpn = %String::from_utf8_lossy(other),
                                "closing direct connection with unknown ALPN"
                            );
                            conn.close(0u32.into(), b"unknown_alpn");
                        }
                    }
                });
            }
        });

        Ok(Arc::new(Self {
            endpoint,
            config,
            store,
            streams,
            pool,
            has_custom_relay,
            accept_task,
        }))
    }

    pub fn id(&self) -> EndpointId {
        self.endpoint.id()
    }

    pub fn addr(&self) -> EndpointAddr {
        self.endpoint.addr()
    }

    pub fn config(&self) -> &DirectConfig {
        &self.config
    }

    pub fn store(&self) -> &DirectObjectStore {
        &self.store
    }

    /// Returns a live diagnostics snapshot of this endpoint, its advertised
    /// addresses/relays, connection pool, object store, and pending P2P streams.
    pub fn status(&self) -> DirectEndpointInfo {
        let addr = self.endpoint.addr();
        let (staged_inputs, cached_outputs, cached_output_bytes) = self.store.stats();
        DirectEndpointInfo {
            endpoint_id: addr.id,
            direct_addrs: addr.ip_addrs().copied().collect(),
            relay_urls: addr.relay_urls().map(|u| u.to_string()).collect(),
            pooled_connections: self.pool.len(),
            staged_inputs,
            cached_outputs,
            cached_output_bytes,
            pending_streams: self.streams.pending_count(),
        }
    }

    /// Advertises `anyserve.direct = "1"` and `anyserve.direct_stream = "1"` on a
    /// worker's `Hello.attributes` so the scheduler routes direct-object and
    /// full-duplex P2P streaming jobs to direct-capable workers.
    pub fn apply_worker_attributes(hello: &mut crate::v2::Hello) {
        hello.attributes.insert(
            DIRECT_CAPABILITY_KEY.to_owned(),
            DIRECT_CAPABILITY_VALUE.to_owned(),
        );
        hello.attributes.insert(
            DIRECT_STREAM_CAPABILITY_KEY.to_owned(),
            DIRECT_CAPABILITY_VALUE.to_owned(),
        );
    }

    /// Stages an in-memory input object for a live invocation and returns
    /// `(uri, sha256, size_bytes, InputLeaseGuard)`.
    pub fn stage_input(
        &self,
        data: Bytes,
        max_fetches: u32,
    ) -> Result<(String, String, u64, InputLeaseGuard), DirectError> {
        let size_bytes = data.len() as u64;
        let sha256 = sha256_hex(&data);
        let (token, guard) = self
            .store
            .stage_input(data, max_fetches, self.config.input_token_ttl);
        let uri = encode_direct_uri(
            &self.endpoint.addr(),
            &token,
            self.config.advertise_direct_addrs,
        )?;
        Ok((uri, sha256, size_bytes, guard))
    }

    /// Stages a file on disk for direct P2P serving (streamed in chunks without
    /// buffering the full file in RAM) and returns `(uri, sha256, size_bytes, InputLeaseGuard)`.
    pub async fn stage_input_file(
        &self,
        path: impl AsRef<Path>,
        max_fetches: u32,
    ) -> Result<(String, String, u64, InputLeaseGuard), DirectError> {
        let path = path.as_ref().to_path_buf();
        let (size_bytes, sha256) = hash_file(&path).await?;
        let (token, guard) =
            self.store
                .stage_input_file(path, size_bytes, max_fetches, self.config.input_token_ttl);
        let uri = encode_direct_uri(
            &self.endpoint.addr(),
            &token,
            self.config.advertise_direct_addrs,
        )?;
        Ok((uri, sha256, size_bytes, guard))
    }

    /// Stages an in-memory worker output object into the post-finish bounded LRU cache
    /// and returns `(uri, sha256, size_bytes)`.
    pub fn stage_output(&self, data: Bytes) -> Result<(String, String, u64), DirectError> {
        let size_bytes = data.len() as u64;
        let sha256 = sha256_hex(&data);
        let token = self
            .store
            .stage_output(data, self.config.output_cache_ttl)?;
        let uri = encode_direct_uri(
            &self.endpoint.addr(),
            &token,
            self.config.advertise_direct_addrs,
        )?;
        Ok((uri, sha256, size_bytes))
    }

    /// Stages a file-backed worker output object into the post-finish bounded cache
    /// (zero RAM payload copy) and returns `(uri, sha256, size_bytes)`.
    pub async fn stage_output_file(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<(String, String, u64), DirectError> {
        let path = path.as_ref().to_path_buf();
        let (size_bytes, sha256) = hash_file(&path).await?;
        let token = self
            .store
            .stage_output_file(path, size_bytes, self.config.output_cache_ttl)?;
        let uri = encode_direct_uri(
            &self.endpoint.addr(),
            &token,
            self.config.advertise_direct_addrs,
        )?;
        Ok((uri, sha256, size_bytes))
    }

    /// Registers a client-side rendezvous token for a full-duplex live P2P stream
    /// (`anyserve/p2p-stream/1`) and returns `(rendezvous_uri, incoming_stream_rx, guard)`.
    pub fn register_stream_rendezvous(
        &self,
        max_attaches: u32,
    ) -> Result<
        (
            String,
            mpsc::Receiver<P2pClientStream>,
            DirectStreamRendezvousGuard,
        ),
        DirectError,
    > {
        let (token, rx, guard) = self
            .streams
            .register(max_attaches, self.config.stream_rendezvous_ttl)?;
        let uri = encode_direct_uri(
            &self.endpoint.addr(),
            &token,
            self.config.advertise_direct_addrs,
        )?;
        Ok((uri, rx, guard))
    }

    /// Dials a client's `anyserve+iroh://` stream rendezvous URI on `anyserve/p2p-stream/1`,
    /// reusing pooled peer connections, enforcing path protection (`upgrade_window`),
    /// and completing the capability token handshake.
    pub async fn dial_stream(
        &self,
        raw_uri: &str,
        attempt_id: &str,
        cancel: &DirectCancel,
    ) -> Result<P2pWorkerStream, DirectError> {
        if cancel.is_cancelled() {
            return Err(DirectError::Cancelled);
        }
        let parsed = decode_direct_uri(raw_uri)?;
        let addr = parsed.endpoint_addr();
        let ((send, recv), direct_path) = self
            .open_bi_pooled(&addr, raw_uri, DIRECT_STREAM_ALPN, cancel)
            .await?;
        P2pWorkerStream::handshake(
            send,
            recv,
            parsed.endpoint_id,
            direct_path,
            &parsed.token,
            attempt_id,
            self.config.idle_timeout,
            self.config.max_stream_frame_bytes,
            cancel,
        )
        .await
    }

    /// Sends a lightweight reachability & RTT probe to a remote `DirectEndpoint`
    /// over `anyserve/ping/1`.
    pub async fn ping_peer(
        &self,
        addr: EndpointAddr,
        cancel: &DirectCancel,
    ) -> Result<DirectPingReport, DirectError> {
        if cancel.is_cancelled() {
            return Err(DirectError::Cancelled);
        }
        let peer_id = addr.id;
        let label = format!("anyserve+iroh://{peer_id}");
        let ((mut send, mut recv), path) = self
            .open_bi_pooled(&addr, &label, DIRECT_PING_ALPN, cancel)
            .await?;
        let nonce = uuid::Uuid::new_v4().as_bytes()[..8].to_vec();
        let started = Instant::now();
        io_checked(send.write_all(&nonce), self.config.idle_timeout, cancel).await?;
        let _ = send.finish();
        let mut echoed = [0u8; 8];
        io_checked(
            recv.read_exact(&mut echoed),
            self.config.idle_timeout,
            cancel,
        )
        .await?;
        let rtt = started.elapsed();
        if echoed != nonce.as_slice() {
            return Err(DirectError::Protocol("ping echo mismatch".into()));
        }
        Ok(DirectPingReport { peer_id, path, rtt })
    }

    /// Fetches an `anyserve+iroh://` object into memory from its remote provider,
    /// reusing pooled QUIC connections, enforcing path protection (`upgrade_window`),
    /// cooperative cancellation (`reset`/`stop`), per-chunk idle timeout,
    /// automatic offset-based resume on transient mid-stream drops,
    /// `anyserve.size_bytes`, and streaming `anyserve.sha256` verification.
    pub async fn fetch_object(
        &self,
        raw_uri: &str,
        metadata: &HashMap<String, String>,
        cancel: &DirectCancel,
    ) -> Result<(Bytes, DirectTransferReport), DirectError> {
        let mut buf = Vec::new();
        let report = self
            .fetch_object_to_writer(raw_uri, metadata, cancel, &mut buf)
            .await?;
        Ok((Bytes::from(buf), report))
    }

    /// Streams an `anyserve+iroh://` object directly into `writer` without
    /// buffering the entire payload in memory, enforcing size, SHA-256,
    /// cancellation, idle timeout, and single-attempt offset resume on transient drops.
    pub async fn fetch_object_to_writer<W: AsyncWrite + Unpin>(
        &self,
        raw_uri: &str,
        metadata: &HashMap<String, String>,
        cancel: &DirectCancel,
        writer: &mut W,
    ) -> Result<DirectTransferReport, DirectError> {
        if cancel.is_cancelled() {
            return Err(DirectError::Cancelled);
        }
        let parsed = decode_direct_uri(raw_uri)?;
        let expected_sha256 = metadata
            .get(OBJECT_SHA256_METADATA_KEY)
            .map(String::as_str)
            .filter(|s| !s.is_empty());
        let expected_size: Option<u64> = metadata
            .get(OBJECT_SIZE_METADATA_KEY)
            .and_then(|s| s.parse::<u64>().ok());

        if let Some(sz) = expected_size
            && sz > self.config.max_object_bytes as u64
        {
            return Err(DirectError::ObjectTooLarge {
                size: sz,
                limit: self.config.max_object_bytes,
            });
        }

        let addr = parsed.endpoint_addr();
        let mut hasher = Sha256::new();
        let mut received: u64 = 0;
        let mut total_len: Option<u64> = None;

        for attempt in 0..=MAX_OBJECT_RESUME_ATTEMPTS {
            let ((mut send, mut recv), direct_path) = self
                .open_bi_pooled(&addr, raw_uri, DIRECT_ALPN, cancel)
                .await?;

            let step = self
                .exchange_object_segment(
                    &mut send,
                    &mut recv,
                    &parsed.token,
                    received,
                    total_len.or(expected_size),
                    &mut total_len,
                    &mut received,
                    &mut hasher,
                    writer,
                    cancel,
                )
                .await;

            match step {
                Ok(ack_send) => {
                    let final_len = total_len.unwrap_or(received);
                    let actual_sha256 = hex_lower(&hasher.finalize());
                    if let Some(expected) = expected_sha256
                        && !actual_sha256.eq_ignore_ascii_case(expected)
                    {
                        let _ = ack_send.reset(CANCEL_VARINT_CODE.into());
                        return Err(DirectError::Sha256Mismatch {
                            expected: expected.to_owned(),
                            actual: actual_sha256,
                        });
                    }
                    // Acknowledge verified receipt so worker post-finish output cache evicts immediately.
                    let _ = io_checked(
                        ack_send.write_all(&[ACK_VERIFIED]),
                        ACK_WAIT_TIMEOUT,
                        cancel,
                    )
                    .await;
                    let _ = ack_send.finish();

                    return Ok(DirectTransferReport {
                        path: direct_path,
                        bytes: final_len,
                        sha256: actual_sha256,
                    });
                }
                Err(DirectError::Cancelled) => {
                    let _ = send.reset(CANCEL_VARINT_CODE.into());
                    let _ = recv.stop(CANCEL_VARINT_CODE.into());
                    return Err(DirectError::Cancelled);
                }
                Err(err @ (DirectError::Protocol(_) | DirectError::IdleTimeout))
                    if attempt < MAX_OBJECT_RESUME_ATTEMPTS
                        && received > 0
                        && total_len.is_some_and(|tot| received < tot) =>
                {
                    let _ = send.reset(CANCEL_VARINT_CODE.into());
                    let _ = recv.stop(CANCEL_VARINT_CODE.into());
                    self.pool.remove(addr.id, DIRECT_ALPN);
                    tracing::debug!(
                        peer = %addr.id,
                        received,
                        total = total_len.unwrap_or(0),
                        error = %err,
                        "retrying direct object transfer from last verified offset"
                    );
                    continue;
                }
                Err(err) => {
                    let _ = send.reset(CANCEL_VARINT_CODE.into());
                    let _ = recv.stop(CANCEL_VARINT_CODE.into());
                    return Err(err);
                }
            }
        }
        unreachable!("resume loop always returns")
    }

    async fn open_bi_pooled(
        &self,
        addr: &EndpointAddr,
        raw_uri: &str,
        alpn: &'static [u8],
        cancel: &DirectCancel,
    ) -> Result<((SendStream, RecvStream), DirectPath), DirectError> {
        if let Some(pooled) = self.pool.get(addr.id, alpn) {
            let observed = self
                .config
                .path_classifier
                .classify(&pooled, self.has_custom_relay);
            if observed != ObservedPath::PublicRelayOnly {
                match io_checked(pooled.open_bi(), self.config.idle_timeout, cancel).await {
                    Ok(pair) => {
                        let path = match observed {
                            ObservedPath::DirectIp => DirectPath::Direct,
                            ObservedPath::CustomRelay | ObservedPath::PublicRelayOnly => {
                                DirectPath::Relay
                            }
                        };
                        return Ok((pair, path));
                    }
                    Err(DirectError::Cancelled) => return Err(DirectError::Cancelled),
                    Err(_) => {
                        // Pooled connection went stale while idle; evict and redial cleanly.
                        self.pool.remove(addr.id, alpn);
                    }
                }
            } else {
                self.pool.remove(addr.id, alpn);
            }
        }

        let conn = tokio::select! {
            _ = cancel.cancelled() => return Err(DirectError::Cancelled),
            res = tokio::time::timeout(
                self.config.idle_timeout,
                self.endpoint.connect(addr.clone(), alpn),
            ) => match res {
                Ok(Ok(conn)) => conn,
                Ok(Err(e)) => {
                    let msg = e.to_string();
                    if msg.contains("peer_not_allowed") || msg.contains("rejected") {
                        return Err(DirectError::PeerRejected(format!(
                            "{}: {msg}",
                            redact_direct_uri(raw_uri)
                        )));
                    }
                    return Err(DirectError::Connect(format!(
                        "{}: {msg}",
                        redact_direct_uri(raw_uri)
                    )));
                }
                Err(_) => return Err(DirectError::IdleTimeout),
            }
        };

        let observed_path = self.wait_for_acceptable_path(&conn, cancel).await?;
        let direct_path = match observed_path {
            ObservedPath::DirectIp => DirectPath::Direct,
            ObservedPath::CustomRelay => DirectPath::Relay,
            ObservedPath::PublicRelayOnly => {
                conn.close(CANCEL_VARINT_CODE.into(), b"public_relay_throttled");
                return Err(DirectError::PublicRelayThrottled {
                    detail: format!(
                        "still on public n0 relay after {}ms upgrade window",
                        self.config.upgrade_window.as_millis()
                    ),
                });
            }
        };

        let pair = match io_checked(conn.open_bi(), self.config.idle_timeout, cancel).await {
            Ok(pair) => pair,
            Err(err @ DirectError::Cancelled) => {
                conn.close(CANCEL_VARINT_CODE.into(), b"cancelled");
                return Err(err);
            }
            Err(err) => return Err(err),
        };

        self.pool.insert(addr.id, alpn, conn);
        Ok((pair, direct_path))
    }

    async fn wait_for_acceptable_path(
        &self,
        conn: &Connection,
        cancel: &DirectCancel,
    ) -> Result<ObservedPath, DirectError> {
        let mut observed = self
            .config
            .path_classifier
            .classify(conn, self.has_custom_relay);
        if observed != ObservedPath::PublicRelayOnly {
            return Ok(observed);
        }
        let mut paths_stream = conn.paths_stream();
        let deadline = Instant::now() + self.config.upgrade_window;
        while Instant::now() < deadline {
            let sleep_for =
                PATH_POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now()));
            tokio::select! {
                _ = cancel.cancelled() => return Err(DirectError::Cancelled),
                next = paths_stream.next() => {
                    if next.is_none() {
                        break;
                    }
                }
                _ = tokio::time::sleep(sleep_for) => {}
            }
            observed = self
                .config
                .path_classifier
                .classify(conn, self.has_custom_relay);
            if observed != ObservedPath::PublicRelayOnly {
                return Ok(observed);
            }
        }
        Ok(ObservedPath::PublicRelayOnly)
    }

    #[allow(clippy::too_many_arguments)]
    async fn exchange_object_segment<'a, W: AsyncWrite + Unpin>(
        &self,
        send: &'a mut SendStream,
        recv: &mut RecvStream,
        token: &str,
        offset: u64,
        expected_total_size: Option<u64>,
        known_total_len: &mut Option<u64>,
        received: &mut u64,
        hasher: &mut Sha256,
        writer: &mut W,
        cancel: &DirectCancel,
    ) -> Result<&'a mut SendStream, DirectError> {
        let tok_bytes = token.as_bytes();
        let tok_len = u16::try_from(tok_bytes.len())
            .map_err(|_| DirectError::InvalidUri("token length overflow".into()))?;
        let mut req_buf = Vec::with_capacity(1 + 2 + tok_bytes.len() + 8);
        req_buf.push(PROTO_VERSION);
        req_buf.extend_from_slice(&tok_len.to_be_bytes());
        req_buf.extend_from_slice(tok_bytes);
        req_buf.extend_from_slice(&offset.to_be_bytes());

        io_checked(send.write_all(&req_buf), self.config.idle_timeout, cancel).await?;

        let mut status_buf = [0u8; 1];
        io_checked(
            recv.read_exact(&mut status_buf),
            self.config.idle_timeout,
            cancel,
        )
        .await?;
        match status_buf[0] {
            STATUS_OK => {}
            STATUS_NOT_FOUND_OR_EXPIRED => return Err(DirectError::NotFoundOrExpired),
            STATUS_FETCH_LIMIT_EXCEEDED => return Err(DirectError::FetchLimitExceeded),
            STATUS_CONCURRENCY_LIMIT_EXCEEDED => return Err(DirectError::ConcurrencyLimitExceeded),
            STATUS_INVALID_REQUEST => {
                return Err(DirectError::Protocol(
                    "peer rejected malformed request".into(),
                ));
            }
            other => {
                return Err(DirectError::Protocol(format!(
                    "unexpected direct response status {other}"
                )));
            }
        }

        let mut len_buf = [0u8; 8];
        io_checked(
            recv.read_exact(&mut len_buf),
            self.config.idle_timeout,
            cancel,
        )
        .await?;
        let segment_len = u64::from_be_bytes(len_buf);
        let implied_total = offset.saturating_add(segment_len);
        if let Some(exp) = expected_total_size
            && implied_total != exp
        {
            return Err(DirectError::SizeMismatch {
                expected: exp,
                actual: implied_total,
            });
        }
        if implied_total > self.config.max_object_bytes as u64 {
            return Err(DirectError::ObjectTooLarge {
                size: implied_total,
                limit: self.config.max_object_bytes,
            });
        }
        *known_total_len = Some(implied_total);

        let mut remaining = segment_len;
        let mut buf = vec![0u8; CHUNK_BYTES.min(segment_len.max(1) as usize)];
        while remaining > 0 {
            let to_read = (remaining as usize).min(buf.len());
            let Some(n) = io_checked(
                recv.read(&mut buf[..to_read]),
                self.config.idle_timeout,
                cancel,
            )
            .await?
            else {
                break;
            };
            hasher.update(&buf[..n]);
            writer
                .write_all(&buf[..n])
                .await
                .map_err(|e| DirectError::Protocol(format!("write direct object failed: {e}")))?;
            *received = received.saturating_add(n as u64);
            remaining -= n as u64;
        }
        if remaining != 0 {
            return Err(DirectError::SizeMismatch {
                expected: implied_total,
                actual: *received,
            });
        }
        let mut extra = [0u8; 1];
        if let Some(n) = io_checked(recv.read(&mut extra), self.config.idle_timeout, cancel).await?
            && n > 0
        {
            return Err(DirectError::SizeMismatch {
                expected: implied_total,
                actual: implied_total.saturating_add(n as u64),
            });
        }

        Ok(send)
    }

    pub async fn close(&self) {
        self.accept_task.abort();
        self.pool.clear();
        self.endpoint.close().await;
    }
}

impl Drop for DirectEndpoint {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

/// Lazily initialized singleton wrapper attached to [`crate::ExecutionClient`]
/// so `iroh` only binds when direct invocation is actually used.
pub struct LazyDirectEndpoint {
    config: DirectConfig,
    cell: OnceCell<Arc<DirectEndpoint>>,
}

impl LazyDirectEndpoint {
    pub fn new(config: DirectConfig) -> Self {
        Self {
            config,
            cell: OnceCell::new(),
        }
    }

    pub fn from_existing(endpoint: Arc<DirectEndpoint>) -> Self {
        let config = endpoint.config().clone();
        let cell = OnceCell::new();
        let _ = cell.set(endpoint);
        Self { config, cell }
    }

    pub fn config(&self) -> &DirectConfig {
        &self.config
    }

    pub fn get_if_initialized(&self) -> Option<Arc<DirectEndpoint>> {
        self.cell.get().map(Arc::clone)
    }

    pub async fn get_or_init(&self) -> Result<Arc<DirectEndpoint>, DirectError> {
        self.cell
            .get_or_try_init(|| DirectEndpoint::bind(self.config.clone()))
            .await
            .map(Arc::clone)
    }
}

/// Loads an existing Ed25519 secret key from `path`, or generates and persists a
/// new `0600` key file, returning its public [`EndpointId`] without binding any socket.
pub fn generate_or_load_endpoint_id(path: &Path) -> Result<EndpointId, DirectError> {
    let key = load_or_create_secret_key(path)?;
    Ok(key.public())
}

/// Loads an existing Ed25519 secret key from `path` (failing if absent) and
/// returns its public [`EndpointId`] without binding any socket.
pub fn load_endpoint_id(path: &Path) -> Result<EndpointId, DirectError> {
    if !path.exists() {
        return Err(DirectError::InvalidConfig(format!(
            "secret key file does not exist: {}",
            path.display()
        )));
    }
    let key = load_or_create_secret_key(path)?;
    Ok(key.public())
}

async fn hash_file(path: &Path) -> Result<(u64, String), DirectError> {
    let meta = tokio::fs::metadata(path)
        .await
        .map_err(|e| DirectError::InvalidConfig(format!("cannot stat {}: {e}", path.display())))?;
    if !meta.is_file() {
        return Err(DirectError::InvalidConfig(format!(
            "path is not a regular file: {}",
            path.display()
        )));
    }
    let mut file = tokio::fs::File::open(path)
        .await
        .map_err(|e| DirectError::InvalidConfig(format!("cannot open {}: {e}", path.display())))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; CHUNK_BYTES];
    let mut total = 0u64;
    loop {
        let n = file
            .read(&mut buf)
            .await
            .map_err(|e| DirectError::Protocol(format!("read {}: {e}", path.display())))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total = total.saturating_add(n as u64);
    }
    Ok((total, hex_lower(&hasher.finalize())))
}

async fn send_status_and_finish(send: &mut SendStream, status: u8) {
    let _ = send.write_all(&[status]).await;
    let _ = send.finish();
}

async fn io_ok<T, E>(
    fut: impl std::future::Future<Output = Result<T, E>>,
    timeout: Duration,
) -> bool {
    matches!(tokio::time::timeout(timeout, fut).await, Ok(Ok(_)))
}

async fn serve_object_connection(
    conn: Connection,
    store: DirectObjectStore,
    max_streams: usize,
    idle_timeout: Duration,
) {
    let stream_sem = Arc::new(Semaphore::new(max_streams));
    while let Ok((mut send, recv)) = conn.accept_bi().await {
        let Ok(permit) = stream_sem.clone().try_acquire_owned() else {
            send_status_and_finish(&mut send, STATUS_CONCURRENCY_LIMIT_EXCEEDED).await;
            continue;
        };
        let store = store.clone();
        tokio::spawn(async move {
            let _permit = permit;
            serve_object_stream(send, recv, store, idle_timeout).await;
        });
    }
}

async fn serve_stream_connection(
    conn: Connection,
    streams: StreamRendezvousRegistry,
    peer_id: EndpointId,
    path: DirectPath,
    max_streams: usize,
) {
    let stream_sem = Arc::new(Semaphore::new(max_streams));
    while let Ok((mut send, recv)) = conn.accept_bi().await {
        let Ok(permit) = stream_sem.clone().try_acquire_owned() else {
            send_status_and_finish(&mut send, super::stream::STREAM_STATUS_CONCURRENCY_LIMIT).await;
            continue;
        };
        let streams = streams.clone();
        tokio::spawn(async move {
            let _permit = permit;
            streams
                .handle_incoming_stream(send, recv, peer_id, path)
                .await;
        });
    }
}

async fn serve_ping_connection(conn: Connection, idle_timeout: Duration) {
    while let Ok((mut send, mut recv)) = conn.accept_bi().await {
        tokio::spawn(async move {
            let mut nonce = [0u8; 8];
            if io_ok(recv.read_exact(&mut nonce), idle_timeout).await {
                let _ = io_ok(send.write_all(&nonce), idle_timeout).await;
                let _ = send.finish();
            }
        });
    }
}

async fn serve_object_stream(
    mut send: SendStream,
    mut recv: RecvStream,
    store: DirectObjectStore,
    idle_timeout: Duration,
) {
    let mut head = [0u8; 3];
    if !io_ok(recv.read_exact(&mut head), idle_timeout).await {
        return;
    }
    let version = head[0];
    let tok_len = u16::from_be_bytes([head[1], head[2]]) as usize;
    if version != PROTO_VERSION || tok_len == 0 || tok_len > MAX_TOKEN_WIRE_LEN {
        send_status_and_finish(&mut send, STATUS_INVALID_REQUEST).await;
        return;
    }

    let mut tok_buf = vec![0u8; tok_len];
    let mut offset_buf = [0u8; 8];
    if !io_ok(recv.read_exact(&mut tok_buf), idle_timeout).await
        || !io_ok(recv.read_exact(&mut offset_buf), idle_timeout).await
    {
        return;
    }
    let Ok(token) = std::str::from_utf8(&tok_buf) else {
        send_status_and_finish(&mut send, STATUS_INVALID_REQUEST).await;
        return;
    };
    let offset = u64::from_be_bytes(offset_buf);

    let checked = match store.checkout(token) {
        Ok(obj) => obj,
        Err(err) => {
            let status = match err {
                DirectError::NotFoundOrExpired => STATUS_NOT_FOUND_OR_EXPIRED,
                DirectError::FetchLimitExceeded => STATUS_FETCH_LIMIT_EXCEEDED,
                DirectError::ConcurrencyLimitExceeded => STATUS_CONCURRENCY_LIMIT_EXCEEDED,
                _ => STATUS_INVALID_REQUEST,
            };
            send_status_and_finish(&mut send, status).await;
            return;
        }
    };

    let total_len = checked.payload.len();
    if offset > total_len {
        send_status_and_finish(&mut send, STATUS_INVALID_REQUEST).await;
        return;
    }
    let remaining_len = total_len - offset;

    let mut resp_head = [0u8; 9];
    resp_head[0] = STATUS_OK;
    resp_head[1..9].copy_from_slice(&remaining_len.to_be_bytes());
    if !io_ok(send.write_all(&resp_head), idle_timeout).await {
        return;
    }

    match &checked.payload {
        StoredPayload::Bytes(data) => {
            let slice = &data[offset as usize..];
            for chunk in slice.chunks(CHUNK_BYTES) {
                if !io_ok(send.write_all(chunk), idle_timeout).await {
                    return;
                }
            }
        }
        StoredPayload::File { path, .. } => {
            let Ok(mut file) = tokio::fs::File::open(path.as_ref()).await else {
                let _ = send.reset(CANCEL_VARINT_CODE.into());
                return;
            };
            if offset > 0 && file.seek(SeekFrom::Start(offset)).await.is_err() {
                let _ = send.reset(CANCEL_VARINT_CODE.into());
                return;
            }
            let mut buf = vec![0u8; CHUNK_BYTES];
            let mut left = remaining_len;
            while left > 0 {
                let want = (left as usize).min(buf.len());
                let Ok(n) = file.read(&mut buf[..want]).await else {
                    let _ = send.reset(CANCEL_VARINT_CODE.into());
                    return;
                };
                if n == 0 {
                    let _ = send.reset(CANCEL_VARINT_CODE.into());
                    return;
                }
                if !io_ok(send.write_all(&buf[..n]), idle_timeout).await {
                    return;
                }
                left -= n as u64;
            }
        }
    }
    let _ = send.finish();

    if checked.kind == EntryKind::Output {
        let mut ack = [0u8; 1];
        if io_ok(recv.read_exact(&mut ack), ACK_WAIT_TIMEOUT).await && ack[0] == ACK_VERIFIED {
            store.ack_output(checked.digest);
        }
    }
}

async fn io_checked<T, E: std::fmt::Display>(
    fut: impl std::future::Future<Output = Result<T, E>>,
    timeout: Duration,
    cancel: &DirectCancel,
) -> Result<T, DirectError> {
    tokio::select! {
        _ = cancel.cancelled() => Err(DirectError::Cancelled),
        res = tokio::time::timeout(timeout, fut) => match res {
            Ok(Ok(val)) => Ok(val),
            Ok(Err(e)) => Err(map_stream_error(e.to_string())),
            Err(_) => Err(DirectError::IdleTimeout),
        }
    }
}

fn map_stream_error(msg: String) -> DirectError {
    if msg.contains("peer_not_allowed") || msg.contains("application closed") {
        DirectError::PeerRejected(msg)
    } else {
        DirectError::Protocol(msg)
    }
}

fn resolve_relay_mode(config: &DirectConfig) -> Result<(RelayMode, bool), DirectError> {
    if config.disable_relays {
        return Ok((RelayMode::Disabled, false));
    }
    if let Some(raw) = config.relay_url.as_deref() {
        let mut configs = Vec::new();
        for part in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let url: RelayUrl = part.parse().map_err(|e| {
                DirectError::InvalidConfig(format!("invalid relay_url '{part}': {e}"))
            })?;
            // HTTP/embedded relays serve /relay + /ping over HTTP/WS without UDP QAD.
            let mut relay_cfg = RelayConfig::new(url, None);
            if let Some(tok) = config
                .relay_auth_token
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                relay_cfg = relay_cfg.with_auth_token(tok);
            }
            configs.push(relay_cfg);
        }
        if configs.is_empty() {
            return Err(DirectError::InvalidConfig(
                "relay_url must contain at least one valid URL".into(),
            ));
        }
        let map = RelayMap::from_iter(configs);
        return Ok((RelayMode::Custom(map), true));
    }
    Ok((RelayMode::Default, false))
}

fn load_or_create_secret_key(path: &Path) -> Result<SecretKey, DirectError> {
    if path.exists() {
        let raw = std::fs::read(path)
            .map_err(|e| DirectError::InvalidConfig(format!("cannot read secret_key_path: {e}")))?;
        if raw.len() == 32 {
            let bytes: [u8; 32] = raw.try_into().expect("checked 32 bytes");
            return Ok(SecretKey::from_bytes(&bytes));
        }
        let text = std::str::from_utf8(&raw)
            .map_err(|_| {
                DirectError::InvalidConfig("secret key file is not valid 32B raw or 64-hex".into())
            })?
            .trim();
        let decoded = decode_hex_32(text)?;
        return Ok(SecretKey::from_bytes(&decoded));
    }

    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(|e| {
            DirectError::InvalidConfig(format!("cannot create secret key dir: {e}"))
        })?;
    }
    let key = SecretKey::generate();
    let encoded = format!("{}\n", hex_lower(&key.to_bytes()));

    #[cfg(unix)]
    {
        use std::io::Write as _;
        use std::os::unix::fs::OpenOptionsExt as _;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .map_err(|e| {
                DirectError::InvalidConfig(format!("cannot write secret_key_path: {e}"))
            })?;
        file.write_all(encoded.as_bytes()).map_err(|e| {
            DirectError::InvalidConfig(format!("cannot write secret_key_path: {e}"))
        })?;
        file.sync_all()
            .map_err(|e| DirectError::InvalidConfig(format!("cannot sync secret_key_path: {e}")))?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, encoded.as_bytes()).map_err(|e| {
            DirectError::InvalidConfig(format!("cannot write secret_key_path: {e}"))
        })?;
    }

    Ok(key)
}

fn decode_hex_32(hex: &str) -> Result<[u8; 32], DirectError> {
    if hex.len() != 64 {
        return Err(DirectError::InvalidConfig(
            "secret key file must contain 32 raw bytes or 64 hex characters".into(),
        ));
    }
    let mut out = [0u8; 32];
    let bytes = hex.as_bytes();
    for i in 0..32 {
        let hi = from_hex_nibble(bytes[i * 2])?;
        let lo = from_hex_nibble(bytes[i * 2 + 1])?;
        out[i] = (hi << 4) | lo;
    }
    Ok(out)
}

fn from_hex_nibble(b: u8) -> Result<u8, DirectError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(DirectError::InvalidConfig(
            "secret key file contains non-hex characters".into(),
        )),
    }
}
