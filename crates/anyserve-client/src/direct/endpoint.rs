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
use super::{
    CANCEL_VARINT_CODE, DirectCancel, DirectConfig, DirectEndpointInfo, DirectError, DirectPath,
    DirectPingReport, DirectTransferReport, MAX_TOKEN_WIRE_LEN, decode_direct_uri,
    encode_direct_uri, hex_lower, io_checked, io_ok, send_status_and_finish, sha256_hex,
};
use crate::{
    DIRECT_CAPABILITY_KEY, DIRECT_CAPABILITY_VALUE, DIRECT_STREAM_CAPABILITY_KEY,
    OBJECT_SHA256_METADATA_KEY, OBJECT_SIZE_METADATA_KEY, redact_direct_uri,
};

pub const DIRECT_ALPN: &[u8] = b"anyserve/direct/1";
pub const DIRECT_PING_ALPN: &[u8] = b"anyserve/ping/1";

const PROTO_VERSION: u8 = 1;
const STATUS_OK: u8 = 0;
const STATUS_NOT_FOUND_OR_EXPIRED: u8 = 1;
const STATUS_FETCH_LIMIT_EXCEEDED: u8 = 2;
const STATUS_CONCURRENCY_LIMIT_EXCEEDED: u8 = 3;
const STATUS_INVALID_REQUEST: u8 = 4;
const ACK_VERIFIED: u8 = 1;
const CHUNK_BYTES: usize = 256 * 1024;
const REJECTED_PEER_CODE: u32 = 2;
const ACK_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
const PATH_POLL_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObservedPath {
    DirectIp,
    CustomRelay,
    PublicRelayOnly,
}

impl ObservedPath {
    fn to_direct_path(self) -> DirectPath {
        match self {
            Self::DirectIp => DirectPath::Direct,
            Self::CustomRelay | Self::PublicRelayOnly => DirectPath::Relay,
        }
    }
}

pub trait PathClassifier: Send + Sync + std::fmt::Debug {
    fn classify(&self, conn: &Connection, has_custom_relay: bool) -> ObservedPath;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultPathClassifier;

impl PathClassifier for DefaultPathClassifier {
    fn classify(&self, conn: &Connection, has_custom_relay: bool) -> ObservedPath {
        let (mut saw_public, mut saw_custom) = (false, false);
        for path in conn.paths().iter().filter(|p| p.is_selected()) {
            match path.remote_addr() {
                TransportAddr::Ip(_) => return ObservedPath::DirectIp,
                TransportAddr::Relay(url) => {
                    let host = url.to_string();
                    let is_n0 = host.contains(".relay.n0.iroh.link")
                        || host.contains(".iroh-relay.iroh.link");
                    if has_custom_relay || !is_n0 {
                        saw_custom = true;
                    } else {
                        saw_public = true;
                    }
                }
                _ => {}
            }
        }
        if saw_custom {
            ObservedPath::CustomRelay
        } else if saw_public {
            ObservedPath::PublicRelayOnly
        } else {
            ObservedPath::DirectIp
        }
    }
}

#[derive(Debug)]
struct AllowedPeersHook(Arc<HashSet<EndpointId>>);

impl EndpointHooks for AllowedPeersHook {
    async fn before_connect(&self, remote: &EndpointAddr, _: &[u8]) -> BeforeConnectOutcome {
        if self.0.contains(&remote.id) {
            BeforeConnectOutcome::Accept
        } else {
            tracing::warn!(remote_peer = %remote.id, "blocked outbound connect outside allowed_peers");
            BeforeConnectOutcome::Reject
        }
    }

    async fn after_handshake(&self, conn: &Connection) -> AfterHandshakeOutcome {
        let peer = conn.remote_id();
        if self.0.contains(&peer) {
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

type PoolKey = (EndpointId, &'static [u8]);

#[derive(Clone)]
struct ConnectionPool {
    inner: Arc<Mutex<HashMap<PoolKey, (Connection, Instant)>>>,
    max: usize,
}

impl ConnectionPool {
    fn new(max: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
            max,
        }
    }

    fn get(&self, key: PoolKey) -> Option<Connection> {
        if self.max == 0 {
            return None;
        }
        let mut map = self.inner.lock().expect("direct pool poisoned");
        let (conn, ts) = map.get_mut(&key)?;
        if conn.close_reason().is_some() {
            map.remove(&key);
            return None;
        }
        *ts = Instant::now();
        Some(conn.clone())
    }

    fn insert(&self, key: PoolKey, conn: Connection) {
        if self.max == 0 {
            return;
        }
        let mut map = self.inner.lock().expect("direct pool poisoned");
        map.retain(|_, (c, _)| c.close_reason().is_none());
        if map.len() >= self.max
            && !map.contains_key(&key)
            && let Some(oldest) = map.iter().min_by_key(|(_, (_, t))| *t).map(|(k, _)| *k)
        {
            map.remove(&oldest);
        }
        map.insert(key, (conn, Instant::now()));
    }

    fn remove(&self, key: PoolKey) {
        self.inner
            .lock()
            .expect("direct pool poisoned")
            .remove(&key);
    }

    fn len(&self) -> usize {
        let mut map = self.inner.lock().expect("direct pool poisoned");
        map.retain(|_, (c, _)| c.close_reason().is_none());
        map.len()
    }
}

/// Long-lived reusable `iroh` endpoint serving objects, P2P streams, and pings.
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
    pub async fn bind(config: DirectConfig) -> Result<Arc<Self>, DirectError> {
        let (relay_mode, has_custom_relay) = resolve_relay_mode(&config)?;
        let secret_key = config
            .secret_key_path
            .as_deref()
            .map(load_or_create_secret_key)
            .transpose()?;
        let allowed: Option<Arc<HashSet<EndpointId>>> = config
            .allowed_peers
            .as_ref()
            .map(|l| Arc::new(l.iter().copied().collect()));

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
        if let Some(ref set) = allowed {
            builder = builder.hooks(AllowedPeersHook(Arc::clone(set)));
        }
        let endpoint = builder
            .bind()
            .await
            .map_err(|e| DirectError::Bind(e.to_string()))?;
        if !config.disable_relays {
            let _ = tokio::time::timeout(Duration::from_secs(5), endpoint.online()).await;
        }
        tracing::info!(endpoint_id = %endpoint.id(), custom_relay = has_custom_relay, "direct iroh endpoint ready");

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
        let idle = config.idle_timeout;
        let (ep_c, store_c, streams_c, clf) = (
            endpoint.clone(),
            store.clone(),
            streams.clone(),
            Arc::clone(&config.path_classifier),
        );

        let accept_task = tokio::spawn(async move {
            while let Some(incoming) = ep_c.accept().await {
                let Ok(permit) = conn_sem.clone().try_acquire_owned() else {
                    continue;
                };
                let (store, streams, allowed, clf) = (
                    store_c.clone(),
                    streams_c.clone(),
                    allowed.clone(),
                    Arc::clone(&clf),
                );
                tokio::spawn(async move {
                    let _permit = permit;
                    let Ok(conn) = incoming.await else {
                        return;
                    };
                    let peer = conn.remote_id();
                    if allowed.as_ref().is_some_and(|set| !set.contains(&peer)) {
                        conn.close(REJECTED_PEER_CODE.into(), b"peer_not_allowed");
                        return;
                    }
                    match conn.alpn() {
                        DIRECT_ALPN => {
                            accept_bounded(
                                conn,
                                max_streams,
                                Some(STATUS_CONCURRENCY_LIMIT_EXCEEDED),
                                move |s, r| {
                                    let store = store.clone();
                                    async move { serve_object_stream(s, r, store, idle).await }
                                },
                            )
                            .await;
                        }
                        DIRECT_STREAM_ALPN => {
                            let path = clf.classify(&conn, has_custom_relay).to_direct_path();
                            accept_bounded(
                                conn,
                                max_streams,
                                Some(super::stream::STREAM_STATUS_CONCURRENCY_LIMIT),
                                move |s, r| {
                                    let streams = streams.clone();
                                    async move {
                                        streams.handle_incoming_stream(s, r, peer, path).await
                                    }
                                },
                            )
                            .await;
                        }
                        DIRECT_PING_ALPN => {
                            accept_bounded(
                                conn,
                                max_streams,
                                None,
                                move |mut s, mut r| async move {
                                    let mut n = [0u8; 8];
                                    if io_ok(r.read_exact(&mut n), idle).await {
                                        let _ = io_ok(s.write_all(&n), idle).await;
                                        let _ = s.finish();
                                    }
                                },
                            )
                            .await;
                        }
                        _ => conn.close(0u32.into(), b"unknown_alpn"),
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

    pub fn apply_worker_attributes(hello: &mut crate::v2::Hello) {
        for key in [DIRECT_CAPABILITY_KEY, DIRECT_STREAM_CAPABILITY_KEY] {
            hello
                .attributes
                .insert(key.to_owned(), DIRECT_CAPABILITY_VALUE.to_owned());
        }
    }

    fn encode_uri(&self, token: &str) -> Result<String, DirectError> {
        encode_direct_uri(
            &self.endpoint.addr(),
            token,
            self.config.advertise_direct_addrs,
        )
    }

    pub fn stage_input(
        &self,
        data: Bytes,
        max_fetches: u32,
    ) -> Result<(String, String, u64, InputLeaseGuard), DirectError> {
        let (size, sha) = (data.len() as u64, sha256_hex(&data));
        let (tok, guard) = self
            .store
            .stage_input(data, max_fetches, self.config.input_token_ttl);
        Ok((self.encode_uri(&tok)?, sha, size, guard))
    }

    pub async fn stage_input_file(
        &self,
        path: impl AsRef<Path>,
        max_fetches: u32,
    ) -> Result<(String, String, u64, InputLeaseGuard), DirectError> {
        let path = path.as_ref().to_path_buf();
        let (size, sha) = hash_file(&path).await?;
        let (tok, guard) =
            self.store
                .stage_input_file(path, size, max_fetches, self.config.input_token_ttl);
        Ok((self.encode_uri(&tok)?, sha, size, guard))
    }

    pub fn stage_output(&self, data: Bytes) -> Result<(String, String, u64), DirectError> {
        let (size, sha) = (data.len() as u64, sha256_hex(&data));
        let tok = self
            .store
            .stage_output(data, self.config.output_cache_ttl)?;
        Ok((self.encode_uri(&tok)?, sha, size))
    }

    pub async fn stage_output_file(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<(String, String, u64), DirectError> {
        let path = path.as_ref().to_path_buf();
        let (size, sha) = hash_file(&path).await?;
        let tok = self
            .store
            .stage_output_file(path, size, self.config.output_cache_ttl)?;
        Ok((self.encode_uri(&tok)?, sha, size))
    }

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
        let (tok, rx, guard) = self
            .streams
            .register(max_attaches, self.config.stream_rendezvous_ttl)?;
        Ok((self.encode_uri(&tok)?, rx, guard))
    }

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
        let ((send, recv), path) = self
            .open_bi_pooled(&parsed.endpoint_addr(), raw_uri, DIRECT_STREAM_ALPN, cancel)
            .await?;
        P2pWorkerStream::handshake(
            send,
            recv,
            parsed.endpoint_id,
            path,
            &parsed.token,
            attempt_id,
            self.config.idle_timeout,
            self.config.max_stream_frame_bytes,
            cancel,
        )
        .await
    }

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
        let nonce: [u8; 8] = uuid::Uuid::new_v4().as_bytes()[..8].try_into().unwrap();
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
        if echoed != nonce {
            return Err(DirectError::Protocol("ping echo mismatch".into()));
        }
        Ok(DirectPingReport {
            peer_id,
            path,
            rtt: started.elapsed(),
        })
    }

    /// Fetches an `anyserve+iroh://` object directly into a destination `Vec<u8>`
    /// (zero bounce-buffer copy), with SHA-256 verification and offset resume.
    pub async fn fetch_object(
        &self,
        raw_uri: &str,
        metadata: &HashMap<String, String>,
        cancel: &DirectCancel,
    ) -> Result<(Bytes, DirectTransferReport), DirectError> {
        let mut out = Vec::new();
        let report = self
            .fetch_object_into(
                raw_uri,
                metadata,
                cancel,
                FetchSink::<tokio::io::Sink>::Vec(&mut out),
            )
            .await?;
        Ok((Bytes::from(out), report))
    }

    /// Streams an `anyserve+iroh://` object directly into `writer` without buffering
    /// the entire payload in memory, with SHA-256 verification and offset resume.
    pub async fn fetch_object_to_writer<W: AsyncWrite + Unpin>(
        &self,
        raw_uri: &str,
        metadata: &HashMap<String, String>,
        cancel: &DirectCancel,
        writer: &mut W,
    ) -> Result<DirectTransferReport, DirectError> {
        self.fetch_object_into(raw_uri, metadata, cancel, FetchSink::Writer(writer))
            .await
    }

    async fn fetch_object_into<W: AsyncWrite + Unpin>(
        &self,
        raw_uri: &str,
        metadata: &HashMap<String, String>,
        cancel: &DirectCancel,
        mut sink: FetchSink<'_, W>,
    ) -> Result<DirectTransferReport, DirectError> {
        if cancel.is_cancelled() {
            return Err(DirectError::Cancelled);
        }
        let parsed = decode_direct_uri(raw_uri)?;
        let expected_sha = metadata
            .get(OBJECT_SHA256_METADATA_KEY)
            .map(String::as_str)
            .filter(|s| !s.is_empty());
        let expected_size = metadata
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
        let idle = self.config.idle_timeout;
        let mut hasher = Sha256::new();
        let mut received = 0u64;
        let mut total_len: Option<u64> = None;

        for attempt in 0..=1 {
            let ((mut send, mut recv), path) = self
                .open_bi_pooled(&addr, raw_uri, DIRECT_ALPN, cancel)
                .await?;
            let seg = async {
                let total = self
                    .exchange_object_header(
                        &mut send,
                        &mut recv,
                        &parsed.token,
                        received,
                        total_len.or(expected_size),
                        cancel,
                    )
                    .await
                    .map_err(SegmentReadError::Peer)?;
                total_len = Some(total);
                sink.read_segment(&mut recv, &mut received, total, &mut hasher, idle, cancel)
                    .await?;
                let mut extra = [0u8; 1];
                if let Some(n) = io_checked(recv.read(&mut extra), idle, cancel)
                    .await
                    .map_err(SegmentReadError::Peer)?
                    && n > 0
                {
                    return Err(SegmentReadError::Peer(DirectError::SizeMismatch {
                        expected: total,
                        actual: total.saturating_add(n as u64),
                    }));
                }
                Ok::<u64, SegmentReadError>(total)
            }
            .await;

            match seg {
                Ok(final_len) => {
                    let sha = hex_lower(&hasher.finalize());
                    if let Some(exp) = expected_sha
                        && !sha.eq_ignore_ascii_case(exp)
                    {
                        let _ = send.reset(CANCEL_VARINT_CODE.into());
                        return Err(DirectError::Sha256Mismatch {
                            expected: exp.to_owned(),
                            actual: sha,
                        });
                    }
                    let _ =
                        io_checked(send.write_all(&[ACK_VERIFIED]), ACK_WAIT_TIMEOUT, cancel).await;
                    let _ = send.finish();
                    return Ok(DirectTransferReport {
                        path,
                        bytes: final_len,
                        sha256: sha,
                    });
                }
                Err(SegmentReadError::Peer(
                    DirectError::Protocol(_) | DirectError::IdleTimeout,
                )) if attempt == 0 && received > 0 && total_len.is_some_and(|t| received < t) => {
                    let _ = send.reset(CANCEL_VARINT_CODE.into());
                    let _ = recv.stop(CANCEL_VARINT_CODE.into());
                    self.pool.remove((addr.id, DIRECT_ALPN));
                }
                Err(SegmentReadError::Peer(err) | SegmentReadError::LocalSink(err)) => {
                    let _ = send.reset(CANCEL_VARINT_CODE.into());
                    let _ = recv.stop(CANCEL_VARINT_CODE.into());
                    return Err(err);
                }
            }
        }
        unreachable!()
    }

    async fn exchange_object_header(
        &self,
        send: &mut SendStream,
        recv: &mut RecvStream,
        token: &str,
        offset: u64,
        expected_total: Option<u64>,
        cancel: &DirectCancel,
    ) -> Result<u64, DirectError> {
        let tok_b = token.as_bytes();
        if tok_b.len() > MAX_TOKEN_WIRE_LEN {
            return Err(DirectError::InvalidUri("token length overflow".into()));
        }
        let mut req = [0u8; 11 + MAX_TOKEN_WIRE_LEN];
        req[0] = PROTO_VERSION;
        req[1..3].copy_from_slice(&(tok_b.len() as u16).to_be_bytes());
        req[3..3 + tok_b.len()].copy_from_slice(tok_b);
        req[3 + tok_b.len()..11 + tok_b.len()].copy_from_slice(&offset.to_be_bytes());
        io_checked(
            send.write_all(&req[..11 + tok_b.len()]),
            self.config.idle_timeout,
            cancel,
        )
        .await?;

        let mut status = [0u8; 1];
        io_checked(
            recv.read_exact(&mut status),
            self.config.idle_timeout,
            cancel,
        )
        .await?;
        match status[0] {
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
        let total = offset.saturating_add(u64::from_be_bytes(len_buf));
        if let Some(exp) = expected_total
            && total != exp
        {
            return Err(DirectError::SizeMismatch {
                expected: exp,
                actual: total,
            });
        }
        if total > self.config.max_object_bytes as u64 {
            return Err(DirectError::ObjectTooLarge {
                size: total,
                limit: self.config.max_object_bytes,
            });
        }
        Ok(total)
    }

    async fn open_bi_pooled(
        &self,
        addr: &EndpointAddr,
        raw_uri: &str,
        alpn: &'static [u8],
        cancel: &DirectCancel,
    ) -> Result<((SendStream, RecvStream), DirectPath), DirectError> {
        let key = (addr.id, alpn);
        if let Some(pooled) = self.pool.get(key) {
            let obs = self
                .config
                .path_classifier
                .classify(&pooled, self.has_custom_relay);
            if obs != ObservedPath::PublicRelayOnly {
                match io_checked(pooled.open_bi(), self.config.idle_timeout, cancel).await {
                    Ok(pair) => return Ok((pair, obs.to_direct_path())),
                    Err(DirectError::Cancelled) => return Err(DirectError::Cancelled),
                    Err(_) => self.pool.remove(key),
                }
            } else {
                self.pool.remove(key);
            }
        }

        let conn = tokio::select! {
            _ = cancel.cancelled() => return Err(DirectError::Cancelled),
            res = tokio::time::timeout(self.config.idle_timeout, self.endpoint.connect(addr.clone(), alpn)) => match res {
                Ok(Ok(conn)) => conn,
                Ok(Err(e)) => {
                    let msg = e.to_string();
                    let detail = format!("{}: {msg}", redact_direct_uri(raw_uri));
                    return Err(if msg.contains("peer_not_allowed") || msg.contains("rejected") {
                        DirectError::PeerRejected(detail)
                    } else {
                        DirectError::Connect(detail)
                    });
                }
                Err(_) => return Err(DirectError::IdleTimeout),
            }
        };

        let obs = self.wait_for_path(&conn, cancel).await?;
        if obs == ObservedPath::PublicRelayOnly {
            conn.close(CANCEL_VARINT_CODE.into(), b"public_relay_throttled");
            return Err(DirectError::PublicRelayThrottled {
                detail: format!(
                    "still on public n0 relay after {}ms upgrade window",
                    self.config.upgrade_window.as_millis()
                ),
            });
        }
        let pair = io_checked(conn.open_bi(), self.config.idle_timeout, cancel)
            .await
            .inspect_err(|e| {
                if matches!(e, DirectError::Cancelled) {
                    conn.close(CANCEL_VARINT_CODE.into(), b"cancelled");
                }
            })?;
        self.pool.insert(key, conn);
        Ok((pair, obs.to_direct_path()))
    }

    async fn wait_for_path(
        &self,
        conn: &Connection,
        cancel: &DirectCancel,
    ) -> Result<ObservedPath, DirectError> {
        let mut obs = self
            .config
            .path_classifier
            .classify(conn, self.has_custom_relay);
        if obs != ObservedPath::PublicRelayOnly {
            return Ok(obs);
        }
        let mut stream = conn.paths_stream();
        let deadline = Instant::now() + self.config.upgrade_window;
        while Instant::now() < deadline {
            let sleep = PATH_POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now()));
            tokio::select! {
                _ = cancel.cancelled() => return Err(DirectError::Cancelled),
                next = stream.next() => if next.is_none() { break; },
                _ = tokio::time::sleep(sleep) => {}
            }
            obs = self
                .config
                .path_classifier
                .classify(conn, self.has_custom_relay);
            if obs != ObservedPath::PublicRelayOnly {
                return Ok(obs);
            }
        }
        Ok(ObservedPath::PublicRelayOnly)
    }

    pub async fn close(&self) {
        self.accept_task.abort();
        self.pool
            .inner
            .lock()
            .expect("direct pool poisoned")
            .clear();
        self.endpoint.close().await;
    }
}

impl Drop for DirectEndpoint {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

enum SegmentReadError {
    Peer(DirectError),
    LocalSink(DirectError),
}

enum FetchSink<'a, W: AsyncWrite + Unpin> {
    Vec(&'a mut Vec<u8>),
    Writer(&'a mut W),
}

impl<W: AsyncWrite + Unpin> FetchSink<'_, W> {
    async fn read_segment(
        &mut self,
        recv: &mut RecvStream,
        received: &mut u64,
        total: u64,
        hasher: &mut Sha256,
        idle: Duration,
        cancel: &DirectCancel,
    ) -> Result<(), SegmentReadError> {
        match self {
            Self::Vec(out) => {
                let target = total as usize;
                out.reserve(target.saturating_sub(out.len()).min(8 * 1024 * 1024));
                let mut pos = *received as usize;
                while pos < target {
                    if pos == out.len() {
                        out.resize(target.min(pos + CHUNK_BYTES), 0);
                    }
                    let avail = out.len();
                    match io_checked(recv.read(&mut out[pos..avail]), idle, cancel).await {
                        Ok(Some(n)) => {
                            hasher.update(&out[pos..pos + n]);
                            pos += n;
                            *received = pos as u64;
                        }
                        Ok(None) => {
                            out.truncate(pos);
                            return Err(SegmentReadError::Peer(DirectError::SizeMismatch {
                                expected: total,
                                actual: pos as u64,
                            }));
                        }
                        Err(err) => {
                            out.truncate(pos);
                            return Err(SegmentReadError::Peer(err));
                        }
                    }
                }
                Ok(())
            }
            Self::Writer(writer) => {
                let mut remaining = total.saturating_sub(*received);
                let mut buf = vec![0u8; CHUNK_BYTES.min(remaining.max(1) as usize)];
                while remaining > 0 {
                    let want = (remaining as usize).min(buf.len());
                    let Some(n) = io_checked(recv.read(&mut buf[..want]), idle, cancel)
                        .await
                        .map_err(SegmentReadError::Peer)?
                    else {
                        return Err(SegmentReadError::Peer(DirectError::SizeMismatch {
                            expected: total,
                            actual: *received,
                        }));
                    };
                    writer.write_all(&buf[..n]).await.map_err(|e| {
                        SegmentReadError::LocalSink(DirectError::Protocol(format!(
                            "write direct object: {e}"
                        )))
                    })?;
                    hasher.update(&buf[..n]);
                    *received = received.saturating_add(n as u64);
                    remaining -= n as u64;
                }
                writer.flush().await.map_err(|e| {
                    SegmentReadError::LocalSink(DirectError::Protocol(format!(
                        "flush direct object: {e}"
                    )))
                })?;
                Ok(())
            }
        }
    }
}

/// Lazily initialized wrapper attached to [`crate::ExecutionClient`].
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
        let cell = OnceCell::new();
        let config = endpoint.config().clone();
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

pub fn generate_or_load_endpoint_id(path: &Path) -> Result<EndpointId, DirectError> {
    Ok(load_or_create_secret_key(path)?.public())
}

pub fn load_endpoint_id(path: &Path) -> Result<EndpointId, DirectError> {
    if !path.exists() {
        return Err(DirectError::InvalidConfig(format!(
            "secret key file does not exist: {}",
            path.display()
        )));
    }
    Ok(load_or_create_secret_key(path)?.public())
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

async fn accept_bounded<F, Fut>(
    conn: Connection,
    max: usize,
    overflow_status: Option<u8>,
    handler: F,
) where
    F: Fn(SendStream, RecvStream) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let sem = Arc::new(Semaphore::new(max));
    let handler = Arc::new(handler);
    while let Ok((mut send, recv)) = conn.accept_bi().await {
        let Ok(permit) = sem.clone().try_acquire_owned() else {
            if let Some(status) = overflow_status {
                send_status_and_finish(&mut send, status).await;
            } else {
                let _ = send.reset(CANCEL_VARINT_CODE.into());
            }
            continue;
        };
        let handler = Arc::clone(&handler);
        tokio::spawn(async move {
            let _permit = permit;
            handler(send, recv).await;
        });
    }
}

async fn stream_file_to_send(
    path: &Path,
    offset: u64,
    mut left: u64,
    send: &mut SendStream,
    idle: Duration,
) -> bool {
    let Ok(mut file) = tokio::fs::File::open(path).await else {
        return false;
    };
    if offset > 0 && file.seek(SeekFrom::Start(offset)).await.is_err() {
        return false;
    }
    let mut buf = vec![0u8; CHUNK_BYTES];
    while left > 0 {
        let want = (left as usize).min(buf.len());
        let Ok(n) = file.read(&mut buf[..want]).await else {
            return false;
        };
        if n == 0 || !io_ok(send.write_all(&buf[..n]), idle).await {
            return false;
        }
        left -= n as u64;
    }
    true
}

async fn serve_object_stream(
    mut send: SendStream,
    mut recv: RecvStream,
    store: DirectObjectStore,
    idle: Duration,
) {
    let mut head = [0u8; 3];
    if !io_ok(recv.read_exact(&mut head), idle).await {
        return;
    }
    let tok_len = u16::from_be_bytes([head[1], head[2]]) as usize;
    if head[0] != PROTO_VERSION || tok_len == 0 || tok_len > MAX_TOKEN_WIRE_LEN {
        send_status_and_finish(&mut send, STATUS_INVALID_REQUEST).await;
        return;
    }
    let (mut tok_buf, mut off_buf) = ([0u8; MAX_TOKEN_WIRE_LEN], [0u8; 8]);
    if !io_ok(recv.read_exact(&mut tok_buf[..tok_len]), idle).await
        || !io_ok(recv.read_exact(&mut off_buf), idle).await
    {
        return;
    }
    let Ok(token) = std::str::from_utf8(&tok_buf[..tok_len]) else {
        send_status_and_finish(&mut send, STATUS_INVALID_REQUEST).await;
        return;
    };
    let offset = u64::from_be_bytes(off_buf);
    let checked = match store.checkout(token) {
        Ok(obj) => obj,
        Err(err) => {
            let code = match err {
                DirectError::NotFoundOrExpired => STATUS_NOT_FOUND_OR_EXPIRED,
                DirectError::FetchLimitExceeded => STATUS_FETCH_LIMIT_EXCEEDED,
                DirectError::ConcurrencyLimitExceeded => STATUS_CONCURRENCY_LIMIT_EXCEEDED,
                _ => STATUS_INVALID_REQUEST,
            };
            send_status_and_finish(&mut send, code).await;
            return;
        }
    };
    let total = checked.payload.len();
    if offset > total {
        send_status_and_finish(&mut send, STATUS_INVALID_REQUEST).await;
        return;
    }
    let remaining = total - offset;
    let mut resp = [0u8; 9];
    resp[0] = STATUS_OK;
    resp[1..9].copy_from_slice(&remaining.to_be_bytes());
    if !io_ok(send.write_all(&resp), idle).await {
        return;
    }
    match &checked.payload {
        StoredPayload::Bytes(data) => {
            for chunk in data[offset as usize..].chunks(CHUNK_BYTES) {
                if !io_ok(send.write_all(chunk), idle).await {
                    return;
                }
            }
        }
        StoredPayload::File { path, .. } => {
            if !stream_file_to_send(path, offset, remaining, &mut send, idle).await {
                let _ = send.reset(CANCEL_VARINT_CODE.into());
                return;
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

fn resolve_relay_mode(config: &DirectConfig) -> Result<(RelayMode, bool), DirectError> {
    if config.disable_relays {
        return Ok((RelayMode::Disabled, false));
    }
    let Some(raw) = config.relay_url.as_deref() else {
        return Ok((RelayMode::Default, false));
    };
    let auth = config
        .relay_auth_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let configs: Vec<RelayConfig> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|part| {
            let url: RelayUrl = part.parse().map_err(|e| {
                DirectError::InvalidConfig(format!("invalid relay_url '{part}': {e}"))
            })?;
            let cfg = RelayConfig::new(url, None);
            Ok(match auth {
                Some(tok) => cfg.with_auth_token(tok),
                None => cfg,
            })
        })
        .collect::<Result<_, DirectError>>()?;
    if configs.is_empty() {
        return Err(DirectError::InvalidConfig(
            "relay_url must contain at least one valid URL".into(),
        ));
    }
    Ok((RelayMode::Custom(RelayMap::from_iter(configs)), true))
}

fn load_or_create_secret_key(path: &Path) -> Result<SecretKey, DirectError> {
    let io_err = |op: &str, e: std::io::Error| {
        DirectError::InvalidConfig(format!("cannot {op} secret_key_path: {e}"))
    };
    if path.exists() {
        let raw = std::fs::read(path).map_err(|e| io_err("read", e))?;
        if let Ok(bytes) = <[u8; 32]>::try_from(raw.as_slice()) {
            return Ok(SecretKey::from_bytes(&bytes));
        }
        let hex = std::str::from_utf8(&raw)
            .map_err(|_| DirectError::InvalidConfig("invalid secret key file".into()))?
            .trim();
        if hex.len() != 64 || !hex.is_ascii() {
            return Err(DirectError::InvalidConfig(
                "secret key must be 32 raw bytes or 64 hex chars".into(),
            ));
        }
        let mut out = [0u8; 32];
        for (i, slot) in out.iter_mut().enumerate() {
            *slot = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16)
                .map_err(|_| DirectError::InvalidConfig("non-hex secret key".into()))?;
        }
        return Ok(SecretKey::from_bytes(&out));
    }
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(|e| io_err("create dir for", e))?;
    }
    let key = SecretKey::generate();
    let encoded = format!("{}\n", hex_lower(&key.to_bytes()));
    #[cfg(unix)]
    {
        use std::io::Write as _;
        use std::os::unix::fs::OpenOptionsExt as _;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .map_err(|e| io_err("write", e))?;
        f.write_all(encoded.as_bytes())
            .map_err(|e| io_err("write", e))?;
        f.sync_all().map_err(|e| io_err("sync", e))?;
    }
    #[cfg(not(unix))]
    std::fs::write(path, encoded.as_bytes()).map_err(|e| io_err("write", e))?;
    Ok(key)
}
