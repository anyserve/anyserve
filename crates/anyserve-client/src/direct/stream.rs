//! Full-duplex live peer-to-peer streaming protocol over `iroh` QUIC
//! (`ALPN = "anyserve/p2p-stream/1"`).
//!
//! Clients register a short-lived capability rendezvous token on their
//! [`super::DirectEndpoint`], pass the `anyserve+iroh://` rendezvous URI via
//! `JobSpec.metadata["anyserve.direct_stream_uri"]`, and let the scheduled
//! worker dial the client directly over QUIC. All streaming input chunks and
//! output/progress frames flow directly peer-to-peer with zero payload bytes
//! relayed through the control plane.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use iroh::EndpointId;
use iroh::endpoint::{RecvStream, SendStream};
use sha2::{Digest as _, Sha256};
use subtle::ConstantTimeEq as _;
use tokio::sync::mpsc;

use super::store::generate_token;
use super::{DirectCancel, DirectError, DirectPath};

/// ALPN identifier for AnyServe's full-duplex P2P streaming protocol over `iroh`.
pub const DIRECT_STREAM_ALPN: &[u8] = b"anyserve/p2p-stream/1";

const STREAM_PROTO_VERSION: u8 = 1;
const MAX_TOKEN_WIRE_LEN: usize = 128;
const MAX_ATTEMPT_ID_WIRE_LEN: usize = 256;
const MAX_META_WIRE_BYTES: usize = 32 * 1024;
const MAX_ERROR_CODE_LEN: usize = 128;
const MAX_ERROR_MSG_LEN: usize = 16 * 1024;
const CANCEL_VARINT_CODE: u32 = 1;
const ACK_DONE_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) const STREAM_STATUS_OK: u8 = 0;
pub(crate) const STREAM_STATUS_NOT_FOUND_OR_EXPIRED: u8 = 1;
pub(crate) const STREAM_STATUS_LIMIT_EXCEEDED: u8 = 2;
pub(crate) const STREAM_STATUS_CONCURRENCY_LIMIT: u8 = 3;
pub(crate) const STREAM_STATUS_INVALID_REQUEST: u8 = 4;
pub(crate) const STREAM_STATUS_ALREADY_EXPOSED: u8 = 5;

const TAG_INPUT_CHUNK: u8 = 0x01;
const TAG_INPUT_END: u8 = 0x02;
const TAG_CANCEL: u8 = 0x03;
const TAG_ACK_DONE: u8 = 0x04;

const TAG_OUTPUT_FRAME: u8 = 0x10;
const TAG_STREAM_DONE: u8 = 0x11;
const TAG_STREAM_ERROR: u8 = 0x12;

type TokenDigest = [u8; 32];

fn token_digest(token: &str) -> TokenDigest {
    Sha256::digest(token.as_bytes()).into()
}

/// Telemetry summary of a completed full-duplex P2P stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectStreamReport {
    pub peer_id: EndpointId,
    pub path: DirectPath,
    pub bytes_in: u64,
    pub bytes_out: u64,
}

/// One frame received by the client from the worker over `anyserve/p2p-stream/1`.
#[derive(Clone, Debug)]
pub enum DirectStreamFrame {
    Output {
        data: Bytes,
        metadata: HashMap<String, String>,
        progress: bool,
    },
    Done {
        bytes_in: u64,
        bytes_out: u64,
    },
    Error {
        code: String,
        message: String,
        retryable: bool,
    },
}

/// One message received by the worker from the client over `anyserve/p2p-stream/1`.
#[derive(Clone, Debug)]
pub enum DirectStreamInput {
    Chunk {
        data: Bytes,
        metadata: HashMap<String, String>,
    },
    End,
    Cancel {
        reason: String,
    },
}

struct PendingRendezvous {
    token: String,
    tx: mpsc::Sender<P2pClientStream>,
    attaches: u32,
    max_attaches: u32,
    output_exposed: bool,
    expires_at: Instant,
}

#[derive(Clone)]
pub(crate) struct StreamRendezvousRegistry {
    inner: Arc<Mutex<HashMap<TokenDigest, PendingRendezvous>>>,
    max_pending: usize,
    idle_timeout: Duration,
    max_frame_bytes: usize,
}

impl StreamRendezvousRegistry {
    pub(crate) fn new(max_pending: usize, idle_timeout: Duration, max_frame_bytes: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
            max_pending: max_pending.max(1),
            idle_timeout,
            max_frame_bytes: max_frame_bytes.max(1024),
        }
    }

    pub(crate) fn register(
        &self,
        max_attaches: u32,
        ttl: Duration,
    ) -> Result<
        (
            String,
            mpsc::Receiver<P2pClientStream>,
            DirectStreamRendezvousGuard,
        ),
        DirectError,
    > {
        let now = Instant::now();
        let mut map = self.inner.lock().expect("stream rendezvous lock poisoned");
        map.retain(|_, entry| entry.expires_at > now && !entry.tx.is_closed());
        if map.len() >= self.max_pending {
            return Err(DirectError::ConcurrencyLimitExceeded);
        }
        let token = generate_token();
        let digest = token_digest(&token);
        let (tx, rx) = mpsc::channel(4);
        map.insert(
            digest,
            PendingRendezvous {
                token: token.clone(),
                tx,
                attaches: 0,
                max_attaches: max_attaches.max(1),
                output_exposed: false,
                expires_at: now + ttl,
            },
        );
        let guard = DirectStreamRendezvousGuard {
            registry: self.clone(),
            digest: Some(digest),
        };
        Ok((token, rx, guard))
    }

    pub(crate) fn pending_count(&self) -> usize {
        let now = Instant::now();
        let mut map = self.inner.lock().expect("stream rendezvous lock poisoned");
        map.retain(|_, entry| entry.expires_at > now && !entry.tx.is_closed());
        map.len()
    }

    fn revoke(&self, digest: TokenDigest) {
        let mut map = self.inner.lock().expect("stream rendezvous lock poisoned");
        map.remove(&digest);
    }

    fn mark_output_exposed(&self, digest: TokenDigest) {
        let mut map = self.inner.lock().expect("stream rendezvous lock poisoned");
        if let Some(entry) = map.get_mut(&digest) {
            entry.output_exposed = true;
        }
    }

    pub(crate) async fn handle_incoming_stream(
        &self,
        mut send: SendStream,
        mut recv: RecvStream,
        peer_id: EndpointId,
        path: DirectPath,
    ) {
        let idle = self.idle_timeout;
        let mut head = [0u8; 3];
        if !io_ok(recv.read_exact(&mut head), idle).await {
            return;
        }
        let version = head[0];
        let tok_len = u16::from_be_bytes([head[1], head[2]]) as usize;
        if version != STREAM_PROTO_VERSION || tok_len == 0 || tok_len > MAX_TOKEN_WIRE_LEN {
            send_status_and_finish(&mut send, STREAM_STATUS_INVALID_REQUEST).await;
            return;
        }
        let mut tok_buf = vec![0u8; tok_len];
        let mut att_len_buf = [0u8; 2];
        if !io_ok(recv.read_exact(&mut tok_buf), idle).await
            || !io_ok(recv.read_exact(&mut att_len_buf), idle).await
        {
            return;
        }
        let att_len = u16::from_be_bytes(att_len_buf) as usize;
        if att_len > MAX_ATTEMPT_ID_WIRE_LEN {
            send_status_and_finish(&mut send, STREAM_STATUS_INVALID_REQUEST).await;
            return;
        }
        let mut att_buf = vec![0u8; att_len];
        if att_len > 0 && !io_ok(recv.read_exact(&mut att_buf), idle).await {
            return;
        }
        let (Ok(token), Ok(attempt_id)) =
            (std::str::from_utf8(&tok_buf), String::from_utf8(att_buf))
        else {
            send_status_and_finish(&mut send, STREAM_STATUS_INVALID_REQUEST).await;
            return;
        };

        let digest = token_digest(token);
        let now = Instant::now();
        let lookup: Result<mpsc::Sender<P2pClientStream>, u8> = {
            let mut map = self.inner.lock().expect("stream rendezvous lock poisoned");
            match map.get_mut(&digest) {
                None => Err(STREAM_STATUS_NOT_FOUND_OR_EXPIRED),
                Some(entry) if entry.expires_at <= now || entry.tx.is_closed() => {
                    map.remove(&digest);
                    Err(STREAM_STATUS_NOT_FOUND_OR_EXPIRED)
                }
                Some(entry) if !bool::from(entry.token.as_bytes().ct_eq(token.as_bytes())) => {
                    Err(STREAM_STATUS_NOT_FOUND_OR_EXPIRED)
                }
                Some(entry) if entry.output_exposed => Err(STREAM_STATUS_ALREADY_EXPOSED),
                Some(entry) if entry.attaches >= entry.max_attaches => {
                    Err(STREAM_STATUS_LIMIT_EXCEEDED)
                }
                Some(entry) => {
                    entry.attaches += 1;
                    Ok(entry.tx.clone())
                }
            }
        };
        let tx = match lookup {
            Ok(tx) => tx,
            Err(status_code) => {
                send_status_and_finish(&mut send, status_code).await;
                return;
            }
        };

        if !io_ok(send.write_all(&[STREAM_STATUS_OK]), idle).await {
            return;
        }

        let stream = P2pClientStream {
            send,
            recv,
            peer_id,
            attempt_id,
            path,
            idle_timeout: self.idle_timeout,
            max_frame_bytes: self.max_frame_bytes,
        };
        if tx.send(stream).await.is_err() {
            // Client dropped before consuming the attached stream; stream closes on drop.
        }
    }
}

/// RAII lease revoking a pending P2P stream rendezvous token on drop.
pub struct DirectStreamRendezvousGuard {
    registry: StreamRendezvousRegistry,
    digest: Option<TokenDigest>,
}

impl DirectStreamRendezvousGuard {
    /// Marks that non-progress output has been exposed to the caller, rejecting
    /// any future retry worker attachment on this rendezvous token.
    pub fn mark_output_exposed(&self) {
        if let Some(digest) = self.digest {
            self.registry.mark_output_exposed(digest);
        }
    }

    pub fn revoke_now(&mut self) {
        if let Some(digest) = self.digest.take() {
            self.registry.revoke(digest);
        }
    }
}

impl Drop for DirectStreamRendezvousGuard {
    fn drop(&mut self) {
        self.revoke_now();
    }
}

/// Accepted client-side full-duplex QUIC stream for one worker attempt.
pub struct P2pClientStream {
    send: SendStream,
    recv: RecvStream,
    peer_id: EndpointId,
    attempt_id: String,
    path: DirectPath,
    idle_timeout: Duration,
    max_frame_bytes: usize,
}

impl P2pClientStream {
    pub fn peer_id(&self) -> EndpointId {
        self.peer_id
    }

    pub fn attempt_id(&self) -> &str {
        &self.attempt_id
    }

    pub fn path(&self) -> DirectPath {
        self.path
    }

    /// Splits the stream into independent concurrent send and receive halves.
    pub fn split(self) -> (P2pClientSender, P2pClientReceiver) {
        (
            P2pClientSender {
                send: self.send,
                idle_timeout: self.idle_timeout,
                max_frame_bytes: self.max_frame_bytes,
            },
            P2pClientReceiver {
                recv: self.recv,
                idle_timeout: self.idle_timeout,
                max_frame_bytes: self.max_frame_bytes,
            },
        )
    }

    pub async fn send_input(
        &mut self,
        data: Bytes,
        metadata: &HashMap<String, String>,
        cancel: &DirectCancel,
    ) -> Result<(), DirectError> {
        write_input_chunk(
            &mut self.send,
            &data,
            metadata,
            self.max_frame_bytes,
            self.idle_timeout,
            cancel,
        )
        .await
    }

    pub async fn send_input_end(&mut self, cancel: &DirectCancel) -> Result<(), DirectError> {
        io_checked(
            self.send.write_all(&[TAG_INPUT_END]),
            self.idle_timeout,
            cancel,
        )
        .await
    }

    pub async fn send_ack_done(&mut self, cancel: &DirectCancel) -> Result<(), DirectError> {
        io_checked(
            self.send.write_all(&[TAG_ACK_DONE]),
            ACK_DONE_TIMEOUT,
            cancel,
        )
        .await?;
        let _ = self.send.finish();
        Ok(())
    }

    pub async fn send_cancel(&mut self, reason: &str) {
        let _ = write_cancel_frame(&mut self.send, reason).await;
        self.reset_abort();
    }

    pub async fn recv_frame(
        &mut self,
        cancel: &DirectCancel,
    ) -> Result<Option<DirectStreamFrame>, DirectError> {
        read_worker_frame(
            &mut self.recv,
            self.max_frame_bytes,
            self.idle_timeout,
            cancel,
        )
        .await
    }

    pub fn reset_abort(&mut self) {
        let _ = self.send.reset(CANCEL_VARINT_CODE.into());
        let _ = self.recv.stop(CANCEL_VARINT_CODE.into());
    }
}

/// Client-to-worker send half of a [`P2pClientStream`].
pub struct P2pClientSender {
    send: SendStream,
    idle_timeout: Duration,
    max_frame_bytes: usize,
}

impl P2pClientSender {
    pub async fn send_input(
        &mut self,
        data: Bytes,
        metadata: &HashMap<String, String>,
        cancel: &DirectCancel,
    ) -> Result<(), DirectError> {
        write_input_chunk(
            &mut self.send,
            &data,
            metadata,
            self.max_frame_bytes,
            self.idle_timeout,
            cancel,
        )
        .await
    }

    pub async fn send_input_end(&mut self, cancel: &DirectCancel) -> Result<(), DirectError> {
        io_checked(
            self.send.write_all(&[TAG_INPUT_END]),
            self.idle_timeout,
            cancel,
        )
        .await
    }

    pub async fn send_ack_done(&mut self, cancel: &DirectCancel) -> Result<(), DirectError> {
        io_checked(
            self.send.write_all(&[TAG_ACK_DONE]),
            ACK_DONE_TIMEOUT,
            cancel,
        )
        .await?;
        let _ = self.send.finish();
        Ok(())
    }

    pub async fn send_cancel(&mut self, reason: &str) {
        let _ = write_cancel_frame(&mut self.send, reason).await;
        let _ = self.send.reset(CANCEL_VARINT_CODE.into());
    }

    pub fn reset_abort(&mut self) {
        let _ = self.send.reset(CANCEL_VARINT_CODE.into());
    }
}

/// Worker-to-client receive half of a [`P2pClientStream`].
pub struct P2pClientReceiver {
    recv: RecvStream,
    idle_timeout: Duration,
    max_frame_bytes: usize,
}

impl P2pClientReceiver {
    pub async fn recv_frame(
        &mut self,
        cancel: &DirectCancel,
    ) -> Result<Option<DirectStreamFrame>, DirectError> {
        read_worker_frame(
            &mut self.recv,
            self.max_frame_bytes,
            self.idle_timeout,
            cancel,
        )
        .await
    }

    pub fn stop_abort(&mut self) {
        let _ = self.recv.stop(CANCEL_VARINT_CODE.into());
    }
}

/// Dialed worker-side full-duplex QUIC stream connected to the invoking client.
pub struct P2pWorkerStream {
    send: SendStream,
    recv: RecvStream,
    peer_id: EndpointId,
    path: DirectPath,
    idle_timeout: Duration,
    max_frame_bytes: usize,
    bytes_in: u64,
    bytes_out: u64,
    input_ended: bool,
    finished: bool,
}

impl P2pWorkerStream {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn handshake(
        mut send: SendStream,
        mut recv: RecvStream,
        peer_id: EndpointId,
        path: DirectPath,
        token: &str,
        attempt_id: &str,
        idle_timeout: Duration,
        max_frame_bytes: usize,
        cancel: &DirectCancel,
    ) -> Result<Self, DirectError> {
        let tok_bytes = token.as_bytes();
        let att_bytes = attempt_id.as_bytes();
        let tok_len = u16::try_from(tok_bytes.len())
            .map_err(|_| DirectError::InvalidUri("stream token length overflow".into()))?;
        let att_len = u16::try_from(att_bytes.len())
            .map_err(|_| DirectError::Protocol("attempt_id length overflow".into()))?;
        let mut req = Vec::with_capacity(1 + 2 + tok_bytes.len() + 2 + att_bytes.len());
        req.push(STREAM_PROTO_VERSION);
        req.extend_from_slice(&tok_len.to_be_bytes());
        req.extend_from_slice(tok_bytes);
        req.extend_from_slice(&att_len.to_be_bytes());
        req.extend_from_slice(att_bytes);

        io_checked(send.write_all(&req), idle_timeout, cancel).await?;

        let mut status = [0u8; 1];
        io_checked(recv.read_exact(&mut status), idle_timeout, cancel).await?;
        match status[0] {
            STREAM_STATUS_OK => Ok(Self {
                send,
                recv,
                peer_id,
                path,
                idle_timeout,
                max_frame_bytes,
                bytes_in: 0,
                bytes_out: 0,
                input_ended: false,
                finished: false,
            }),
            STREAM_STATUS_NOT_FOUND_OR_EXPIRED => Err(DirectError::NotFoundOrExpired),
            STREAM_STATUS_LIMIT_EXCEEDED => Err(DirectError::FetchLimitExceeded),
            STREAM_STATUS_CONCURRENCY_LIMIT => Err(DirectError::ConcurrencyLimitExceeded),
            STREAM_STATUS_ALREADY_EXPOSED => Err(DirectError::Protocol(
                "client already exposed output on an earlier attempt".into(),
            )),
            STREAM_STATUS_INVALID_REQUEST => Err(DirectError::Protocol(
                "peer rejected malformed P2P stream handshake".into(),
            )),
            other => Err(DirectError::Protocol(format!(
                "unexpected P2P stream handshake status {other}"
            ))),
        }
    }

    pub fn peer_id(&self) -> EndpointId {
        self.peer_id
    }

    pub fn path(&self) -> DirectPath {
        self.path
    }

    pub fn bytes_in(&self) -> u64 {
        self.bytes_in
    }

    pub fn bytes_out(&self) -> u64 {
        self.bytes_out
    }

    pub fn report(&self) -> DirectStreamReport {
        DirectStreamReport {
            peer_id: self.peer_id,
            path: self.path,
            bytes_in: self.bytes_in,
            bytes_out: self.bytes_out,
        }
    }

    /// Reads the next input chunk (or end/cancel signal) from the client over QUIC.
    pub async fn recv_input(
        &mut self,
        cancel: &DirectCancel,
    ) -> Result<Option<DirectStreamInput>, DirectError> {
        if self.input_ended {
            return Ok(None);
        }
        let mut tag = [0u8; 1];
        if !read_exact_or_eof(&mut self.recv, &mut tag, self.idle_timeout, cancel).await? {
            self.input_ended = true;
            return Ok(None);
        }
        match tag[0] {
            TAG_INPUT_CHUNK => {
                let meta = read_metadata(&mut self.recv, self.idle_timeout, cancel).await?;
                let data = read_payload(
                    &mut self.recv,
                    self.max_frame_bytes,
                    self.idle_timeout,
                    cancel,
                )
                .await?;
                self.bytes_in = self.bytes_in.saturating_add(data.len() as u64);
                Ok(Some(DirectStreamInput::Chunk {
                    data,
                    metadata: meta,
                }))
            }
            TAG_INPUT_END => {
                self.input_ended = true;
                Ok(Some(DirectStreamInput::End))
            }
            TAG_CANCEL => {
                let mut len_buf = [0u8; 2];
                io_checked(
                    self.recv.read_exact(&mut len_buf),
                    self.idle_timeout,
                    cancel,
                )
                .await?;
                let len = u16::from_be_bytes(len_buf) as usize;
                let mut reason_buf = vec![0u8; len];
                if len > 0 {
                    io_checked(
                        self.recv.read_exact(&mut reason_buf),
                        self.idle_timeout,
                        cancel,
                    )
                    .await?;
                }
                let reason = String::from_utf8_lossy(&reason_buf).into_owned();
                self.input_ended = true;
                Ok(Some(DirectStreamInput::Cancel { reason }))
            }
            TAG_ACK_DONE => {
                self.input_ended = true;
                Ok(None)
            }
            other => Err(DirectError::Protocol(format!(
                "unexpected client P2P stream frame tag 0x{other:02x}"
            ))),
        }
    }

    /// Sends one output or progress frame directly to the client over QUIC.
    pub async fn send_output(
        &mut self,
        data: Bytes,
        metadata: &HashMap<String, String>,
        progress: bool,
        cancel: &DirectCancel,
    ) -> Result<(), DirectError> {
        if data.len() > self.max_frame_bytes {
            return Err(DirectError::ObjectTooLarge {
                size: data.len() as u64,
                limit: self.max_frame_bytes,
            });
        }
        let meta_bytes = encode_metadata(metadata)?;
        let data_len = u32::try_from(data.len())
            .map_err(|_| DirectError::Protocol("output frame length overflow".into()))?;
        let meta_len = u32::try_from(meta_bytes.len())
            .map_err(|_| DirectError::Protocol("output metadata length overflow".into()))?;

        let mut head = Vec::with_capacity(1 + 1 + 4 + meta_bytes.len() + 4);
        head.push(TAG_OUTPUT_FRAME);
        head.push(u8::from(progress));
        head.extend_from_slice(&meta_len.to_be_bytes());
        head.extend_from_slice(&meta_bytes);
        head.extend_from_slice(&data_len.to_be_bytes());

        io_checked(self.send.write_all(&head), self.idle_timeout, cancel).await?;
        if !data.is_empty() {
            io_checked(self.send.write_all(&data), self.idle_timeout, cancel).await?;
            self.bytes_out = self.bytes_out.saturating_add(data.len() as u64);
        }
        Ok(())
    }

    /// Signals completion of all P2P output frames and waits briefly for the
    /// client's `AckDone` confirmation before the worker commits on the control plane.
    pub async fn finish_and_wait_ack(&mut self, cancel: &DirectCancel) -> Result<(), DirectError> {
        if self.finished {
            return Ok(());
        }
        self.finished = true;
        let mut buf = [0u8; 17];
        buf[0] = TAG_STREAM_DONE;
        buf[1..9].copy_from_slice(&self.bytes_in.to_be_bytes());
        buf[9..17].copy_from_slice(&self.bytes_out.to_be_bytes());
        io_checked(self.send.write_all(&buf), self.idle_timeout, cancel).await?;
        let _ = self.send.finish();

        // Drain any trailing client messages up to TAG_ACK_DONE or EOF within ACK_DONE_TIMEOUT.
        let deadline = Instant::now() + ACK_DONE_TIMEOUT;
        while Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(Instant::now());
            let mut tag = [0u8; 1];
            match read_exact_or_eof(&mut self.recv, &mut tag, rem, cancel).await {
                Ok(true) if tag[0] == TAG_ACK_DONE => break,
                Ok(true) if tag[0] == TAG_INPUT_END => {
                    self.input_ended = true;
                }
                Ok(true) if tag[0] == TAG_INPUT_CHUNK => {
                    // Drain unread input chunk sent concurrently before worker finished.
                    let _ = read_metadata(&mut self.recv, rem, cancel).await;
                    let _ = read_payload(&mut self.recv, self.max_frame_bytes, rem, cancel).await;
                }
                _ => break,
            }
        }
        Ok(())
    }

    /// Sends a structured stream error to the client and finishes the send half.
    pub async fn send_error(&mut self, code: &str, message: &str, retryable: bool) {
        if self.finished {
            return;
        }
        self.finished = true;
        let code_bytes = &code.as_bytes()[..code.len().min(MAX_ERROR_CODE_LEN)];
        let msg_bytes = &message.as_bytes()[..message.len().min(MAX_ERROR_MSG_LEN)];
        let mut buf = Vec::with_capacity(1 + 1 + 2 + code_bytes.len() + 4 + msg_bytes.len());
        buf.push(TAG_STREAM_ERROR);
        buf.push(u8::from(retryable));
        buf.extend_from_slice(&(code_bytes.len() as u16).to_be_bytes());
        buf.extend_from_slice(code_bytes);
        buf.extend_from_slice(&(msg_bytes.len() as u32).to_be_bytes());
        buf.extend_from_slice(msg_bytes);
        let _ = tokio::time::timeout(ACK_DONE_TIMEOUT, self.send.write_all(&buf)).await;
        let _ = self.send.finish();
    }

    pub fn reset_abort(&mut self) {
        self.finished = true;
        let _ = self.send.reset(CANCEL_VARINT_CODE.into());
        let _ = self.recv.stop(CANCEL_VARINT_CODE.into());
    }
}

async fn write_input_chunk(
    send: &mut SendStream,
    data: &[u8],
    metadata: &HashMap<String, String>,
    max_frame_bytes: usize,
    idle_timeout: Duration,
    cancel: &DirectCancel,
) -> Result<(), DirectError> {
    if data.len() > max_frame_bytes {
        return Err(DirectError::ObjectTooLarge {
            size: data.len() as u64,
            limit: max_frame_bytes,
        });
    }
    let meta_bytes = encode_metadata(metadata)?;
    let meta_len = u32::try_from(meta_bytes.len())
        .map_err(|_| DirectError::Protocol("input metadata length overflow".into()))?;
    let data_len = u32::try_from(data.len())
        .map_err(|_| DirectError::Protocol("input frame length overflow".into()))?;
    let mut head = Vec::with_capacity(1 + 4 + meta_bytes.len() + 4);
    head.push(TAG_INPUT_CHUNK);
    head.extend_from_slice(&meta_len.to_be_bytes());
    head.extend_from_slice(&meta_bytes);
    head.extend_from_slice(&data_len.to_be_bytes());
    io_checked(send.write_all(&head), idle_timeout, cancel).await?;
    if !data.is_empty() {
        io_checked(send.write_all(data), idle_timeout, cancel).await?;
    }
    Ok(())
}

async fn write_cancel_frame(send: &mut SendStream, reason: &str) -> Result<(), DirectError> {
    let bytes = &reason.as_bytes()[..reason.len().min(1024)];
    let mut buf = Vec::with_capacity(1 + 2 + bytes.len());
    buf.push(TAG_CANCEL);
    buf.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    buf.extend_from_slice(bytes);
    let _ = tokio::time::timeout(Duration::from_millis(500), send.write_all(&buf)).await;
    Ok(())
}

async fn read_worker_frame(
    recv: &mut RecvStream,
    max_frame_bytes: usize,
    idle_timeout: Duration,
    cancel: &DirectCancel,
) -> Result<Option<DirectStreamFrame>, DirectError> {
    let mut tag = [0u8; 1];
    if !read_exact_or_eof(recv, &mut tag, idle_timeout, cancel).await? {
        return Ok(None);
    }
    match tag[0] {
        TAG_OUTPUT_FRAME => {
            let mut flags = [0u8; 1];
            io_checked(recv.read_exact(&mut flags), idle_timeout, cancel).await?;
            let progress = (flags[0] & 0x01) != 0;
            let metadata = read_metadata(recv, idle_timeout, cancel).await?;
            let data = read_payload(recv, max_frame_bytes, idle_timeout, cancel).await?;
            Ok(Some(DirectStreamFrame::Output {
                data,
                metadata,
                progress,
            }))
        }
        TAG_STREAM_DONE => {
            let mut counts = [0u8; 16];
            io_checked(recv.read_exact(&mut counts), idle_timeout, cancel).await?;
            let bytes_in = u64::from_be_bytes(counts[0..8].try_into().expect("8 bytes"));
            let bytes_out = u64::from_be_bytes(counts[8..16].try_into().expect("8 bytes"));
            Ok(Some(DirectStreamFrame::Done {
                bytes_in,
                bytes_out,
            }))
        }
        TAG_STREAM_ERROR => {
            let mut hdr = [0u8; 3];
            io_checked(recv.read_exact(&mut hdr), idle_timeout, cancel).await?;
            let retryable = hdr[0] != 0;
            let code_len = u16::from_be_bytes([hdr[1], hdr[2]]) as usize;
            if code_len > MAX_ERROR_CODE_LEN {
                return Err(DirectError::Protocol("error code too long".into()));
            }
            let mut code_buf = vec![0u8; code_len];
            if code_len > 0 {
                io_checked(recv.read_exact(&mut code_buf), idle_timeout, cancel).await?;
            }
            let mut msg_len_buf = [0u8; 4];
            io_checked(recv.read_exact(&mut msg_len_buf), idle_timeout, cancel).await?;
            let msg_len = u32::from_be_bytes(msg_len_buf) as usize;
            if msg_len > MAX_ERROR_MSG_LEN {
                return Err(DirectError::Protocol("error message too long".into()));
            }
            let mut msg_buf = vec![0u8; msg_len];
            if msg_len > 0 {
                io_checked(recv.read_exact(&mut msg_buf), idle_timeout, cancel).await?;
            }
            Ok(Some(DirectStreamFrame::Error {
                code: String::from_utf8_lossy(&code_buf).into_owned(),
                message: String::from_utf8_lossy(&msg_buf).into_owned(),
                retryable,
            }))
        }
        other => Err(DirectError::Protocol(format!(
            "unexpected worker P2P stream frame tag 0x{other:02x}"
        ))),
    }
}

fn encode_metadata(metadata: &HashMap<String, String>) -> Result<Vec<u8>, DirectError> {
    if metadata.is_empty() {
        return Ok(vec![0u8; 2]);
    }
    let count = u16::try_from(metadata.len())
        .map_err(|_| DirectError::Protocol("frame metadata count overflow".into()))?;
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(&count.to_be_bytes());
    for (k, v) in metadata {
        let kb = k.as_bytes();
        let vb = v.as_bytes();
        let kl = u16::try_from(kb.len())
            .map_err(|_| DirectError::Protocol("frame metadata key too long".into()))?;
        let vl = u32::try_from(vb.len())
            .map_err(|_| DirectError::Protocol("frame metadata value too long".into()))?;
        out.extend_from_slice(&kl.to_be_bytes());
        out.extend_from_slice(kb);
        out.extend_from_slice(&vl.to_be_bytes());
        out.extend_from_slice(vb);
        if out.len() > MAX_META_WIRE_BYTES {
            return Err(DirectError::Protocol(format!(
                "frame metadata exceeds {MAX_META_WIRE_BYTES} bytes"
            )));
        }
    }
    Ok(out)
}

async fn read_metadata(
    recv: &mut RecvStream,
    idle_timeout: Duration,
    cancel: &DirectCancel,
) -> Result<HashMap<String, String>, DirectError> {
    let mut len_buf = [0u8; 4];
    io_checked(recv.read_exact(&mut len_buf), idle_timeout, cancel).await?;
    let meta_len = u32::from_be_bytes(len_buf) as usize;
    if meta_len > MAX_META_WIRE_BYTES {
        return Err(DirectError::Protocol(format!(
            "frame metadata {meta_len} exceeds {MAX_META_WIRE_BYTES} bytes"
        )));
    }
    if meta_len == 0 {
        return Ok(HashMap::new());
    }
    let mut buf = vec![0u8; meta_len];
    io_checked(recv.read_exact(&mut buf), idle_timeout, cancel).await?;
    decode_metadata(&buf)
}

fn decode_metadata(buf: &[u8]) -> Result<HashMap<String, String>, DirectError> {
    if buf.len() < 2 {
        return Err(DirectError::Protocol("truncated frame metadata".into()));
    }
    let count = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    let mut map = HashMap::with_capacity(count.min(64));
    let mut pos = 2usize;
    for _ in 0..count {
        if pos + 2 > buf.len() {
            return Err(DirectError::Protocol("truncated metadata key len".into()));
        }
        let kl = u16::from_be_bytes([buf[pos], buf[pos + 1]]) as usize;
        pos += 2;
        if pos + kl > buf.len() {
            return Err(DirectError::Protocol("truncated metadata key".into()));
        }
        let key = std::str::from_utf8(&buf[pos..pos + kl])
            .map_err(|_| DirectError::Protocol("metadata key is not utf-8".into()))?
            .to_owned();
        pos += kl;
        if pos + 4 > buf.len() {
            return Err(DirectError::Protocol("truncated metadata value len".into()));
        }
        let vl = u32::from_be_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]) as usize;
        pos += 4;
        if pos + vl > buf.len() {
            return Err(DirectError::Protocol("truncated metadata value".into()));
        }
        let value = std::str::from_utf8(&buf[pos..pos + vl])
            .map_err(|_| DirectError::Protocol("metadata value is not utf-8".into()))?
            .to_owned();
        pos += vl;
        map.insert(key, value);
    }
    if pos != buf.len() {
        return Err(DirectError::Protocol(
            "trailing bytes in frame metadata".into(),
        ));
    }
    Ok(map)
}

async fn read_payload(
    recv: &mut RecvStream,
    max_frame_bytes: usize,
    idle_timeout: Duration,
    cancel: &DirectCancel,
) -> Result<Bytes, DirectError> {
    let mut len_buf = [0u8; 4];
    io_checked(recv.read_exact(&mut len_buf), idle_timeout, cancel).await?;
    let data_len = u32::from_be_bytes(len_buf) as usize;
    if data_len > max_frame_bytes {
        return Err(DirectError::ObjectTooLarge {
            size: data_len as u64,
            limit: max_frame_bytes,
        });
    }
    if data_len == 0 {
        return Ok(Bytes::new());
    }
    let mut out = vec![0u8; data_len];
    let mut written = 0usize;
    while written < data_len {
        let Some(n) = io_checked(recv.read(&mut out[written..]), idle_timeout, cancel).await?
        else {
            return Err(DirectError::Protocol(format!(
                "unexpected EOF reading P2P stream frame ({written}/{data_len} bytes)"
            )));
        };
        written += n;
    }
    Ok(Bytes::from(out))
}

async fn read_exact_or_eof(
    recv: &mut RecvStream,
    buf: &mut [u8],
    idle_timeout: Duration,
    cancel: &DirectCancel,
) -> Result<bool, DirectError> {
    let mut filled = 0usize;
    while filled < buf.len() {
        let Some(n) = io_checked(recv.read(&mut buf[filled..]), idle_timeout, cancel).await? else {
            if filled == 0 {
                return Ok(false);
            }
            return Err(DirectError::Protocol(
                "unexpected EOF mid-header on P2P stream".into(),
            ));
        };
        filled += n;
    }
    Ok(true)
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

async fn io_checked<T, E: std::fmt::Display>(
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
