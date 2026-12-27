//! Full-duplex live peer-to-peer streaming protocol (`ALPN = "anyserve/p2p-stream/1"`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use iroh::EndpointId;
use iroh::endpoint::{RecvStream, SendStream};
use tokio::sync::mpsc;

use super::{
    CANCEL_VARINT_CODE, DirectCancel, DirectError, DirectPath, MAX_TOKEN_WIRE_LEN, TokenDigest,
    generate_token, io_checked, io_ok, send_status_and_finish, token_digest,
};

pub const DIRECT_STREAM_ALPN: &[u8] = b"anyserve/p2p-stream/1";

const STREAM_PROTO_VERSION: u8 = 1;
const MAX_ATTEMPT_ID_WIRE_LEN: usize = 256;
const MAX_META_WIRE_BYTES: usize = 32 * 1024;
const MAX_ERROR_CODE_LEN: usize = 128;
const MAX_ERROR_MSG_LEN: usize = 16 * 1024;
const ACK_DONE_TIMEOUT: Duration = Duration::from_secs(2);

const STREAM_STATUS_OK: u8 = 0;
const STREAM_STATUS_NOT_FOUND_OR_EXPIRED: u8 = 1;
const STREAM_STATUS_LIMIT_EXCEEDED: u8 = 2;
pub(crate) const STREAM_STATUS_CONCURRENCY_LIMIT: u8 = 3;
const STREAM_STATUS_INVALID_REQUEST: u8 = 4;
const STREAM_STATUS_ALREADY_EXPOSED: u8 = 5;

const TAG_INPUT_CHUNK: u8 = 0x01;
const TAG_INPUT_END: u8 = 0x02;
const TAG_CANCEL: u8 = 0x03;
const TAG_ACK_DONE: u8 = 0x04;
const TAG_OUTPUT_FRAME: u8 = 0x10;
const TAG_STREAM_DONE: u8 = 0x11;
const TAG_STREAM_ERROR: u8 = 0x12;

/// Telemetry summary of a completed full-duplex P2P stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectStreamReport {
    pub peer_id: EndpointId,
    pub path: DirectPath,
    pub bytes_in: u64,
    pub bytes_out: u64,
}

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
        map.retain(|_, e| e.expires_at > now && !e.tx.is_closed());
        if map.len() >= self.max_pending {
            return Err(DirectError::ConcurrencyLimitExceeded);
        }
        let token = generate_token();
        let digest = token_digest(&token);
        let (tx, rx) = mpsc::channel(4);
        map.insert(
            digest,
            PendingRendezvous {
                tx,
                attaches: 0,
                max_attaches: max_attaches.max(1),
                output_exposed: false,
                expires_at: now + ttl,
            },
        );
        Ok((
            token,
            rx,
            DirectStreamRendezvousGuard {
                registry: self.clone(),
                digest: Some(digest),
            },
        ))
    }

    pub(crate) fn pending_count(&self) -> usize {
        let now = Instant::now();
        let mut map = self.inner.lock().expect("stream rendezvous lock poisoned");
        map.retain(|_, e| e.expires_at > now && !e.tx.is_closed());
        map.len()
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
        let tok_len = u16::from_be_bytes([head[1], head[2]]) as usize;
        if head[0] != STREAM_PROTO_VERSION || tok_len == 0 || tok_len > MAX_TOKEN_WIRE_LEN {
            send_status_and_finish(&mut send, STREAM_STATUS_INVALID_REQUEST).await;
            return;
        }
        let mut tok_buf = [0u8; MAX_TOKEN_WIRE_LEN];
        let mut att_len_buf = [0u8; 2];
        if !io_ok(recv.read_exact(&mut tok_buf[..tok_len]), idle).await
            || !io_ok(recv.read_exact(&mut att_len_buf), idle).await
        {
            return;
        }
        let att_len = u16::from_be_bytes(att_len_buf) as usize;
        if att_len > MAX_ATTEMPT_ID_WIRE_LEN {
            send_status_and_finish(&mut send, STREAM_STATUS_INVALID_REQUEST).await;
            return;
        }
        let mut att_buf = [0u8; MAX_ATTEMPT_ID_WIRE_LEN];
        if att_len > 0 && !io_ok(recv.read_exact(&mut att_buf[..att_len]), idle).await {
            return;
        }
        let (Ok(token), Ok(attempt_id)) = (
            std::str::from_utf8(&tok_buf[..tok_len]),
            std::str::from_utf8(&att_buf[..att_len]),
        ) else {
            send_status_and_finish(&mut send, STREAM_STATUS_INVALID_REQUEST).await;
            return;
        };

        let digest = token_digest(token);
        let now = Instant::now();
        let lookup = {
            let mut map = self.inner.lock().expect("stream rendezvous lock poisoned");
            match map.get_mut(&digest) {
                None => Err(STREAM_STATUS_NOT_FOUND_OR_EXPIRED),
                Some(e) if e.expires_at <= now || e.tx.is_closed() => {
                    map.remove(&digest);
                    Err(STREAM_STATUS_NOT_FOUND_OR_EXPIRED)
                }
                Some(e) if e.output_exposed => Err(STREAM_STATUS_ALREADY_EXPOSED),
                Some(e) if e.attaches >= e.max_attaches => Err(STREAM_STATUS_LIMIT_EXCEEDED),
                Some(e) => {
                    e.attaches += 1;
                    Ok(e.tx.clone())
                }
            }
        };
        let tx = match lookup {
            Ok(tx) => tx,
            Err(code) => {
                send_status_and_finish(&mut send, code).await;
                return;
            }
        };
        if !io_ok(send.write_all(&[STREAM_STATUS_OK]), idle).await {
            return;
        }
        let _ = tx
            .send(P2pClientStream {
                sender: P2pClientSender {
                    send,
                    idle_timeout: self.idle_timeout,
                    max_frame_bytes: self.max_frame_bytes,
                },
                receiver: P2pClientReceiver {
                    recv,
                    idle_timeout: self.idle_timeout,
                    max_frame_bytes: self.max_frame_bytes,
                },
                peer_id,
                attempt_id: attempt_id.to_owned(),
                path,
            })
            .await;
    }
}

/// RAII lease revoking a pending P2P stream rendezvous token on drop.
pub struct DirectStreamRendezvousGuard {
    registry: StreamRendezvousRegistry,
    digest: Option<TokenDigest>,
}

impl DirectStreamRendezvousGuard {
    pub fn mark_output_exposed(&self) {
        if let Some(digest) = self.digest
            && let Some(e) = self
                .registry
                .inner
                .lock()
                .expect("stream rendezvous lock poisoned")
                .get_mut(&digest)
        {
            e.output_exposed = true;
        }
    }

    pub fn revoke_now(&mut self) {
        if let Some(digest) = self.digest.take() {
            self.registry
                .inner
                .lock()
                .expect("stream rendezvous lock poisoned")
                .remove(&digest);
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
    sender: P2pClientSender,
    receiver: P2pClientReceiver,
    peer_id: EndpointId,
    attempt_id: String,
    path: DirectPath,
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
    pub fn split(self) -> (P2pClientSender, P2pClientReceiver) {
        (self.sender, self.receiver)
    }

    pub async fn send_input(
        &mut self,
        data: Bytes,
        metadata: &HashMap<String, String>,
        cancel: &DirectCancel,
    ) -> Result<(), DirectError> {
        self.sender.send_input(data, metadata, cancel).await
    }

    pub async fn send_input_end(&mut self, cancel: &DirectCancel) -> Result<(), DirectError> {
        self.sender.send_input_end(cancel).await
    }

    pub async fn send_ack_done(&mut self, cancel: &DirectCancel) -> Result<(), DirectError> {
        self.sender.send_ack_done(cancel).await
    }

    pub async fn send_cancel(&mut self, reason: &str) {
        self.sender.send_cancel(reason).await;
        self.receiver.stop_abort();
    }

    pub async fn recv_frame(
        &mut self,
        cancel: &DirectCancel,
    ) -> Result<Option<DirectStreamFrame>, DirectError> {
        self.receiver.recv_frame(cancel).await
    }

    pub fn reset_abort(&mut self) {
        self.sender.reset_abort();
        self.receiver.stop_abort();
    }
}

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
        write_data_frame(
            &mut self.send,
            TAG_INPUT_CHUNK,
            None,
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
        let bytes = truncate_utf8_bytes(reason, 1024);
        let mut buf = [0u8; 3 + 1024];
        buf[0] = TAG_CANCEL;
        buf[1..3].copy_from_slice(&(bytes.len() as u16).to_be_bytes());
        buf[3..3 + bytes.len()].copy_from_slice(bytes);
        let _ = tokio::time::timeout(
            Duration::from_millis(500),
            self.send.write_all(&buf[..3 + bytes.len()]),
        )
        .await;
        self.reset_abort();
    }

    pub fn reset_abort(&mut self) {
        let _ = self.send.reset(CANCEL_VARINT_CODE.into());
    }
}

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
        let mut tag = [0u8; 1];
        if !read_exact_or_eof(&mut self.recv, &mut tag, self.idle_timeout, cancel).await? {
            return Ok(None);
        }
        match tag[0] {
            TAG_OUTPUT_FRAME => {
                let mut flags = [0u8; 1];
                io_checked(self.recv.read_exact(&mut flags), self.idle_timeout, cancel).await?;
                let metadata = read_metadata(&mut self.recv, self.idle_timeout, cancel).await?;
                let data = read_payload(
                    &mut self.recv,
                    self.max_frame_bytes,
                    self.idle_timeout,
                    cancel,
                )
                .await?;
                Ok(Some(DirectStreamFrame::Output {
                    data,
                    metadata,
                    progress: (flags[0] & 0x01) != 0,
                }))
            }
            TAG_STREAM_DONE => {
                let mut c = [0u8; 16];
                io_checked(self.recv.read_exact(&mut c), self.idle_timeout, cancel).await?;
                Ok(Some(DirectStreamFrame::Done {
                    bytes_in: u64::from_be_bytes(c[0..8].try_into().unwrap()),
                    bytes_out: u64::from_be_bytes(c[8..16].try_into().unwrap()),
                }))
            }
            TAG_STREAM_ERROR => {
                let mut hdr = [0u8; 3];
                io_checked(self.recv.read_exact(&mut hdr), self.idle_timeout, cancel).await?;
                let code = read_str(
                    &mut self.recv,
                    u16::from_be_bytes([hdr[1], hdr[2]]) as usize,
                    MAX_ERROR_CODE_LEN,
                    self.idle_timeout,
                    cancel,
                )
                .await?;
                let mut len_buf = [0u8; 4];
                io_checked(
                    self.recv.read_exact(&mut len_buf),
                    self.idle_timeout,
                    cancel,
                )
                .await?;
                let message = read_str(
                    &mut self.recv,
                    u32::from_be_bytes(len_buf) as usize,
                    MAX_ERROR_MSG_LEN,
                    self.idle_timeout,
                    cancel,
                )
                .await?;
                Ok(Some(DirectStreamFrame::Error {
                    code,
                    message,
                    retryable: hdr[0] != 0,
                }))
            }
            other => Err(DirectError::Protocol(format!(
                "unexpected worker P2P stream frame tag 0x{other:02x}"
            ))),
        }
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
        let (tok_b, att_b) = (token.as_bytes(), attempt_id.as_bytes());
        if tok_b.len() > MAX_TOKEN_WIRE_LEN {
            return Err(DirectError::InvalidUri(
                "stream token length overflow".into(),
            ));
        }
        if att_b.len() > MAX_ATTEMPT_ID_WIRE_LEN {
            return Err(DirectError::Protocol("attempt_id length overflow".into()));
        }
        let mut req = [0u8; 5 + MAX_TOKEN_WIRE_LEN + MAX_ATTEMPT_ID_WIRE_LEN];
        req[0] = STREAM_PROTO_VERSION;
        req[1..3].copy_from_slice(&(tok_b.len() as u16).to_be_bytes());
        req[3..3 + tok_b.len()].copy_from_slice(tok_b);
        let p = 3 + tok_b.len();
        req[p..p + 2].copy_from_slice(&(att_b.len() as u16).to_be_bytes());
        req[p + 2..p + 2 + att_b.len()].copy_from_slice(att_b);

        io_checked(
            send.write_all(&req[..p + 2 + att_b.len()]),
            idle_timeout,
            cancel,
        )
        .await?;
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
                let metadata = read_metadata(&mut self.recv, self.idle_timeout, cancel).await?;
                let data = read_payload(
                    &mut self.recv,
                    self.max_frame_bytes,
                    self.idle_timeout,
                    cancel,
                )
                .await?;
                self.bytes_in = self.bytes_in.saturating_add(data.len() as u64);
                Ok(Some(DirectStreamInput::Chunk { data, metadata }))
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
                let reason = read_str(
                    &mut self.recv,
                    u16::from_be_bytes(len_buf) as usize,
                    u16::MAX as usize,
                    self.idle_timeout,
                    cancel,
                )
                .await?;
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

    pub async fn send_output(
        &mut self,
        data: Bytes,
        metadata: &HashMap<String, String>,
        progress: bool,
        cancel: &DirectCancel,
    ) -> Result<(), DirectError> {
        let len = data.len() as u64;
        write_data_frame(
            &mut self.send,
            TAG_OUTPUT_FRAME,
            Some(u8::from(progress)),
            &data,
            metadata,
            self.max_frame_bytes,
            self.idle_timeout,
            cancel,
        )
        .await?;
        self.bytes_out = self.bytes_out.saturating_add(len);
        Ok(())
    }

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

        let deadline = Instant::now() + ACK_DONE_TIMEOUT;
        while Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(Instant::now());
            let mut tag = [0u8; 1];
            match read_exact_or_eof(&mut self.recv, &mut tag, rem, cancel).await {
                Ok(true) if tag[0] == TAG_ACK_DONE => break,
                Ok(true) if tag[0] == TAG_INPUT_END => self.input_ended = true,
                Ok(true) if tag[0] == TAG_INPUT_CHUNK => {
                    let _ = read_metadata(&mut self.recv, rem, cancel).await;
                    let _ = read_payload(&mut self.recv, self.max_frame_bytes, rem, cancel).await;
                }
                _ => break,
            }
        }
        Ok(())
    }

    pub async fn send_error(&mut self, code: &str, message: &str, retryable: bool) {
        if self.finished {
            return;
        }
        self.finished = true;
        let code_b = truncate_utf8_bytes(code, MAX_ERROR_CODE_LEN);
        let msg_b = truncate_utf8_bytes(message, MAX_ERROR_MSG_LEN);
        let mut buf = Vec::with_capacity(8 + code_b.len() + msg_b.len());
        buf.push(TAG_STREAM_ERROR);
        buf.push(u8::from(retryable));
        buf.extend_from_slice(&(code_b.len() as u16).to_be_bytes());
        buf.extend_from_slice(code_b);
        buf.extend_from_slice(&(msg_b.len() as u32).to_be_bytes());
        buf.extend_from_slice(msg_b);
        let _ = tokio::time::timeout(ACK_DONE_TIMEOUT, self.send.write_all(&buf)).await;
        let _ = self.send.finish();
    }

    pub fn reset_abort(&mut self) {
        self.finished = true;
        let _ = self.send.reset(CANCEL_VARINT_CODE.into());
        let _ = self.recv.stop(CANCEL_VARINT_CODE.into());
    }
}

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &[u8] {
    let mut end = s.len().min(max_bytes);
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s.as_bytes()[..end]
}

#[allow(clippy::too_many_arguments)]
async fn write_data_frame(
    send: &mut SendStream,
    tag: u8,
    flag: Option<u8>,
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
    let data_len = u32::try_from(data.len())
        .map_err(|_| DirectError::Protocol("stream frame length overflow".into()))?;

    if metadata.is_empty() {
        let mut hdr = [0u8; 12];
        let mut p = 0;
        hdr[p] = tag;
        p += 1;
        if let Some(f) = flag {
            hdr[p] = f;
            p += 1;
        }
        hdr[p..p + 4].copy_from_slice(&2u32.to_be_bytes());
        p += 6;
        hdr[p..p + 4].copy_from_slice(&data_len.to_be_bytes());
        io_checked(send.write_all(&hdr[..p + 4]), idle_timeout, cancel).await?;
    } else {
        let count = u16::try_from(metadata.len())
            .map_err(|_| DirectError::Protocol("frame metadata count overflow".into()))?;
        let meta_start = 5 + usize::from(flag.is_some());
        let mut head = Vec::with_capacity(meta_start + 64);
        head.push(tag);
        if let Some(f) = flag {
            head.push(f);
        }
        head.extend_from_slice(&[0u8; 4]);
        head.extend_from_slice(&count.to_be_bytes());
        for (k, v) in metadata {
            let (kb, vb) = (k.as_bytes(), v.as_bytes());
            let kl = u16::try_from(kb.len())
                .map_err(|_| DirectError::Protocol("frame metadata key too long".into()))?;
            let vl = u32::try_from(vb.len())
                .map_err(|_| DirectError::Protocol("frame metadata value too long".into()))?;
            head.extend_from_slice(&kl.to_be_bytes());
            head.extend_from_slice(kb);
            head.extend_from_slice(&vl.to_be_bytes());
            head.extend_from_slice(vb);
            if head.len() - meta_start > MAX_META_WIRE_BYTES {
                return Err(DirectError::Protocol(format!(
                    "frame metadata exceeds {MAX_META_WIRE_BYTES} bytes"
                )));
            }
        }
        let meta_len = (head.len() - meta_start) as u32;
        head[meta_start - 4..meta_start].copy_from_slice(&meta_len.to_be_bytes());
        head.extend_from_slice(&data_len.to_be_bytes());
        io_checked(send.write_all(&head), idle_timeout, cancel).await?;
    }
    if !data.is_empty() {
        io_checked(send.write_all(data), idle_timeout, cancel).await?;
    }
    Ok(())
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
    if meta_len <= 256 {
        let mut stack = [0u8; 256];
        io_checked(
            recv.read_exact(&mut stack[..meta_len]),
            idle_timeout,
            cancel,
        )
        .await?;
        return decode_metadata(&stack[..meta_len]);
    }
    let mut buf = vec![0u8; meta_len];
    io_checked(recv.read_exact(&mut buf), idle_timeout, cancel).await?;
    decode_metadata(&buf)
}

fn decode_metadata(buf: &[u8]) -> Result<HashMap<String, String>, DirectError> {
    let err = || DirectError::Protocol("malformed frame metadata".into());
    if buf.len() < 2 {
        return Err(err());
    }
    let count = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    if count == 0 {
        return if buf.len() == 2 {
            Ok(HashMap::new())
        } else {
            Err(err())
        };
    }
    let mut map = HashMap::with_capacity(count.min(64));
    let mut p = 2;
    for _ in 0..count {
        let kl =
            u16::from_be_bytes(buf.get(p..p + 2).ok_or_else(err)?.try_into().unwrap()) as usize;
        p += 2;
        let k = std::str::from_utf8(buf.get(p..p + kl).ok_or_else(err)?)
            .map_err(|_| err())?
            .to_owned();
        p += kl;
        let vl =
            u32::from_be_bytes(buf.get(p..p + 4).ok_or_else(err)?.try_into().unwrap()) as usize;
        p += 4;
        let v = std::str::from_utf8(buf.get(p..p + vl).ok_or_else(err)?)
            .map_err(|_| err())?
            .to_owned();
        p += vl;
        map.insert(k, v);
    }
    if p != buf.len() {
        return Err(err());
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
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > max_frame_bytes {
        return Err(DirectError::ObjectTooLarge {
            size: len as u64,
            limit: max_frame_bytes,
        });
    }
    if len == 0 {
        return Ok(Bytes::new());
    }
    let mut out = vec![0u8; len];
    io_checked(recv.read_exact(&mut out), idle_timeout, cancel).await?;
    Ok(Bytes::from(out))
}

async fn read_str(
    recv: &mut RecvStream,
    len: usize,
    max_len: usize,
    idle_timeout: Duration,
    cancel: &DirectCancel,
) -> Result<String, DirectError> {
    if len > max_len {
        return Err(DirectError::Protocol(format!(
            "wire string length {len} exceeds {max_len}"
        )));
    }
    if len == 0 {
        return Ok(String::new());
    }
    let mut buf = vec![0u8; len];
    io_checked(recv.read_exact(&mut buf), idle_timeout, cancel).await?;
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

async fn read_exact_or_eof(
    recv: &mut RecvStream,
    buf: &mut [u8],
    idle_timeout: Duration,
    cancel: &DirectCancel,
) -> Result<bool, DirectError> {
    let mut filled = 0;
    while filled < buf.len() {
        let Some(n) = io_checked(recv.read(&mut buf[filled..]), idle_timeout, cancel).await? else {
            return if filled == 0 {
                Ok(false)
            } else {
                Err(DirectError::Protocol("unexpected EOF mid-header".into()))
            };
        };
        filled += n;
    }
    Ok(true)
}
