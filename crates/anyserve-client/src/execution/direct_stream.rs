//! Full-duplex live P2P streaming invocation over `iroh` QUIC (`anyserve/p2p-stream/1`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use tokio::sync::mpsc;
use tonic::Status;

use super::{ExecutionClient, Invocation, SEND_QUEUE, is_public_relay_throttled, v2};
use crate::direct::{
    DirectCancel, DirectEndpoint, DirectError, DirectPath, DirectStreamFrame,
    DirectStreamRendezvousGuard, P2pClientStream, resolve_direct_outputs,
};

enum DirectStreamCmd {
    Input {
        data: Bytes,
        metadata: HashMap<String, String>,
    },
    FinishInput,
}

#[derive(Default)]
struct DirectStreamStats {
    fell_back_inline: AtomicBool,
    fallback_from_job_id: OnceLock<String>,
    direct_path: AtomicU8, // 0 = None, 1 = Direct, 2 = Relay
    p2p_bytes_in: AtomicU64,
    p2p_bytes_out: AtomicU64,
}

impl DirectStreamStats {
    fn set_path(&self, path: DirectPath) {
        self.direct_path.store(
            match path {
                DirectPath::Direct => 1,
                DirectPath::Relay => 2,
            },
            Ordering::Relaxed,
        );
    }

    fn path(&self) -> Option<DirectPath> {
        match self.direct_path.load(Ordering::Relaxed) {
            1 => Some(DirectPath::Direct),
            2 => Some(DirectPath::Relay),
            _ => None,
        }
    }
}

/// Cloneable input sender half of a [`DirectStreamingInvocation`].
#[derive(Clone)]
pub struct DirectStreamSender {
    tx: mpsc::Sender<DirectStreamCmd>,
}

impl DirectStreamSender {
    pub async fn send(&self, data: impl Into<Bytes>) -> Result<(), Status> {
        self.send_with_metadata(data, HashMap::new()).await
    }

    pub async fn send_with_metadata(
        &self,
        data: impl Into<Bytes>,
        metadata: HashMap<String, String>,
    ) -> Result<(), Status> {
        self.tx
            .send(DirectStreamCmd::Input {
                data: data.into(),
                metadata,
            })
            .await
            .map_err(|_| Status::unavailable("direct streaming invocation input closed"))
    }

    pub async fn finish_input(&self) -> Result<(), Status> {
        self.tx
            .send(DirectStreamCmd::FinishInput)
            .await
            .map_err(|_| Status::unavailable("direct streaming invocation input closed"))
    }
}

/// Full-duplex live P2P streaming handle returned by [`ExecutionClient::invoke_stream_direct`].
pub struct DirectStreamingInvocation {
    sender: DirectStreamSender,
    events: mpsc::Receiver<Result<v2::ExecutionEvent, Status>>,
    cancel: DirectCancel,
    stats: Arc<DirectStreamStats>,
    driver: tokio::task::JoinHandle<()>,
}

impl DirectStreamingInvocation {
    pub(crate) async fn start(
        client: &mut ExecutionClient,
        endpoint: Arc<DirectEndpoint>,
        spec: v2::JobSpec,
    ) -> Result<Self, Status> {
        if spec
            .policy
            .as_ref()
            .is_some_and(|p| p.durability == v2::Durability::Durable as i32)
        {
            return Err(Status::invalid_argument(
                "invoke_stream_direct only supports ephemeral invocations",
            ));
        }

        let max_attaches =
            crate::direct::derive_input_max_fetches(spec.policy.as_ref().map(|p| p.max_attempts));
        let (rendezvous_uri, p2p_rx, rendezvous_guard) = endpoint
            .register_stream_rendezvous(max_attaches)
            .map_err(DirectError::into_status)?;

        let fallback_spec = endpoint.config().fallback_to_relay.then(|| spec.clone());
        let replay_budget = endpoint
            .config()
            .inline_fallback_limit_bytes
            .max(1024 * 1024);

        let mut direct_spec = spec;
        for (k, v) in [
            (crate::DIRECT_CAPABILITY_KEY, crate::DIRECT_CAPABILITY_VALUE),
            (
                crate::DIRECT_STREAM_CAPABILITY_KEY,
                crate::DIRECT_CAPABILITY_VALUE,
            ),
            (
                crate::DIRECT_STREAM_URI_METADATA_KEY,
                rendezvous_uri.as_str(),
            ),
        ] {
            direct_spec.metadata.insert(k.to_owned(), v.to_owned());
        }
        direct_spec
            .demand
            .get_or_insert_with(Default::default)
            .required_attributes
            .insert(
                crate::DIRECT_STREAM_CAPABILITY_KEY.to_owned(),
                crate::DIRECT_CAPABILITY_VALUE.to_owned(),
            );

        let control = client.invoke_stream(direct_spec).await?;
        let (input_tx, input_rx) = mpsc::channel(SEND_QUEUE);
        let (events_tx, events_rx) = mpsc::channel(SEND_QUEUE);
        let cancel = DirectCancel::new();
        let stats = Arc::new(DirectStreamStats::default());

        let driver = tokio::spawn(drive_direct_stream(DriverCtx {
            client: client.clone(),
            endpoint,
            control,
            p2p_rx,
            rendezvous_guard,
            input_rx,
            events_tx,
            fallback_spec,
            replay_budget,
            cancel: cancel.clone(),
            stats: Arc::clone(&stats),
        }));

        Ok(Self {
            sender: DirectStreamSender { tx: input_tx },
            events: events_rx,
            cancel,
            stats,
            driver,
        })
    }

    pub fn sender(&self) -> DirectStreamSender {
        self.sender.clone()
    }
    pub async fn send(&self, data: impl Into<Bytes>) -> Result<(), Status> {
        self.sender.send(data).await
    }
    pub async fn send_with_metadata(
        &self,
        data: impl Into<Bytes>,
        metadata: HashMap<String, String>,
    ) -> Result<(), Status> {
        self.sender.send_with_metadata(data, metadata).await
    }
    pub async fn finish_input(&self) -> Result<(), Status> {
        self.sender.finish_input().await
    }
    pub async fn message(&mut self) -> Result<Option<v2::ExecutionEvent>, Status> {
        self.events.recv().await.transpose()
    }
    pub fn cancel_handle(&self) -> DirectCancel {
        self.cancel.clone()
    }
    pub fn fell_back_inline(&self) -> bool {
        self.stats.fell_back_inline.load(Ordering::Relaxed)
    }
    pub fn fallback_from_job_id(&self) -> Option<String> {
        self.stats.fallback_from_job_id.get().cloned()
    }
    pub fn direct_path(&self) -> Option<DirectPath> {
        self.stats.path()
    }
    pub fn p2p_bytes_in(&self) -> u64 {
        self.stats.p2p_bytes_in.load(Ordering::Relaxed)
    }
    pub fn p2p_bytes_out(&self) -> u64 {
        self.stats.p2p_bytes_out.load(Ordering::Relaxed)
    }
}

impl Drop for DirectStreamingInvocation {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.driver.abort();
    }
}

struct DriverCtx {
    client: ExecutionClient,
    endpoint: Arc<DirectEndpoint>,
    control: Invocation,
    p2p_rx: mpsc::Receiver<P2pClientStream>,
    rendezvous_guard: DirectStreamRendezvousGuard,
    input_rx: mpsc::Receiver<DirectStreamCmd>,
    events_tx: mpsc::Sender<Result<v2::ExecutionEvent, Status>>,
    fallback_spec: Option<v2::JobSpec>,
    replay_budget: usize,
    cancel: DirectCancel,
    stats: Arc<DirectStreamStats>,
}

struct ReplayBuffer {
    chunks: Vec<(Bytes, HashMap<String, String>)>,
    total: usize,
    budget: usize,
    overflowed: bool,
}

impl ReplayBuffer {
    fn new(budget: usize) -> Self {
        Self {
            chunks: Vec::new(),
            total: 0,
            budget,
            overflowed: false,
        }
    }

    fn can_buffer_pre_attach(&self) -> bool {
        !self.overflowed && self.total < self.budget
    }

    /// Buffers an unsent Phase-A chunk without ever dropping it. If this chunk pushes
    /// buffered bytes past `budget`, marks `overflowed = true` while keeping `chunks`
    /// intact until flushed to the first worker.
    fn push_pre_attach(&mut self, data: Bytes, meta: HashMap<String, String>) {
        self.total = self.total.saturating_add(data.len());
        if self.total > self.budget {
            self.overflowed = true;
        }
        self.chunks.push((data, meta));
    }

    /// Records a chunk already being transmitted to an attached worker in Phase B.
    fn record_sent(&mut self, data: &Bytes, meta: &HashMap<String, String>) {
        if self.overflowed {
            return;
        }
        if self.total.saturating_add(data.len()) > self.budget {
            self.clear();
            return;
        }
        self.total += data.len();
        self.chunks.push((data.clone(), meta.clone()));
    }

    fn clear(&mut self) {
        self.chunks.clear();
        self.total = 0;
        self.overflowed = true;
    }
}

fn track_ids(ev: &v2::ExecutionEvent, job_id: &mut String, attempt_id: &mut String, seq: &mut u64) {
    if !ev.job_id.is_empty() {
        *job_id = ev.job_id.clone();
    }
    if !ev.attempt_id.is_empty() {
        *attempt_id = ev.attempt_id.clone();
    }
    *seq = (*seq).max(ev.sequence);
}

async fn drive_direct_stream(mut ctx: DriverCtx) {
    let mut replay = ReplayBuffer::new(ctx.replay_budget);
    let (mut input_finished, mut input_closed, mut exposed_output) = (false, false, false);
    let (mut job_id, mut attempt_id, mut last_seq) = (String::new(), String::new(), 0u64);

    loop {
        // Phase A: wait for a worker to attach via QUIC P2P while buffering inputs and control events.
        // Pause reading `input_rx` once buffered bytes reach `replay_budget` so bounded `mpsc`
        // applies natural backpressure without ever dropping unsent pre-attach chunks.
        let attached = loop {
            tokio::select! {
                _ = ctx.cancel.cancelled() => return,
                cmd = ctx.input_rx.recv(), if !input_finished && !input_closed && replay.can_buffer_pre_attach() => match cmd {
                    Some(DirectStreamCmd::Input { data, metadata }) => replay.push_pre_attach(data, metadata),
                    Some(DirectStreamCmd::FinishInput) => input_finished = true,
                    None => input_closed = true,
                },
                p2p = ctx.p2p_rx.recv() => match p2p {
                    Some(stream) => break stream,
                    None => return,
                },
                ev_res = ctx.control.events.message() => match ev_res {
                    Ok(Some(ev)) => {
                        track_ids(&ev, &mut job_id, &mut attempt_id, &mut last_seq);
                        if let Some(v2::execution_event::Event::Finished(ref fin)) = ev.event {
                            if is_public_relay_throttled(fin) {
                                if !exposed_output
                                    && !replay.overflowed
                                    && let Some(mut fb) = ctx.fallback_spec.take()
                                {
                                    ctx.rendezvous_guard.revoke_now();
                                    strip_direct_stream_spec(&mut fb);
                                    let _ = ctx.stats.fallback_from_job_id.set(ev.job_id.clone());
                                    ctx.stats.fell_back_inline.store(true, Ordering::Relaxed);
                                    run_relay_fallback(&mut ctx, fb, &replay.chunks, input_finished).await;
                                    return;
                                }
                                let _ = ctx.events_tx.send(Err(DirectError::PublicRelayThrottled {
                                    detail: "P2P streaming blocked on rate-limited public n0 relay".into(),
                                }.into_status())).await;
                                return;
                            }
                            resolve_and_send_finished(&ctx.endpoint, &ctx.cancel, &ctx.events_tx, ev).await;
                            return;
                        }
                        if ctx.events_tx.send(Ok(ev)).await.is_err() { return; }
                    }
                    Ok(None) => return,
                    Err(st) => { let _ = ctx.events_tx.send(Err(st)).await; return; }
                }
            }
        };

        // Phase B: flush buffered inputs and pump full-duplex QUIC P2P + control events.
        ctx.stats.set_path(attached.path());
        if !attached.attempt_id().is_empty() {
            attempt_id = attached.attempt_id().to_owned();
        }
        let (mut p2p_send, mut p2p_recv) = attached.split();

        let mut flush_err = false;
        for (data, meta) in &replay.chunks {
            if p2p_send
                .send_input(data.clone(), meta, &ctx.cancel)
                .await
                .is_err()
            {
                flush_err = true;
                break;
            }
            ctx.stats
                .p2p_bytes_in
                .fetch_add(data.len() as u64, Ordering::Relaxed);
        }
        if !flush_err && input_finished && p2p_send.send_input_end(&ctx.cancel).await.is_err() {
            flush_err = true;
        }
        if flush_err {
            p2p_send.reset_abort();
            p2p_recv.stop_abort();
            if exposed_output || replay.overflowed {
                ctx.rendezvous_guard.revoke_now();
                let msg = if exposed_output {
                    "P2P peer stream dropped while sending input after output started"
                } else {
                    "P2P peer stream dropped after input exceeded replay budget; cannot retry without truncated input"
                };
                emit_interrupted(&ctx.events_tx, &job_id, &attempt_id, last_seq + 1, msg).await;
                return;
            }
            continue;
        }
        // Release unsent pre-attach chunks that pushed past the replay budget only AFTER sending.
        if replay.overflowed {
            replay.clear();
        }

        let mut p2p_input_closed = input_finished || input_closed;
        let (mut p2p_done, mut retry_outer) = (false, false);
        let mut pending_finished = None;

        while !p2p_done {
            tokio::select! {
                _ = ctx.cancel.cancelled() => {
                    p2p_send.send_cancel("caller cancelled").await;
                    p2p_recv.stop_abort();
                    return;
                }
                cmd = ctx.input_rx.recv(), if !p2p_input_closed => match cmd {
                    Some(DirectStreamCmd::Input { data, metadata }) => {
                        if !exposed_output { replay.record_sent(&data, &metadata); }
                        let len = data.len() as u64;
                        if p2p_send.send_input(data, &metadata, &ctx.cancel).await.is_err() {
                            p2p_input_closed = true;
                        } else {
                            ctx.stats.p2p_bytes_in.fetch_add(len, Ordering::Relaxed);
                        }
                    }
                    Some(DirectStreamCmd::FinishInput) => {
                        input_finished = true;
                        p2p_input_closed = true;
                        let _ = p2p_send.send_input_end(&ctx.cancel).await;
                    }
                    None => { input_closed = true; p2p_input_closed = true; }
                },
                frame = p2p_recv.recv_frame(&ctx.cancel) => match frame {
                    Ok(Some(DirectStreamFrame::Output { data, metadata, progress })) => {
                        ctx.stats.p2p_bytes_out.fetch_add(data.len() as u64, Ordering::Relaxed);
                        if !progress && !exposed_output {
                            exposed_output = true;
                            ctx.rendezvous_guard.mark_output_exposed();
                            replay.clear();
                        }
                        last_seq = last_seq.saturating_add(1);
                        let ev = v2::ExecutionEvent {
                            job_id: job_id.clone(),
                            sequence: last_seq,
                            attempt_id: attempt_id.clone(),
                            at_ms: 0,
                            event: Some(v2::execution_event::Event::Output(v2::Output { data, metadata, progress })),
                        };
                        if ctx.events_tx.send(Ok(ev)).await.is_err() {
                            p2p_send.send_cancel("caller closed stream").await;
                            p2p_recv.stop_abort();
                            return;
                        }
                    }
                    Ok(Some(DirectStreamFrame::Done { bytes_in, bytes_out })) => {
                        ctx.stats.p2p_bytes_in.fetch_max(bytes_in, Ordering::Relaxed);
                        ctx.stats.p2p_bytes_out.fetch_max(bytes_out, Ordering::Relaxed);
                        let _ = p2p_send.send_ack_done(&ctx.cancel).await;
                        p2p_done = true;
                    }
                    Ok(Some(DirectStreamFrame::Error { code, message, retryable })) => {
                        p2p_send.reset_abort();
                        p2p_recv.stop_abort();
                        if !exposed_output && !replay.overflowed && retryable { retry_outer = true; break; }
                        if exposed_output || (retryable && replay.overflowed) {
                            ctx.rendezvous_guard.revoke_now();
                            let detail = if exposed_output {
                                format!("worker failed after streaming started ({code}): {message}")
                            } else {
                                format!("worker failed after input exceeded replay budget ({code}): {message}")
                            };
                            emit_interrupted(&ctx.events_tx, &job_id, &attempt_id, last_seq + 1, &detail).await;
                            return;
                        }
                        p2p_done = true;
                    }
                    Ok(None) | Err(_) => {
                        p2p_send.reset_abort();
                        p2p_recv.stop_abort();
                        if exposed_output || replay.overflowed {
                            ctx.rendezvous_guard.revoke_now();
                            let msg = if exposed_output {
                                "P2P worker disconnected before StreamDone after output was exposed"
                            } else {
                                "P2P worker disconnected after input exceeded replay budget; cannot retry without truncated input"
                            };
                            emit_interrupted(&ctx.events_tx, &job_id, &attempt_id, last_seq + 1, msg).await;
                            return;
                        }
                        retry_outer = true;
                        break;
                    }
                },
                ev_res = ctx.control.events.message(), if pending_finished.is_none() => match ev_res {
                    Ok(Some(ev)) => {
                        track_ids(&ev, &mut job_id, &mut attempt_id, &mut last_seq);
                        if matches!(ev.event, Some(v2::execution_event::Event::Finished(_))) {
                            pending_finished = Some(ev);
                        } else if ctx.events_tx.send(Ok(ev)).await.is_err() {
                            p2p_send.send_cancel("caller closed stream").await;
                            p2p_recv.stop_abort();
                            return;
                        }
                    }
                    Ok(None) => {
                        if exposed_output {
                            emit_interrupted(&ctx.events_tx, &job_id, &attempt_id, last_seq + 1,
                                "control plane stream closed before P2P completion").await;
                            return;
                        }
                        p2p_done = true;
                    }
                    Err(st) => { let _ = ctx.events_tx.send(Err(st)).await; return; }
                }
            }
        }

        if let Some(ev) = pending_finished.take() {
            ctx.rendezvous_guard.revoke_now();
            resolve_and_send_finished(&ctx.endpoint, &ctx.cancel, &ctx.events_tx, ev).await;
            return;
        }
        if retry_outer {
            continue;
        }
        ctx.rendezvous_guard.revoke_now();

        loop {
            tokio::select! {
                _ = ctx.cancel.cancelled() => return,
                ev_res = ctx.control.events.message() => match ev_res {
                    Ok(Some(ev)) => {
                        if matches!(ev.event, Some(v2::execution_event::Event::Finished(_))) {
                            resolve_and_send_finished(&ctx.endpoint, &ctx.cancel, &ctx.events_tx, ev).await;
                            return;
                        }
                        if ctx.events_tx.send(Ok(ev)).await.is_err() { return; }
                    }
                    Ok(None) => return,
                    Err(st) => { let _ = ctx.events_tx.send(Err(st)).await; return; }
                }
            }
        }
    }
}

fn strip_direct_stream_spec(spec: &mut v2::JobSpec) {
    for key in [
        crate::DIRECT_CAPABILITY_KEY,
        crate::DIRECT_STREAM_CAPABILITY_KEY,
        crate::DIRECT_STREAM_URI_METADATA_KEY,
    ] {
        spec.metadata.remove(key);
    }
    if let Some(demand) = spec.demand.as_mut() {
        demand
            .required_attributes
            .remove(crate::DIRECT_CAPABILITY_KEY);
        demand
            .required_attributes
            .remove(crate::DIRECT_STREAM_CAPABILITY_KEY);
    }
}

async fn resolve_and_send_finished(
    endpoint: &DirectEndpoint,
    cancel: &DirectCancel,
    events_tx: &mpsc::Sender<Result<v2::ExecutionEvent, Status>>,
    mut ev: v2::ExecutionEvent,
) {
    if let Some(v2::execution_event::Event::Finished(ref mut fin)) = ev.event
        && fin.state == v2::JobState::Succeeded as i32
    {
        fin.outputs.retain(|obj| {
            let is_receipt = obj
                .metadata
                .get(crate::DIRECT_STREAM_RECEIPT_METADATA_KEY)
                .is_some_and(|v| v == crate::DIRECT_CAPABILITY_VALUE);
            !(is_receipt && matches!(&obj.body, Some(v2::object::Body::Inline(b)) if b.is_empty()))
        });
        if let Err(err) = resolve_direct_outputs(endpoint, cancel, &mut fin.outputs, None).await {
            let _ = events_tx.send(Err(err.into_status())).await;
            return;
        }
    }
    let _ = events_tx.send(Ok(ev)).await;
}

async fn emit_interrupted(
    events_tx: &mpsc::Sender<Result<v2::ExecutionEvent, Status>>,
    job_id: &str,
    attempt_id: &str,
    sequence: u64,
    message: &str,
) {
    let _ = events_tx
        .send(Ok(v2::ExecutionEvent {
            job_id: job_id.to_owned(),
            sequence,
            attempt_id: attempt_id.to_owned(),
            at_ms: 0,
            event: Some(v2::execution_event::Event::Finished(
                v2::ExecutionFinished {
                    state: v2::JobState::Failed as i32,
                    outputs: Vec::new(),
                    error: Some(v2::ErrorInfo {
                        code: crate::ERROR_CODE_OUTPUT_INTERRUPTED.to_owned(),
                        message: message.to_owned(),
                        retryable: false,
                    }),
                },
            )),
        }))
        .await;
}

fn input_req(data: Bytes, metadata: HashMap<String, String>) -> v2::InvokeRequest {
    v2::InvokeRequest {
        msg: Some(v2::invoke_request::Msg::Input(v2::InputChunk {
            data,
            metadata,
        })),
    }
}

fn input_end_req() -> v2::InvokeRequest {
    v2::InvokeRequest {
        msg: Some(v2::invoke_request::Msg::InputEnd(v2::InputEnd {})),
    }
}

async fn run_relay_fallback(
    ctx: &mut DriverCtx,
    spec: v2::JobSpec,
    replayed: &[(Bytes, HashMap<String, String>)],
    input_finished: bool,
) {
    let mut inv = match ctx.client.invoke_stream(spec).await {
        Ok(inv) => inv,
        Err(st) => {
            let _ = ctx.events_tx.send(Err(st)).await;
            return;
        }
    };
    for (data, meta) in replayed {
        if inv
            .input
            .send(input_req(data.clone(), meta.clone()))
            .await
            .is_err()
        {
            break;
        }
    }
    if input_finished {
        let _ = inv.input.send(input_end_req()).await;
    }
    let mut rx_closed = input_finished;
    loop {
        tokio::select! {
            _ = ctx.cancel.cancelled() => return,
            cmd = ctx.input_rx.recv(), if !rx_closed => match cmd {
                Some(DirectStreamCmd::Input { data, metadata }) => {
                    if inv.input.send(input_req(data, metadata)).await.is_err() { rx_closed = true; }
                }
                Some(DirectStreamCmd::FinishInput) => {
                    rx_closed = true;
                    let _ = inv.input.send(input_end_req()).await;
                }
                None => rx_closed = true,
            },
            ev_res = inv.events.message() => match ev_res {
                Ok(Some(ev)) => {
                    let terminal = matches!(ev.event, Some(v2::execution_event::Event::Finished(_)));
                    if ctx.events_tx.send(Ok(ev)).await.is_err() || terminal { return; }
                }
                Ok(None) => return,
                Err(st) => { let _ = ctx.events_tx.send(Err(st)).await; return; }
            }
        }
    }
}
