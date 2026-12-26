//! Full-duplex live P2P streaming invocation over `iroh` QUIC (`anyserve/p2p-stream/1`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use tokio::sync::mpsc;
use tonic::Status;

use super::{ExecutionClient, Invocation, SEND_QUEUE, v2};
use crate::direct::{
    DirectCancel, DirectEndpoint, DirectPath, DirectStreamFrame, DirectStreamRendezvousGuard,
    P2pClientStream,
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
    fell_back_inline: bool,
    fallback_from_job_id: Option<String>,
    direct_path: Option<DirectPath>,
    p2p_bytes_in: u64,
    p2p_bytes_out: u64,
}

/// Cloneable input sender half of a [`DirectStreamingInvocation`].
///
/// Safe to use concurrently from another task or thread while the main caller
/// consumes [`DirectStreamingInvocation::message`].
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

/// Full-duplex live P2P streaming handle returned by
/// [`ExecutionClient::invoke_stream_direct`].
///
/// - Sends input chunks and receives output/progress frames directly over `iroh`
///   QUIC (`anyserve/p2p-stream/1`) with zero payload bytes relayed through the
///   control plane.
/// - Preserves AnyServe semantics: pre-output worker crashes retry cleanly on
///   another direct worker; post-output peer drops fail fast with
///   `output_interrupted`; `direct_public_relay_throttled` transparently falls
///   back once to control-plane relay streaming when `DirectConfig::fallback_to_relay`
///   is enabled.
/// - Dropping this handle cancels both the QUIC P2P stream and the control-plane
///   invocation immediately.
pub struct DirectStreamingInvocation {
    sender: DirectStreamSender,
    events: mpsc::Receiver<Result<v2::ExecutionEvent, Status>>,
    cancel: DirectCancel,
    stats: Arc<Mutex<DirectStreamStats>>,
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
            .map_err(crate::direct::DirectError::into_status)?;

        let fallback_spec = endpoint.config().fallback_to_relay.then(|| spec.clone());
        let replay_budget = endpoint
            .config()
            .inline_fallback_limit_bytes
            .max(1024 * 1024);

        let mut direct_spec = spec;
        direct_spec.metadata.insert(
            crate::DIRECT_CAPABILITY_KEY.to_owned(),
            crate::DIRECT_CAPABILITY_VALUE.to_owned(),
        );
        direct_spec.metadata.insert(
            crate::DIRECT_STREAM_CAPABILITY_KEY.to_owned(),
            crate::DIRECT_CAPABILITY_VALUE.to_owned(),
        );
        direct_spec.metadata.insert(
            crate::DIRECT_STREAM_URI_METADATA_KEY.to_owned(),
            rendezvous_uri,
        );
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
        let stats = Arc::new(Mutex::new(DirectStreamStats::default()));

        let driver = tokio::spawn(drive_direct_streaming_invocation(DriverContext {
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

    /// Returns a cloneable sender half for concurrent full-duplex streaming.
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
        match self.events.recv().await {
            Some(item) => item.map(Some),
            None => Ok(None),
        }
    }

    pub fn cancel_handle(&self) -> DirectCancel {
        self.cancel.clone()
    }

    pub fn fell_back_inline(&self) -> bool {
        self.stats
            .lock()
            .expect("direct stream stats poisoned")
            .fell_back_inline
    }

    pub fn fallback_from_job_id(&self) -> Option<String> {
        self.stats
            .lock()
            .expect("direct stream stats poisoned")
            .fallback_from_job_id
            .clone()
    }

    pub fn direct_path(&self) -> Option<DirectPath> {
        self.stats
            .lock()
            .expect("direct stream stats poisoned")
            .direct_path
    }

    pub fn p2p_bytes_in(&self) -> u64 {
        self.stats
            .lock()
            .expect("direct stream stats poisoned")
            .p2p_bytes_in
    }

    pub fn p2p_bytes_out(&self) -> u64 {
        self.stats
            .lock()
            .expect("direct stream stats poisoned")
            .p2p_bytes_out
    }
}

impl Drop for DirectStreamingInvocation {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.driver.abort();
    }
}

struct DriverContext {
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
    stats: Arc<Mutex<DirectStreamStats>>,
}

struct ReplayBuffer {
    chunks: Vec<(Bytes, HashMap<String, String>)>,
    total_bytes: usize,
    budget: usize,
    overflowed: bool,
}

impl ReplayBuffer {
    fn new(budget: usize) -> Self {
        Self {
            chunks: Vec::new(),
            total_bytes: 0,
            budget,
            overflowed: false,
        }
    }

    fn push(&mut self, data: &Bytes, metadata: &HashMap<String, String>) {
        if self.overflowed {
            return;
        }
        if self.total_bytes.saturating_add(data.len()) > self.budget {
            self.overflowed = true;
            self.chunks.clear();
            self.total_bytes = 0;
            return;
        }
        self.total_bytes += data.len();
        self.chunks.push((data.clone(), metadata.clone()));
    }

    fn clear(&mut self) {
        self.chunks.clear();
        self.total_bytes = 0;
        self.overflowed = true;
    }
}

async fn drive_direct_streaming_invocation(mut ctx: DriverContext) {
    let mut replay = ReplayBuffer::new(ctx.replay_budget);
    let mut input_finished = false;
    let mut input_channel_closed = false;
    let mut has_exposed_output = false;
    let mut current_job_id = String::new();
    let mut current_attempt_id = String::new();
    let mut last_seq = 0u64;

    loop {
        // Phase A: wait for a worker to attach via QUIC P2P, while buffering
        // client inputs and forwarding control-plane lifecycle events.
        let attached: P2pClientStream = loop {
            tokio::select! {
                _ = ctx.cancel.cancelled() => return,
                cmd = ctx.input_rx.recv(), if !input_finished && !input_channel_closed => {
                    match cmd {
                        Some(DirectStreamCmd::Input { data, metadata }) => {
                            replay.push(&data, &metadata);
                        }
                        Some(DirectStreamCmd::FinishInput) => {
                            input_finished = true;
                        }
                        None => {
                            input_channel_closed = true;
                        }
                    }
                }
                maybe_p2p = ctx.p2p_rx.recv() => {
                    match maybe_p2p {
                        Some(stream) => break stream,
                        None => return,
                    }
                }
                ev_res = ctx.control.events.message() => {
                    match ev_res {
                        Ok(Some(ev)) => {
                            if !ev.job_id.is_empty() {
                                current_job_id = ev.job_id.clone();
                            }
                            if !ev.attempt_id.is_empty() {
                                current_attempt_id = ev.attempt_id.clone();
                            }
                            last_seq = last_seq.max(ev.sequence);

                            if let Some(v2::execution_event::Event::Finished(ref fin)) = ev.event {
                                let is_throttled = fin.state == v2::JobState::Failed as i32
                                    && fin.error.as_ref().is_some_and(|err| {
                                        err.code == crate::ERROR_CODE_DIRECT_PUBLIC_RELAY_THROTTLED
                                    });
                                if is_throttled
                                    && !has_exposed_output
                                    && !replay.overflowed
                                    && let Some(mut fb_spec) = ctx.fallback_spec.take()
                                {
                                    ctx.rendezvous_guard.revoke_now();
                                    strip_direct_stream_spec(&mut fb_spec);
                                    {
                                        let mut st = ctx.stats.lock().expect("stats poisoned");
                                        st.fallback_from_job_id = Some(ev.job_id.clone());
                                        st.fell_back_inline = true;
                                    }
                                    run_relay_fallback(
                                        &mut ctx.client,
                                        fb_spec,
                                        &replay.chunks,
                                        input_finished,
                                        &mut ctx.input_rx,
                                        &ctx.events_tx,
                                        &ctx.cancel,
                                    )
                                    .await;
                                    return;
                                }
                                if is_throttled {
                                    let _ = ctx.events_tx.send(Err(
                                        crate::direct::DirectError::PublicRelayThrottled {
                                            detail: "P2P streaming blocked on rate-limited public n0 relay".into(),
                                        }
                                        .into_status(),
                                    )).await;
                                    return;
                                }
                                resolve_and_clean_finished(
                                    &ctx.endpoint,
                                    &ctx.cancel,
                                    &ctx.events_tx,
                                    ev,
                                )
                                .await;
                                return;
                            }
                            if ctx.events_tx.send(Ok(ev)).await.is_err() {
                                return;
                            }
                        }
                        Ok(None) => return,
                        Err(status) => {
                            let _ = ctx.events_tx.send(Err(status)).await;
                            return;
                        }
                    }
                }
            }
        };

        // Phase B: P2P worker attached — flush buffered inputs and run full-duplex loop.
        {
            let mut st = ctx.stats.lock().expect("stats poisoned");
            st.direct_path = Some(attached.path());
        }
        if !attached.attempt_id().is_empty() {
            current_attempt_id = attached.attempt_id().to_owned();
        }
        let (mut p2p_send, mut p2p_recv) = attached.split();

        let mut send_failed = false;
        for (data, meta) in &replay.chunks {
            if p2p_send
                .send_input(data.clone(), meta, &ctx.cancel)
                .await
                .is_err()
            {
                send_failed = true;
                break;
            }
            let mut st = ctx.stats.lock().expect("stats poisoned");
            st.p2p_bytes_in = st.p2p_bytes_in.saturating_add(data.len() as u64);
        }
        if !send_failed && input_finished && p2p_send.send_input_end(&ctx.cancel).await.is_err() {
            send_failed = true;
        }
        if send_failed {
            p2p_send.reset_abort();
            p2p_recv.stop_abort();
            if has_exposed_output {
                emit_output_interrupted(
                    &ctx.events_tx,
                    &current_job_id,
                    &current_attempt_id,
                    last_seq + 1,
                    "P2P peer stream dropped while sending input after output started",
                )
                .await;
                return;
            }
            continue;
        }

        let mut p2p_input_closed = input_finished || input_channel_closed;
        let mut p2p_done = false;
        let mut pending_finished: Option<v2::ExecutionEvent> = None;
        let mut retry_outer = false;

        while !p2p_done {
            tokio::select! {
                _ = ctx.cancel.cancelled() => {
                    p2p_send.send_cancel("caller cancelled").await;
                    p2p_recv.stop_abort();
                    return;
                }
                cmd = ctx.input_rx.recv(), if !p2p_input_closed => {
                    match cmd {
                        Some(DirectStreamCmd::Input { data, metadata }) => {
                            if !has_exposed_output {
                                replay.push(&data, &metadata);
                            }
                            let len = data.len() as u64;
                            if p2p_send.send_input(data, &metadata, &ctx.cancel).await.is_err() {
                                p2p_input_closed = true;
                            } else {
                                let mut st = ctx.stats.lock().expect("stats poisoned");
                                st.p2p_bytes_in = st.p2p_bytes_in.saturating_add(len);
                            }
                        }
                        Some(DirectStreamCmd::FinishInput) => {
                            input_finished = true;
                            p2p_input_closed = true;
                            let _ = p2p_send.send_input_end(&ctx.cancel).await;
                        }
                        None => {
                            input_channel_closed = true;
                            p2p_input_closed = true;
                        }
                    }
                }
                frame_res = p2p_recv.recv_frame(&ctx.cancel) => {
                    match frame_res {
                        Ok(Some(DirectStreamFrame::Output { data, metadata, progress })) => {
                            let len = data.len() as u64;
                            {
                                let mut st = ctx.stats.lock().expect("stats poisoned");
                                st.p2p_bytes_out = st.p2p_bytes_out.saturating_add(len);
                            }
                            if !progress && !has_exposed_output {
                                has_exposed_output = true;
                                ctx.rendezvous_guard.mark_output_exposed();
                                replay.clear();
                            }
                            last_seq = last_seq.saturating_add(1);
                            let out_ev = v2::ExecutionEvent {
                                job_id: current_job_id.clone(),
                                sequence: last_seq,
                                attempt_id: current_attempt_id.clone(),
                                at_ms: 0,
                                event: Some(v2::execution_event::Event::Output(v2::Output {
                                    data,
                                    metadata,
                                    progress,
                                })),
                            };
                            if ctx.events_tx.send(Ok(out_ev)).await.is_err() {
                                p2p_send.send_cancel("caller closed stream").await;
                                p2p_recv.stop_abort();
                                return;
                            }
                        }
                        Ok(Some(DirectStreamFrame::Done { bytes_in, bytes_out })) => {
                            {
                                let mut st = ctx.stats.lock().expect("stats poisoned");
                                st.p2p_bytes_in = st.p2p_bytes_in.max(bytes_in);
                                st.p2p_bytes_out = st.p2p_bytes_out.max(bytes_out);
                            }
                            let _ = p2p_send.send_ack_done(&ctx.cancel).await;
                            p2p_done = true;
                        }
                        Ok(Some(DirectStreamFrame::Error { code, message, retryable })) => {
                            p2p_send.reset_abort();
                            p2p_recv.stop_abort();
                            if !has_exposed_output && retryable {
                                retry_outer = true;
                                break;
                            }
                            if has_exposed_output {
                                emit_output_interrupted(
                                    &ctx.events_tx,
                                    &current_job_id,
                                    &current_attempt_id,
                                    last_seq + 1,
                                    &format!("worker failed after streaming started ({code}): {message}"),
                                )
                                .await;
                                return;
                            }
                            // Non-retryable pre-output error: drain control-plane Finished.
                            p2p_done = true;
                        }
                        Ok(None) | Err(_) => {
                            p2p_send.reset_abort();
                            p2p_recv.stop_abort();
                            if has_exposed_output {
                                emit_output_interrupted(
                                    &ctx.events_tx,
                                    &current_job_id,
                                    &current_attempt_id,
                                    last_seq + 1,
                                    "P2P worker disconnected before StreamDone after output was exposed",
                                )
                                .await;
                                return;
                            }
                            // Pre-output drop: return to Phase A so retry attempt can attach or control plane reports Finished.
                            retry_outer = true;
                            break;
                        }
                    }
                }
                ev_res = ctx.control.events.message(), if pending_finished.is_none() => {
                    match ev_res {
                        Ok(Some(ev)) => {
                            if !ev.job_id.is_empty() {
                                current_job_id = ev.job_id.clone();
                            }
                            if !ev.attempt_id.is_empty() {
                                current_attempt_id = ev.attempt_id.clone();
                            }
                            last_seq = last_seq.max(ev.sequence);
                            if matches!(ev.event, Some(v2::execution_event::Event::Finished(_))) {
                                // Hold Finished until P2P stream finishes draining trailing output frames!
                                pending_finished = Some(ev);
                            } else if ctx.events_tx.send(Ok(ev)).await.is_err() {
                                p2p_send.send_cancel("caller closed stream").await;
                                p2p_recv.stop_abort();
                                return;
                            }
                        }
                        Ok(None) => {
                            if has_exposed_output {
                                emit_output_interrupted(
                                    &ctx.events_tx,
                                    &current_job_id,
                                    &current_attempt_id,
                                    last_seq + 1,
                                    "control plane stream closed before P2P completion",
                                )
                                .await;
                                return;
                            }
                            p2p_done = true;
                        }
                        Err(status) => {
                            let _ = ctx.events_tx.send(Err(status)).await;
                            return;
                        }
                    }
                }
            }
        }

        if retry_outer {
            if let Some(ev) = pending_finished.take() {
                resolve_and_clean_finished(&ctx.endpoint, &ctx.cancel, &ctx.events_tx, ev).await;
                return;
            }
            continue;
        }

        ctx.rendezvous_guard.revoke_now();

        if let Some(ev) = pending_finished.take() {
            resolve_and_clean_finished(&ctx.endpoint, &ctx.cancel, &ctx.events_tx, ev).await;
            return;
        }

        // Wait for the control plane's terminal Finished event (which carries the committed receipt).
        loop {
            tokio::select! {
                _ = ctx.cancel.cancelled() => return,
                ev_res = ctx.control.events.message() => match ev_res {
                    Ok(Some(ev)) => {
                        if matches!(ev.event, Some(v2::execution_event::Event::Finished(_))) {
                            resolve_and_clean_finished(
                                &ctx.endpoint,
                                &ctx.cancel,
                                &ctx.events_tx,
                                ev,
                            )
                            .await;
                            return;
                        }
                        if ctx.events_tx.send(Ok(ev)).await.is_err() {
                            return;
                        }
                    }
                    Ok(None) => return,
                    Err(status) => {
                        let _ = ctx.events_tx.send(Err(status)).await;
                        return;
                    }
                }
            }
        }
    }
}

fn strip_direct_stream_spec(spec: &mut v2::JobSpec) {
    spec.metadata.remove(crate::DIRECT_CAPABILITY_KEY);
    spec.metadata.remove(crate::DIRECT_STREAM_CAPABILITY_KEY);
    spec.metadata.remove(crate::DIRECT_STREAM_URI_METADATA_KEY);
    if let Some(demand) = spec.demand.as_mut() {
        demand
            .required_attributes
            .remove(crate::DIRECT_CAPABILITY_KEY);
        demand
            .required_attributes
            .remove(crate::DIRECT_STREAM_CAPABILITY_KEY);
    }
}

async fn resolve_and_clean_finished(
    endpoint: &DirectEndpoint,
    cancel: &DirectCancel,
    events_tx: &mpsc::Sender<Result<v2::ExecutionEvent, Status>>,
    mut ev: v2::ExecutionEvent,
) {
    if let Some(v2::execution_event::Event::Finished(ref mut fin)) = ev.event
        && fin.state == v2::JobState::Succeeded as i32
    {
        // Strip synthetic 0-byte P2P stream receipt objects so caller sees clean outputs.
        fin.outputs.retain(|obj| {
            let is_receipt = obj
                .metadata
                .get(crate::DIRECT_STREAM_RECEIPT_METADATA_KEY)
                .is_some_and(|v| v == crate::DIRECT_CAPABILITY_VALUE);
            let is_empty_inline =
                matches!(&obj.body, Some(v2::object::Body::Inline(b)) if b.is_empty());
            !(is_receipt && is_empty_inline)
        });
        for obj in &mut fin.outputs {
            let uri = match &obj.body {
                Some(v2::object::Body::Uri(u)) if crate::is_direct_uri(u) => u.clone(),
                _ => continue,
            };
            match endpoint.fetch_object(&uri, &obj.metadata, cancel).await {
                Ok((bytes, _report)) => {
                    obj.body = Some(v2::object::Body::Inline(bytes));
                }
                Err(err) => {
                    let _ = events_tx.send(Err(err.into_status())).await;
                    return;
                }
            }
        }
    }
    let _ = events_tx.send(Ok(ev)).await;
}

async fn emit_output_interrupted(
    events_tx: &mpsc::Sender<Result<v2::ExecutionEvent, Status>>,
    job_id: &str,
    attempt_id: &str,
    sequence: u64,
    message: &str,
) {
    let ev = v2::ExecutionEvent {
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
    };
    let _ = events_tx.send(Ok(ev)).await;
}

async fn run_relay_fallback(
    client: &mut ExecutionClient,
    spec: v2::JobSpec,
    replayed_chunks: &[(Bytes, HashMap<String, String>)],
    input_finished: bool,
    input_rx: &mut mpsc::Receiver<DirectStreamCmd>,
    events_tx: &mpsc::Sender<Result<v2::ExecutionEvent, Status>>,
    cancel: &DirectCancel,
) {
    let mut inv = match client.invoke_stream(spec).await {
        Ok(inv) => inv,
        Err(status) => {
            let _ = events_tx.send(Err(status)).await;
            return;
        }
    };
    for (data, meta) in replayed_chunks {
        let req = v2::InvokeRequest {
            msg: Some(v2::invoke_request::Msg::Input(v2::InputChunk {
                data: data.clone(),
                metadata: meta.clone(),
            })),
        };
        if inv.input.send(req).await.is_err() {
            break;
        }
    }
    if input_finished {
        let _ = inv
            .input
            .send(v2::InvokeRequest {
                msg: Some(v2::invoke_request::Msg::InputEnd(v2::InputEnd {})),
            })
            .await;
    }
    let mut rx_closed = input_finished;
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return,
            cmd = input_rx.recv(), if !rx_closed => {
                match cmd {
                    Some(DirectStreamCmd::Input { data, metadata }) => {
                        let req = v2::InvokeRequest {
                            msg: Some(v2::invoke_request::Msg::Input(v2::InputChunk {
                                data,
                                metadata,
                            })),
                        };
                        if inv.input.send(req).await.is_err() {
                            rx_closed = true;
                        }
                    }
                    Some(DirectStreamCmd::FinishInput) => {
                        rx_closed = true;
                        let _ = inv
                            .input
                            .send(v2::InvokeRequest {
                                msg: Some(v2::invoke_request::Msg::InputEnd(v2::InputEnd {})),
                            })
                            .await;
                    }
                    None => {
                        rx_closed = true;
                    }
                }
            }
            ev_res = inv.events.message() => match ev_res {
                Ok(Some(ev)) => {
                    let is_terminal = matches!(ev.event, Some(v2::execution_event::Event::Finished(_)));
                    if events_tx.send(Ok(ev)).await.is_err() || is_terminal {
                        return;
                    }
                }
                Ok(None) => return,
                Err(status) => {
                    let _ = events_tx.send(Err(status)).await;
                    return;
                }
            }
        }
    }
}
