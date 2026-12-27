//! gRPC adapter for workers: one control `Session` per worker and one data
//! `Attempt` stream per lease. State transitions belong to the runtime.

#![allow(clippy::result_large_err)]

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use anyserve_proto::v2::{self as pb, worker_client::WorkerClient, worker_server::Worker};
use bytes::{Bytes, BytesMut};
use futures::{Stream, StreamExt};
use pin_project_lite::pin_project;
use tokio::sync::{mpsc, oneshot};
use tonic::transport::Channel;
use tonic::{Request, Response, Status, Streaming};

use crate::auth::{AuthPolicy, Principal, Role, namespace_from_grpc_metadata};
use crate::error::{ErrorKind, RuntimeError};
use crate::grpc_forward::{self, ChannelPool, InboundForwardStream};
use crate::router::RuntimeRouter;
use crate::runtime::Runtime;
use crate::runtime::api::{ErrorInfo, Limits, Metadata, Object, codes, metadata_bytes};
use crate::runtime::events::{ByteBudget, InputStatus, Permit, budgeted_bytes, budgeted_copy};
use crate::runtime::state::FinishStatus;
use crate::runtime::worker::{
    AttemptLink, AttemptOutcome, BatchFrameOutcome, FinishAttemptStep, InputPlan, PendingFrame,
    WorkerOpenError,
};

type ResponseStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;
type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

pin_project! {
    #[project = AttemptResponseProj]
    enum AttemptResponseInner {
        Channel { first: Option<pb::AttemptDown>, rx: mpsc::Receiver<Result<pb::AttemptDown, Status>> },
        Once { item: Option<pb::AttemptDown> },
        Forwarded { #[pin] stream: Streaming<pb::AttemptDown> },
        Inline { stream: Box<InlineAttemptStream> },
    }
}

pin_project! {
    pub struct AttemptResponseStream {
        #[pin]
        inner: AttemptResponseInner,
    }
}

impl Stream for AttemptResponseStream {
    type Item = Result<pb::AttemptDown, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.project().inner.project() {
            AttemptResponseProj::Channel { first, rx } => first
                .take()
                .map_or_else(|| rx.poll_recv(cx), |msg| Poll::Ready(Some(Ok(msg)))),
            AttemptResponseProj::Once { item } => Poll::Ready(item.take().map(Ok)),
            AttemptResponseProj::Forwarded { stream } => stream.poll_next(cx),
            AttemptResponseProj::Inline { stream } => Pin::new(&mut **stream).poll_next(cx),
        }
    }
}

pub(crate) async fn next_message_with_timeout<T>(
    stream: &mut Streaming<T>,
    timeout: Duration,
) -> Result<Result<Option<T>, Status>, tokio::time::error::Elapsed> {
    let immediate = std::future::poll_fn(|cx| {
        Poll::Ready(match Pin::new(&mut *stream).poll_next(cx) {
            Poll::Ready(item) => Some(item.transpose()),
            Poll::Pending => None,
        })
    })
    .await;
    match immediate {
        Some(res) => Ok(res),
        None => tokio::time::timeout(timeout, stream.message()).await,
    }
}

pub struct WorkerGrpcService {
    router: RuntimeRouter,
    default_auth: AuthPolicy,
    channels: ChannelPool,
}

impl WorkerGrpcService {
    pub fn new(runtime: Runtime) -> Self {
        Self::from_router(RuntimeRouter::single(runtime))
    }

    pub fn from_router(router: RuntimeRouter) -> Self {
        Self {
            router,
            default_auth: AuthPolicy::default(),
            channels: ChannelPool::default(),
        }
    }

    pub fn server(runtime: Runtime) -> pb::worker_server::WorkerServer<Self> {
        Self::server_from_router(RuntimeRouter::single(runtime))
    }

    pub fn server_from_router(router: RuntimeRouter) -> pb::worker_server::WorkerServer<Self> {
        pb::worker_server::WorkerServer::new(Self::from_router(router))
            .max_decoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
            .max_encoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
    }

    async fn forward_if_standby<Req, Resp, F, Fut>(
        &self,
        runtime: &Runtime,
        request: Request<Streaming<Req>>,
        missing_msg: &'static str,
        rpc: F,
    ) -> Result<Result<Response<Streaming<Resp>>, Request<Streaming<Req>>>, Status>
    where
        Req: Send + 'static,
        Resp: Send + 'static,
        F: FnOnce(WorkerClient<Channel>, Request<InboundForwardStream<Req>>) -> Fut,
        Fut: Future<Output = Result<Response<Streaming<Resp>>, Status>>,
    {
        if runtime.is_leader_active() {
            return Ok(Err(request));
        }
        let has_hop = grpc_forward::has_forward_hop(request.metadata());
        let Some((endpoint, channel)) =
            grpc_forward::standby_leader_channel(&self.channels, runtime, has_hop).await?
        else {
            return Ok(Err(request));
        };
        let forwarded = grpc_forward::forward_stream_with_first(
            request,
            runtime.config().heartbeat_timeout,
            missing_msg,
        )
        .await?;
        let response = self.channels.finish(
            &endpoint,
            rpc(grpc_forward::worker_client(channel), forwarded).await,
        )?;
        Ok(Ok(response))
    }
}

pub(crate) fn down(msg: pb::attempt_down::Msg) -> pb::AttemptDown {
    pb::AttemptDown { msg: Some(msg) }
}

pub(crate) fn finished(
    status: pb::attempt_finished::Status,
    reason: impl Into<String>,
) -> pb::AttemptDown {
    down(pb::attempt_down::Msg::Finished(pb::AttemptFinished {
        status: status as i32,
        reason: reason.into(),
    }))
}

pub(crate) fn finish_to_proto(status: FinishStatus) -> pb::AttemptDown {
    match status {
        FinishStatus::Committed => finished(pb::attempt_finished::Status::Committed, ""),
        FinishStatus::Fenced(r) => finished(pb::attempt_finished::Status::Fenced, r),
        FinishStatus::Rejected(r) => finished(pb::attempt_finished::Status::Rejected, r),
    }
}

fn worker_principal<T>(request: &Request<T>) -> Result<Principal, Status> {
    if let Some(principal) = request.extensions().get::<Principal>() {
        if principal.role == Role::Client {
            return Err(Status::permission_denied(
                "client credentials cannot open worker streams",
            ));
        }
        return Ok(principal.clone());
    }
    Ok(Principal {
        namespace: namespace_from_grpc_metadata(request.metadata())?.into_owned(),
        role: Role::Worker,
        is_operator: false,
        ..Principal::default()
    })
}

#[tonic::async_trait]
impl Worker for WorkerGrpcService {
    type SessionStream = ResponseStream<pb::ServerMessage>;
    type AttemptStream = AttemptResponseStream;

    async fn session(
        &self,
        request: Request<Streaming<pb::WorkerMessage>>,
    ) -> Result<Response<Self::SessionStream>, Status> {
        let principal = worker_principal(&request)?;
        let runtime = self.router.runtime_for_namespace(&principal.namespace);
        let request = match self
            .forward_if_standby(
                &runtime,
                request,
                "no Hello received",
                |mut c, r| async move { c.session(r).await },
            )
            .await?
        {
            Ok(resp) => return Ok(Response::new(Box::pin(resp.into_inner()))),
            Err(req) => req,
        };
        let auth = request.extensions().get::<Arc<AuthPolicy>>().cloned();
        let mut inbound = request.into_inner();
        let timeout = runtime.config().heartbeat_timeout;
        let hello = match next_message_with_timeout(&mut inbound, timeout).await {
            Ok(Ok(Some(pb::WorkerMessage {
                msg: Some(pb::worker_message::Msg::Hello(hello)),
            }))) => hello,
            Ok(Ok(_)) => return Err(Status::invalid_argument("a session must start with Hello")),
            Ok(Err(status)) => return Err(status),
            Err(_) => return Err(Status::deadline_exceeded("no Hello received")),
        };
        let handle = runtime.open_session_for(
            hello,
            principal,
            auth.as_deref().unwrap_or(&self.default_auth),
        )?;
        let (session_id, connection) = (handle.session_id.clone(), handle.connection);
        let (closed_tx, mut closed_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let mut last_activity = tokio::time::Instant::now();
            let hb_sleep = tokio::time::sleep_until(last_activity + timeout);
            tokio::pin!(hb_sleep);
            let mut batch = Vec::with_capacity(16);
            loop {
                tokio::select! {
                    _ = &mut closed_rx => break,
                    _ = &mut hb_sleep => {
                        let now = tokio::time::Instant::now();
                        let remaining = timeout.saturating_sub(now.saturating_duration_since(last_activity));
                        if remaining.is_zero() {
                            tracing::warn!(session_id, "worker session missed its heartbeat timeout");
                            break;
                        }
                        hb_sleep.as_mut().reset(now + remaining);
                    }
                    next = inbound.message() => match next {
                        Ok(Some(pb::WorkerMessage { msg: Some(msg) })) => {
                            last_activity = tokio::time::Instant::now();
                            batch.push(msg);
                            let closed = std::future::poll_fn(|cx| {
                                let mut stream = Pin::new(&mut inbound);
                                for _ in 0..15 {
                                    match stream.as_mut().poll_next(cx) {
                                        Poll::Ready(Some(Ok(pb::WorkerMessage { msg: Some(m) }))) => batch.push(m),
                                        Poll::Ready(Some(Ok(_))) => {}
                                        Poll::Ready(Some(Err(_)) | None) => return Poll::Ready(true),
                                        Poll::Pending => break,
                                    }
                                }
                                Poll::Ready(false)
                            })
                            .await;
                            for error in runtime.session_messages_batch(&session_id, connection, &mut batch) {
                                if error.kind == ErrorKind::StaleLease {
                                    tracing::debug!(session_id, error = %error, "ignored worker message");
                                } else {
                                    tracing::warn!(session_id, error = %error, "invalid worker message");
                                }
                            }
                            if closed { break; }
                        }
                        Ok(Some(_)) => {}
                        Ok(None) | Err(_) => break,
                    }
                }
            }
            runtime.session_closed(&session_id, connection);
        });
        let mut messages = handle.messages;
        let stream: Self::SessionStream = Box::pin(async_stream::stream! {
            let _closed = closed_tx;
            while let Some(msg) = messages.recv().await {
                yield Ok(msg);
            }
        });
        Ok(Response::new(stream))
    }

    async fn attempt(
        &self,
        request: Request<Streaming<pb::AttemptUp>>,
    ) -> Result<Response<Self::AttemptStream>, Status> {
        let principal = worker_principal(&request)?;
        let runtime = self.router.runtime_for_namespace(&principal.namespace);
        let request = match self
            .forward_if_standby(
                &runtime,
                request,
                "no Open received",
                |mut c, r| async move { c.attempt(r).await },
            )
            .await?
        {
            Ok(resp) => {
                return Ok(Response::new(AttemptResponseStream {
                    inner: AttemptResponseInner::Forwarded {
                        stream: resp.into_inner(),
                    },
                }));
            }
            Err(req) => req,
        };
        let auth = request.extensions().get::<Arc<AuthPolicy>>().cloned();
        let mut inbound = request.into_inner();
        let timeout = runtime.config().heartbeat_timeout;
        let open = match next_message_with_timeout(&mut inbound, timeout).await {
            Ok(Ok(Some(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Open(open)),
            }))) => open,
            Ok(Ok(_)) => {
                return Err(Status::invalid_argument(
                    "an attempt stream must start with Open",
                ));
            }
            Ok(Err(status)) => return Err(status),
            Err(_) => return Err(Status::deadline_exceeded("no Open received")),
        };
        let (link, resume_from) = match runtime
            .open_attempt_for(
                &principal,
                auth.as_deref().unwrap_or(&self.default_auth),
                &open,
            )
            .await
        {
            Ok(opened) => opened,
            Err(WorkerOpenError::Runtime(error)) if error.kind == ErrorKind::StaleLease => {
                spawn_drain_if_open(inbound, timeout);
                return Ok(Response::new(AttemptResponseStream {
                    inner: AttemptResponseInner::Once {
                        item: Some(finished(
                            pb::attempt_finished::Status::Fenced,
                            error.message(),
                        )),
                    },
                }));
            }
            Err(error) => {
                spawn_drain_if_open(inbound, timeout);
                return Err(error.into());
            }
        };
        let opened = pb::AttemptOpened {
            resume_from_sequence: resume_from,
            terminal_replay: matches!(link, AttemptLink::Replay { .. }),
        };
        let limits = runtime.config().limits;
        match link {
            AttemptLink::Live {
                lease_id,
                resume_from,
                ephemeral,
                inputs: Some(plan),
                stream,
            } => {
                let (tx, rx) = mpsc::channel::<Result<pb::AttemptDown, Status>>(16);
                tokio::spawn(send_inputs(
                    plan,
                    tx.clone(),
                    limits.max_chunk_bytes as usize,
                ));
                let link = AttemptLink::Live {
                    lease_id,
                    resume_from,
                    ephemeral,
                    inputs: None,
                    stream,
                };
                tokio::spawn(receive_uploads(
                    runtime, link, inbound, tx, limits, timeout, true,
                ));
                Ok(Response::new(AttemptResponseStream {
                    inner: AttemptResponseInner::Channel {
                        first: Some(down(pb::attempt_down::Msg::Opened(opened))),
                        rx,
                    },
                }))
            }
            link => Ok(Response::new(AttemptResponseStream {
                inner: AttemptResponseInner::Inline {
                    stream: Box::new(InlineAttemptStream::new(
                        opened, runtime, link, inbound, limits, timeout,
                    )),
                },
            })),
        }
    }
}

fn poll_drain_ready_sync<S: Stream<Item = Result<pb::AttemptUp, Status>> + Unpin>(
    inbound: &mut S,
) -> bool {
    let mut cx = Context::from_waker(std::task::Waker::noop());
    loop {
        match Pin::new(&mut *inbound).poll_next(&mut cx) {
            Poll::Ready(Some(Ok(_))) => continue,
            Poll::Ready(Some(Err(_)) | None) => return true,
            Poll::Pending => return false,
        }
    }
}

fn spawn_drain_if_open<S: Stream<Item = Result<pb::AttemptUp, Status>> + Unpin + Send + 'static>(
    mut inbound: S,
    limit: Duration,
) {
    if !poll_drain_ready_sync(&mut inbound) {
        tokio::spawn(drain(inbound, limit));
    }
}

async fn drain<S: Stream<Item = Result<pb::AttemptUp, Status>> + Unpin>(
    mut inbound: S,
    limit: Duration,
) {
    if poll_drain_ready_sync(&mut inbound) {
        return;
    }
    let _ = tokio::time::timeout(limit, async {
        while let Some(Ok(_)) = inbound.next().await {}
    })
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn send_object_pieces(
    tx: &mpsc::Sender<Result<pb::AttemptDown, Status>>,
    sequence: &mut u64,
    chunk: usize,
    data: &Bytes,
    index: Option<u32>,
    uri: &str,
    metadata: &Metadata,
    parameter: bool,
) -> bool {
    let mut offset = 0;
    loop {
        let end = (offset + chunk).min(data.len());
        *sequence += 1;
        let msg = down(pb::attempt_down::Msg::Input(pb::InputData {
            sequence: *sequence,
            data: data.slice(offset..end),
            last: false,
            metadata: if offset == 0 {
                crate::runtime::machine::to_proto_map(metadata)
            } else {
                Default::default()
            },
            object_index: index,
            uri: uri.to_string(),
            parameter_chunk: parameter,
            object_end: end >= data.len(),
        }));
        if tx.send(Ok(msg)).await.is_err() {
            return false;
        }
        offset = end;
        if offset >= data.len() {
            return true;
        }
    }
}

pub(crate) async fn send_inputs(
    plan: InputPlan,
    tx: mpsc::Sender<Result<pb::AttemptDown, Status>>,
    chunk: usize,
) {
    let chunk = chunk.max(1);
    let mut sequence = 0u64;
    let empty = Bytes::new();
    for (index, object) in plan.objects.iter().enumerate() {
        let (data, uri, metadata) = match object {
            Object::Uri { uri, metadata } => (&empty, uri.as_str(), metadata),
            Object::Inline { data, metadata } => (data, "", metadata),
        };
        if !send_object_pieces(
            &tx,
            &mut sequence,
            chunk,
            data,
            Some(index as u32),
            uri,
            metadata,
            false,
        )
        .await
        {
            return;
        }
    }
    if !plan.params.is_empty()
        && !send_object_pieces(
            &tx,
            &mut sequence,
            chunk,
            &plan.params,
            None,
            "",
            &Metadata::new(),
            true,
        )
        .await
    {
        return;
    }
    if let Some(log) = plan.streaming {
        let mut next_index = plan.objects.len() as u32;
        let mut changes = log.subscribe();
        let mut cursor = 0;
        loop {
            changes.borrow_and_update();
            let (chunks, status) = log.read_from(cursor);
            cursor += chunks.len();
            for (data, metadata) in chunks {
                if !send_object_pieces(
                    &tx,
                    &mut sequence,
                    chunk,
                    &data,
                    Some(next_index),
                    "",
                    &metadata,
                    false,
                )
                .await
                {
                    return;
                }
                next_index += 1;
            }
            match status {
                InputStatus::Finished => break,
                InputStatus::Aborted => return,
                InputStatus::Open => {
                    if changes.changed().await.is_err() {
                        return;
                    }
                }
            }
        }
    }
    sequence += 1;
    let _ = tx
        .send(Ok(down(pb::attempt_down::Msg::Input(pb::InputData {
            sequence,
            last: true,
            ..Default::default()
        }))))
        .await;
}

const OBJECT_OVERHEAD: u64 = 64;

struct PendingObject {
    index: u32,
    buffer: BytesMut,
    metadata: Metadata,
    uri: Option<String>,
    permit: Permit,
}

struct ResultAssembler {
    limits: Limits,
    budget: Arc<ByteBudget>,
    reclaim: Runtime,
    objects: Vec<Object>,
    current: Option<PendingObject>,
    next_index: u32,
    total: u64,
    too_large: bool,
}

impl ResultAssembler {
    fn new(limits: Limits, budget: Arc<ByteBudget>, reclaim: Runtime) -> Self {
        Self {
            limits,
            budget,
            reclaim,
            objects: Vec::new(),
            current: None,
            next_index: 0,
            total: 0,
            too_large: false,
        }
    }

    fn overflow(&mut self) {
        self.too_large = true;
        self.objects.clear();
        self.current = None;
    }

    fn reserve_bytes(&self, permit: &mut Permit, len: usize) -> Result<(), Status> {
        if !permit.grow(len) && {
            self.reclaim.reclaim_results(len);
            !permit.grow(len)
        } {
            return Err(Status::resource_exhausted(
                "result buffers are at capacity; retry the completion later",
            ));
        }
        Ok(())
    }

    fn push(&mut self, chunk: pb::ResultChunk) -> Result<(), Status> {
        let expected = self.current.as_ref().map_or(self.next_index, |c| c.index);
        if chunk.index != expected {
            return Err(Status::invalid_argument(format!(
                "result chunk for object {} while object {expected} is expected",
                chunk.index
            )));
        }
        if !chunk.uri.is_empty() && !chunk.data.is_empty() {
            return Err(Status::invalid_argument("a URI result carries no data"));
        }
        if self.current.is_none() {
            let metadata: Metadata = chunk.metadata.into_iter().collect();
            let meta_bytes = metadata_bytes(&metadata) as u64;
            self.total = self
                .total
                .saturating_add(OBJECT_OVERHEAD)
                .saturating_add(meta_bytes)
                .saturating_add(chunk.uri.len() as u64);
            if self.next_index >= self.limits.max_objects
                || meta_bytes > self.limits.max_metadata_bytes as u64
            {
                self.overflow();
            }
            if chunk.last {
                self.total = self.total.saturating_add(chunk.data.len() as u64);
                if self.total > self.limits.max_inline_total_bytes
                    || chunk.data.len() as u64 > self.limits.max_inline_object_bytes
                {
                    self.overflow();
                }
                if !self.too_large {
                    if !chunk.uri.is_empty() {
                        self.objects.push(Object::Uri {
                            uri: chunk.uri,
                            metadata,
                        });
                    } else {
                        let mut permit = Permit::new(Arc::clone(&self.budget));
                        self.reserve_bytes(&mut permit, chunk.data.len())?;
                        let data = if chunk.data.len() >= 4096 {
                            budgeted_bytes(chunk.data, permit)
                        } else {
                            budgeted_copy(&chunk.data, permit)
                        };
                        self.objects.push(Object::Inline { data, metadata });
                    }
                }
                self.next_index = chunk.index + 1;
                return Ok(());
            }
            if !self.too_large {
                self.current = Some(PendingObject {
                    index: chunk.index,
                    buffer: BytesMut::new(),
                    metadata,
                    uri: (!chunk.uri.is_empty()).then_some(chunk.uri),
                    permit: Permit::new(Arc::clone(&self.budget)),
                });
            }
        }
        self.total = self.total.saturating_add(chunk.data.len() as u64);
        if self.total > self.limits.max_inline_total_bytes {
            self.overflow();
        }
        if let Some(current) = self.current.as_mut() {
            if current.buffer.len() as u64 + chunk.data.len() as u64
                > self.limits.max_inline_object_bytes
            {
                self.overflow();
            } else {
                let mut permit =
                    std::mem::replace(&mut current.permit, Permit::new(Arc::clone(&self.budget)));
                let res = self.reserve_bytes(&mut permit, chunk.data.len());
                if let Some(current) = self.current.as_mut() {
                    current.permit = permit;
                    res?;
                    current.buffer.extend_from_slice(&chunk.data);
                } else {
                    res?;
                }
            }
        }
        if chunk.last {
            self.next_index = chunk.index + 1;
            if let Some(current) = self.current.take() {
                self.objects.push(match current.uri {
                    Some(uri) => Object::Uri {
                        uri,
                        metadata: current.metadata,
                    },
                    None => Object::Inline {
                        data: budgeted_bytes(current.buffer.freeze(), current.permit),
                        metadata: current.metadata,
                    },
                });
            }
        }
        Ok(())
    }

    fn finish(
        self,
        finish: pb::Finish,
    ) -> Result<(AttemptOutcome, Vec<Object>, Option<u64>), Status> {
        if self.current.is_some() {
            return Err(Status::invalid_argument(
                "Finish arrived before the last result chunk",
            ));
        }
        let outcome = match finish.outcome {
            Some(pb::finish::Outcome::Succeeded(_)) => AttemptOutcome::Succeeded,
            Some(pb::finish::Outcome::Failed(e)) => {
                AttemptOutcome::Failed(ErrorInfo::bounded(e.code, e.message, e.retryable))
            }
            Some(pb::finish::Outcome::Cancelled(_)) => AttemptOutcome::Cancelled,
            None => return Err(Status::invalid_argument("Finish requires an outcome")),
        };
        if self.too_large && matches!(outcome, AttemptOutcome::Succeeded) {
            return Ok((
                AttemptOutcome::Failed(ErrorInfo::new(
                    codes::OUTPUT_TOO_LARGE,
                    format!(
                        "result exceeds the inline budget ({} objects, {} bytes per object, {} in total)",
                        self.limits.max_objects,
                        self.limits.max_inline_object_bytes,
                        self.limits.max_inline_total_bytes
                    ),
                    false,
                )),
                Vec::new(),
                finish.handler_duration_ms,
            ));
        }
        Ok((outcome, self.objects, finish.handler_duration_ms))
    }
}

const ACK_FRAME_THRESHOLD: usize = 32;
const FRAME_BATCH_LIMIT: usize = 16;

struct AckState {
    last_frame: u64,
    pending: bool,
    unacked_bytes: usize,
    unacked_frames: usize,
    byte_threshold: usize,
}

impl AckState {
    fn new(last_frame: u64, window_bytes: u32) -> Self {
        Self {
            last_frame,
            pending: false,
            unacked_bytes: 0,
            unacked_frames: 0,
            byte_threshold: (window_bytes as usize / 4).max(1),
        }
    }

    fn record_frames(&mut self, last_sequence: u64, count: usize, bytes: usize) {
        if count > 0 {
            self.last_frame = last_sequence;
            self.pending = true;
            self.unacked_bytes = self.unacked_bytes.saturating_add(bytes);
            self.unacked_frames += count;
        }
    }

    fn record_result(&mut self, bytes: usize) {
        self.pending = true;
        self.unacked_bytes = self.unacked_bytes.saturating_add(bytes);
        self.unacked_frames += 1;
    }

    fn would_reach_threshold(&self, extra_frames: usize, extra_bytes: usize) -> bool {
        self.unacked_frames.saturating_add(extra_frames) >= ACK_FRAME_THRESHOLD
            || self.unacked_bytes.saturating_add(extra_bytes) >= self.byte_threshold
    }

    fn threshold_reached(&self) -> bool {
        self.pending
            && (self.unacked_bytes >= self.byte_threshold
                || self.unacked_frames >= ACK_FRAME_THRESHOLD)
    }

    fn take_ack(&mut self, result_bytes: u64) -> Option<pb::AttemptDown> {
        if !self.pending {
            return None;
        }
        self.pending = false;
        self.unacked_bytes = 0;
        self.unacked_frames = 0;
        Some(down(pb::attempt_down::Msg::Ack(pb::Ack {
            up_to_sequence: self.last_frame,
            result_bytes,
        })))
    }
}

enum InlinePhase {
    EmitOpened(pb::AttemptOpened),
    Reading,
    PushingFrame {
        charged: usize,
        fut: BoxFuture<Result<u64, RuntimeError>>,
    },
    WaitingCommit(oneshot::Receiver<Result<FinishStatus, RuntimeError>>),
    CheckingDisk(BoxFuture<Result<FinishStatus, RuntimeError>>),
    Done,
}

struct InlineAttemptStream<S = Streaming<pb::AttemptUp>> {
    phase: InlinePhase,
    results: Option<ResultAssembler>,
    inbound: Option<S>,
    pending_frames: VecDeque<PendingFrame>,
    pending_msg: Option<pb::attempt_up::Msg>,
    link: AttemptLink,
    runtime: Runtime,
    acks: AckState,
    idle: Duration,
}

impl<S> InlineAttemptStream<S>
where
    S: Stream<Item = Result<pb::AttemptUp, Status>> + Unpin + Send + 'static,
{
    fn new(
        opened: pb::AttemptOpened,
        runtime: Runtime,
        link: AttemptLink,
        inbound: S,
        limits: Limits,
        idle: Duration,
    ) -> Self {
        let initial_frame = match &link {
            AttemptLink::Live { resume_from, .. } => *resume_from,
            AttemptLink::Replay { .. } => 0,
        };
        let results = ResultAssembler::new(limits, runtime.result_budget(), runtime.clone());
        Self {
            phase: InlinePhase::EmitOpened(opened),
            results: Some(results),
            inbound: Some(inbound),
            pending_frames: VecDeque::new(),
            pending_msg: None,
            link,
            runtime,
            acks: AckState::new(initial_frame, limits.attempt_window_bytes),
            idle,
        }
    }

    fn maybe_ack(&mut self, force: bool) -> Option<Poll<Option<Result<pb::AttemptDown, Status>>>> {
        (force || self.acks.threshold_reached())
            .then(|| {
                self.acks
                    .take_ack(self.results.as_ref().map_or(0, |r| r.total))
            })
            .flatten()
            .map(|ack| Poll::Ready(Some(Ok(ack))))
    }

    fn finish_terminal(
        &mut self,
        item: Result<pb::AttemptDown, Status>,
    ) -> Poll<Option<Result<pb::AttemptDown, Status>>> {
        self.results = None;
        self.pending_frames.clear();
        self.pending_msg = None;
        if let Some(inbound) = self.inbound.take() {
            spawn_drain_if_open(inbound, self.idle);
        }
        self.phase = InlinePhase::Done;
        Poll::Ready(Some(item))
    }

    fn finish_runtime_err(
        &mut self,
        error: RuntimeError,
    ) -> Poll<Option<Result<pb::AttemptDown, Status>>> {
        if error.kind == ErrorKind::StaleLease {
            self.finish_terminal(Ok(finished(
                pb::attempt_finished::Status::Fenced,
                error.message(),
            )))
        } else {
            self.finish_terminal(Err(error.into()))
        }
    }

    fn flush_pending_frames(
        &mut self,
        emit_idle_ack: bool,
    ) -> Option<Poll<Option<Result<pb::AttemptDown, Status>>>> {
        let AttemptLink::Live { stream, .. } = &self.link else {
            self.pending_frames.clear();
            return None;
        };
        let batch_res = self
            .runtime
            .try_push_frames_batch(stream, &mut self.pending_frames);
        match batch_res {
            Ok(outcome) => {
                let (pushed_count, last_seq, charged_bytes, is_full) = match outcome {
                    BatchFrameOutcome::Done {
                        pushed_count,
                        last_seq,
                        charged_bytes,
                    } => (pushed_count, last_seq, charged_bytes, false),
                    BatchFrameOutcome::Full {
                        pushed_count,
                        last_seq,
                        charged_bytes,
                    } => (pushed_count, last_seq, charged_bytes, true),
                };
                self.acks
                    .record_frames(last_seq, pushed_count, charged_bytes);
                if let Some(poll) = self.maybe_ack(emit_idle_ack) {
                    return Some(poll);
                }
                if is_full {
                    let AttemptLink::Live {
                        lease_id, stream, ..
                    } = &self.link
                    else {
                        unreachable!()
                    };
                    let next = self.pending_frames.pop_front().expect("Full has pending");
                    let runtime = self.runtime.clone();
                    let lease_id = lease_id.clone();
                    let stream = Arc::clone(stream);
                    self.phase = InlinePhase::PushingFrame {
                        charged: next.charged,
                        fut: Box::pin(async move {
                            runtime
                                .push_frame_live_with_meta(
                                    &lease_id,
                                    &stream,
                                    next.frame,
                                    next.metadata,
                                )
                                .await
                        }),
                    };
                }
                None
            }
            Err(error) => Some(self.finish_runtime_err(error)),
        }
    }

    fn handle_non_frame_msg(
        &mut self,
        msg: pb::attempt_up::Msg,
    ) -> Option<Poll<Option<Result<pb::AttemptDown, Status>>>> {
        match msg {
            pb::attempt_up::Msg::Open(_) => Some(
                self.finish_terminal(Err(Status::invalid_argument("Open was already received"))),
            ),
            pb::attempt_up::Msg::Result(chunk) => {
                let charged = chunk.data.len() + 64;
                let results = self.results.as_mut().expect("results present");
                if let Err(status) = results.push(chunk) {
                    return Some(self.finish_terminal(Err(status)));
                }
                self.acks.record_result(charged);
                self.maybe_ack(false)
            }
            pb::attempt_up::Msg::Finish(finish) => {
                let results = self.results.take().expect("results present");
                match results.finish(finish) {
                    Err(status) => Some(self.finish_terminal(Err(status))),
                    Ok((outcome, outputs, dur)) => match self
                        .runtime
                        .begin_finish_attempt(&self.link, outcome, outputs, dur)
                    {
                        Ok(FinishAttemptStep::Ready(status)) => {
                            Some(self.finish_terminal(Ok(finish_to_proto(status))))
                        }
                        Ok(FinishAttemptStep::WaitCommit(rx)) => {
                            self.phase = InlinePhase::WaitingCommit(rx);
                            None
                        }
                        Ok(FinishAttemptStep::CheckDisk { lease_id, digest }) => {
                            let runtime = self.runtime.clone();
                            self.phase = InlinePhase::CheckingDisk(Box::pin(async move {
                                runtime.finish_attempt_disk_replay(lease_id, digest).await
                            }));
                            None
                        }
                        Err(error) => Some(self.finish_terminal(Err(error.into()))),
                    },
                }
            }
            pb::attempt_up::Msg::Frame(_) => unreachable!(),
        }
    }
}

impl<S> Stream for InlineAttemptStream<S>
where
    S: Stream<Item = Result<pb::AttemptUp, Status>> + Unpin + Send + 'static,
{
    type Item = Result<pb::AttemptDown, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            match &mut this.phase {
                InlinePhase::EmitOpened(_) => {
                    let InlinePhase::EmitOpened(opened) =
                        std::mem::replace(&mut this.phase, InlinePhase::Reading)
                    else {
                        unreachable!()
                    };
                    return Poll::Ready(Some(Ok(down(pb::attempt_down::Msg::Opened(opened)))));
                }
                InlinePhase::Done => return Poll::Ready(None),
                InlinePhase::PushingFrame { charged, fut } => match fut.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(result) => {
                        let charged = *charged;
                        this.phase = InlinePhase::Reading;
                        match result {
                            Ok(seq) => {
                                this.acks.record_frames(seq, 1, charged);
                                if let Some(poll) = this.maybe_ack(false) {
                                    return poll;
                                }
                            }
                            Err(error) => return this.finish_runtime_err(error),
                        }
                    }
                },
                InlinePhase::WaitingCommit(rx) => match Pin::new(rx).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(Ok(status))) => {
                        return this.finish_terminal(Ok(finish_to_proto(status)));
                    }
                    Poll::Ready(Ok(Err(err))) => return this.finish_terminal(Err(err.into())),
                    Poll::Ready(Err(_)) => {
                        return this
                            .finish_terminal(Err(
                                RuntimeError::unavailable("runtime stopped").into()
                            ));
                    }
                },
                InlinePhase::CheckingDisk(fut) => match fut.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(status)) => {
                        return this.finish_terminal(Ok(finish_to_proto(status)));
                    }
                    Poll::Ready(Err(err)) => return this.finish_terminal(Err(err.into())),
                },
                InlinePhase::Reading => {
                    if !this.pending_frames.is_empty() {
                        if let Some(poll) = this.flush_pending_frames(false) {
                            return poll;
                        }
                        continue;
                    }
                    if let Some(msg) = this.pending_msg.take() {
                        if let Some(poll) = this.handle_non_frame_msg(msg) {
                            return poll;
                        }
                        continue;
                    }
                    let Some(inbound) = this.inbound.as_mut() else {
                        this.results = None;
                        this.phase = InlinePhase::Done;
                        return Poll::Ready(None);
                    };
                    match Pin::new(inbound).poll_next(cx) {
                        Poll::Ready(Some(Ok(pb::AttemptUp { msg: Some(msg) }))) => match msg {
                            pb::attempt_up::Msg::Frame(frame) => match &this.link {
                                AttemptLink::Replay { .. } => {
                                    let charged = frame.data.len() + 64;
                                    this.acks.record_frames(
                                        this.acks.last_frame.max(frame.sequence),
                                        1,
                                        charged,
                                    );
                                    if let Some(poll) = this.maybe_ack(false) {
                                        return poll;
                                    }
                                }
                                AttemptLink::Live { .. } => {
                                    let prepared = match this.runtime.prepare_frame(frame) {
                                        Ok(p) => p,
                                        Err(e) => return this.finish_terminal(Err(e.into())),
                                    };
                                    let mut pending_bytes = prepared.charged;
                                    this.pending_frames.push_back(prepared);
                                    let mut inbound_pending = false;
                                    while this.pending_frames.len() < FRAME_BATCH_LIMIT
                                        && !this.acks.would_reach_threshold(
                                            this.pending_frames.len(),
                                            pending_bytes,
                                        )
                                    {
                                        let Some(inbound) = this.inbound.as_mut() else {
                                            break;
                                        };
                                        match Pin::new(inbound).poll_next(cx) {
                                            Poll::Ready(Some(Ok(pb::AttemptUp {
                                                msg: Some(pb::attempt_up::Msg::Frame(next_frame)),
                                            }))) => {
                                                let prepared =
                                                    match this.runtime.prepare_frame(next_frame) {
                                                        Ok(p) => p,
                                                        Err(e) => {
                                                            return this
                                                                .finish_terminal(Err(e.into()));
                                                        }
                                                    };
                                                pending_bytes =
                                                    pending_bytes.saturating_add(prepared.charged);
                                                this.pending_frames.push_back(prepared);
                                            }
                                            Poll::Ready(Some(Ok(pb::AttemptUp {
                                                msg: Some(other),
                                            }))) => {
                                                this.pending_msg = Some(other);
                                                break;
                                            }
                                            Poll::Ready(Some(Ok(_))) => continue,
                                            Poll::Ready(None | Some(Err(_))) => {
                                                this.inbound = None;
                                                break;
                                            }
                                            Poll::Pending => {
                                                inbound_pending = true;
                                                break;
                                            }
                                        }
                                    }
                                    if let Some(poll) = this.flush_pending_frames(inbound_pending) {
                                        return poll;
                                    }
                                    if inbound_pending
                                        && matches!(this.phase, InlinePhase::Reading)
                                        && this.pending_frames.is_empty()
                                    {
                                        return Poll::Pending;
                                    }
                                }
                            },
                            other => {
                                if let Some(poll) = this.handle_non_frame_msg(other) {
                                    return poll;
                                }
                            }
                        },
                        Poll::Ready(Some(Ok(_))) => continue,
                        Poll::Ready(None | Some(Err(_))) => {
                            this.results = None;
                            this.inbound = None;
                            this.phase = InlinePhase::Done;
                            return Poll::Ready(None);
                        }
                        Poll::Pending => {
                            if let Some(poll) = this.maybe_ack(true) {
                                return poll;
                            }
                            return Poll::Pending;
                        }
                    }
                }
            }
        }
    }
}

pub(crate) async fn receive_uploads<S>(
    runtime: Runtime,
    link: AttemptLink,
    mut inbound: S,
    tx: mpsc::Sender<Result<pb::AttemptDown, Status>>,
    limits: Limits,
    idle: Duration,
    drain_on_exit: bool,
) where
    S: Stream<Item = Result<pb::AttemptUp, Status>> + Unpin,
{
    let mut results = ResultAssembler::new(limits, runtime.result_budget(), runtime.clone());
    let initial_frame = match &link {
        AttemptLink::Live { resume_from, .. } => *resume_from,
        AttemptLink::Replay { .. } => 0,
    };
    let mut acks = AckState::new(initial_frame, limits.attempt_window_bytes);
    let mut pending_finish = None;
    loop {
        enum Immediate {
            Msg(pb::attempt_up::Msg),
            Empty,
            Pending,
            Closed,
        }
        let ready = std::future::poll_fn(|cx| {
            Poll::Ready(match Pin::new(&mut inbound).poll_next(cx) {
                Poll::Ready(Some(Ok(pb::AttemptUp { msg: Some(m) }))) => Immediate::Msg(m),
                Poll::Ready(Some(Ok(_))) => Immediate::Empty,
                Poll::Ready(None | Some(Err(_))) => Immediate::Closed,
                Poll::Pending => Immediate::Pending,
            })
        })
        .await;
        let message = match ready {
            Immediate::Msg(m) => m,
            Immediate::Empty => continue,
            Immediate::Closed => return,
            Immediate::Pending => {
                if let Some(ack) = acks.take_ack(results.total)
                    && tx.send(Ok(ack)).await.is_err()
                {
                    break;
                }
                match inbound.next().await {
                    Some(Ok(pb::AttemptUp { msg: Some(m) })) => m,
                    Some(Ok(_)) => continue,
                    None | Some(Err(_)) => return,
                }
            }
        };
        match message {
            pb::attempt_up::Msg::Open(_) => {
                let _ = tx
                    .send(Err(Status::invalid_argument("Open was already received")))
                    .await;
                break;
            }
            pb::attempt_up::Msg::Frame(frame) => {
                let charged = frame.data.len() + 64;
                match &link {
                    AttemptLink::Replay { .. } => {
                        acks.record_frames(acks.last_frame.max(frame.sequence), 1, charged);
                    }
                    AttemptLink::Live {
                        lease_id, stream, ..
                    } => match runtime.push_frame_live(lease_id, stream, frame).await {
                        Ok(seq) => acks.record_frames(seq, 1, charged),
                        Err(e) if e.kind == ErrorKind::StaleLease => {
                            let _ = tx
                                .send(Ok(finished(
                                    pb::attempt_finished::Status::Fenced,
                                    e.message(),
                                )))
                                .await;
                            break;
                        }
                        Err(e) => {
                            let _ = tx.send(Err(e.into())).await;
                            break;
                        }
                    },
                }
            }
            pb::attempt_up::Msg::Result(chunk) => {
                let charged = chunk.data.len() + 64;
                if let Err(status) = results.push(chunk) {
                    let _ = tx.send(Err(status)).await;
                    break;
                }
                acks.record_result(charged);
            }
            pb::attempt_up::Msg::Finish(finish) => {
                pending_finish = Some(finish);
                break;
            }
        }
        if acks.threshold_reached()
            && let Some(ack) = acks.take_ack(results.total)
            && tx.send(Ok(ack)).await.is_err()
        {
            break;
        }
    }
    if let Some(finish) = pending_finish {
        let reply = match results.finish(finish) {
            Ok((outcome, outputs, dur)) => runtime
                .finish_attempt_with_duration(&link, outcome, outputs, dur)
                .await
                .map(finish_to_proto)
                .map_err(Status::from),
            Err(status) => Err(status),
        };
        let _ = tx.send(reply).await;
    } else {
        drop(results);
    }
    drop(tx);
    if drain_on_exit {
        drain(inbound, idle).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::api::{Durability, JobSpec, RuntimeConfig, SubmitRequest};

    #[tokio::test]
    async fn inline_attempt_and_receive_uploads_coalesce_acks_and_commit() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let mut session = runtime
            .open_session(pb::Hello {
                worker_id: "w1".into(),
                interfaces: vec!["demo".into()],
                max_concurrency: 2,
                ..Default::default()
            })
            .unwrap();
        let _welcome = session.messages.recv().await.unwrap();

        let mut spec = JobSpec::default();
        spec.demand.interface = "demo".into();
        spec.policy.durability = Some(Durability::Ephemeral);
        let job_id = runtime
            .submit(SubmitRequest {
                spec,
                ..Default::default()
            })
            .await
            .unwrap()
            .job
            .job_id;
        let assign = match session.messages.recv().await.unwrap().msg {
            Some(pb::server_message::Msg::Assign(a)) => a,
            other => panic!("expected Assign, got {other:?}"),
        };
        let (link, resume_from) = runtime
            .open_attempt(&pb::AttemptOpen {
                lease_id: assign.lease_id.clone(),
                generation: assign.generation,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(resume_from, 0);

        let (up_tx, up_rx) = mpsc::channel::<Result<pb::AttemptUp, Status>>(16);
        let mut inline = InlineAttemptStream::new(
            pb::AttemptOpened {
                resume_from_sequence: 0,
                terminal_replay: false,
            },
            runtime.clone(),
            link,
            tokio_stream::wrappers::ReceiverStream::new(up_rx),
            runtime.config().limits,
            Duration::from_secs(1),
        );
        assert!(matches!(
            inline.next().await.unwrap().unwrap().msg,
            Some(pb::attempt_down::Msg::Opened(_))
        ));

        for seq in 1..=5 {
            up_tx
                .send(Ok(pb::AttemptUp {
                    msg: Some(pb::attempt_up::Msg::Frame(pb::Frame {
                        sequence: seq,
                        data: Bytes::from_static(b"tok"),
                        ..Default::default()
                    })),
                }))
                .await
                .unwrap();
        }
        match inline.next().await.unwrap().unwrap().msg {
            Some(pb::attempt_down::Msg::Ack(ack)) => assert_eq!(ack.up_to_sequence, 5),
            other => panic!("expected coalesced Ack(5), got {other:?}"),
        }
        up_tx
            .send(Ok(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Result(pb::ResultChunk {
                    index: 0,
                    data: Bytes::from_static(b"done"),
                    last: true,
                    ..Default::default()
                })),
            }))
            .await
            .unwrap();
        up_tx
            .send(Ok(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Finish(pb::Finish {
                    outcome: Some(pb::finish::Outcome::Succeeded(pb::Succeeded {})),
                    handler_duration_ms: Some(12),
                })),
            }))
            .await
            .unwrap();
        drop(up_tx);

        while let Some(msg) = inline.next().await {
            if let Some(pb::attempt_down::Msg::Finished(f)) = msg.unwrap().msg {
                assert_eq!(f.status, pb::attempt_finished::Status::Committed as i32);
                break;
            }
        }
        let job = runtime.get_job(&job_id, true).await.unwrap();
        assert_eq!(job.state, crate::runtime::api::JobState::Succeeded);
        runtime.shutdown().await;
    }
}
