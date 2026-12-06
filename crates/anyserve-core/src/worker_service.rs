//! gRPC adapter for workers: one control `Session` per worker and one data
//! `Attempt` stream per lease. State transitions belong to the runtime.

// Protocol errors are `tonic::Status` values handed straight to the stream.
#![allow(clippy::result_large_err)]

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use anyserve_proto::v2::{self as pb, worker_client::WorkerClient, worker_server::Worker};
use bytes::{Bytes, BytesMut};
use futures::{Stream, StreamExt};
use pin_project_lite::pin_project;
use tokio::sync::mpsc;
use tonic::transport::Channel;
use tonic::{Request, Response, Status, Streaming};

use crate::auth::{
    AuthPolicy, DEFAULT_NAMESPACE, NAMESPACE_HEADER, Principal, Role, validate_namespace,
};
use crate::error::ErrorKind;
use crate::grpc_forward::{self, ChannelPool, InboundForwardStream};
use crate::router::RuntimeRouter;
use crate::runtime::Runtime;
use crate::runtime::api::{ErrorInfo, Limits, Metadata, Object, codes, metadata_bytes};
use crate::runtime::events::{ByteBudget, Permit, budgeted_bytes};
use crate::runtime::input::InputStatus;
use crate::runtime::state::FinishStatus;
use crate::runtime::worker::{AttemptLink, AttemptOutcome, InputPlan, WorkerOpenError};

type ResponseStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

pin_project! {
    #[project = AttemptResponseProj]
    enum AttemptResponseInner {
        Channel {
            first: Option<pb::AttemptDown>,
            rx: mpsc::Receiver<Result<pb::AttemptDown, Status>>,
        },
        Once {
            item: Option<pb::AttemptDown>,
        },
        Forwarded {
            #[pin]
            stream: Streaming<pb::AttemptDown>,
        },
    }
}

pin_project! {
    pub struct AttemptResponseStream {
        #[pin]
        inner: AttemptResponseInner,
    }
}

impl AttemptResponseStream {
    fn channel(
        first: Option<pb::AttemptDown>,
        rx: mpsc::Receiver<Result<pb::AttemptDown, Status>>,
    ) -> Self {
        Self {
            inner: AttemptResponseInner::Channel { first, rx },
        }
    }

    fn once(item: pb::AttemptDown) -> Self {
        Self {
            inner: AttemptResponseInner::Once { item: Some(item) },
        }
    }

    fn forwarded(stream: Streaming<pb::AttemptDown>) -> Self {
        Self {
            inner: AttemptResponseInner::Forwarded { stream },
        }
    }
}

impl Stream for AttemptResponseStream {
    type Item = Result<pb::AttemptDown, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.project().inner.project() {
            AttemptResponseProj::Channel { first, rx } => {
                if let Some(msg) = first.take() {
                    return Poll::Ready(Some(Ok(msg)));
                }
                rx.poll_recv(cx)
            }
            AttemptResponseProj::Once { item } => Poll::Ready(item.take().map(Ok)),
            AttemptResponseProj::Forwarded { stream } => stream.poll_next(cx),
        }
    }
}

/// Reads the next message from a gRPC `Streaming` body, checking for an
/// immediately-ready message before registering a `tokio::time::timeout`.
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
        Fut: std::future::Future<Output = Result<Response<Streaming<Resp>>, Status>>,
    {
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

    /// The tonic server with message limits matching the runtime's budgets.
    pub fn server(runtime: Runtime) -> pb::worker_server::WorkerServer<Self> {
        pb::worker_server::WorkerServer::new(Self::new(runtime))
            .max_decoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
            .max_encoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
    }

    pub fn server_from_router(router: RuntimeRouter) -> pb::worker_server::WorkerServer<Self> {
        pb::worker_server::WorkerServer::new(Self::from_router(router))
            .max_decoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
            .max_encoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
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
        FinishStatus::Fenced(reason) => finished(pb::attempt_finished::Status::Fenced, reason),
        FinishStatus::Rejected(reason) => finished(pb::attempt_finished::Status::Rejected, reason),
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
    let namespace = match request
        .metadata()
        .get(NAMESPACE_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(ns) => validate_namespace(ns)?.to_string(),
        None => DEFAULT_NAMESPACE.to_string(),
    };
    Ok(Principal {
        namespace,
        role: Role::Worker,
        subject: "anonymous".to_string(),
        forced_pool: None,
        is_operator: false,
        jti: None,
        exp: None,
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
                |mut client, req| async move { client.session(req).await },
            )
            .await?
        {
            Ok(response) => return Ok(Response::new(Box::pin(response.into_inner()))),
            Err(request) => request,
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
        let runtime = runtime.clone();
        let (session_id, connection) = (handle.session_id.clone(), handle.connection);
        let (closed_tx, mut closed_rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let hb_sleep = tokio::time::sleep(timeout);
            tokio::pin!(hb_sleep);
            loop {
                tokio::select! {
                    _ = &mut closed_rx => break,
                    _ = &mut hb_sleep => {
                        tracing::warn!(session_id, "worker session missed its heartbeat timeout");
                        break;
                    }
                    next = inbound.message() => match next {
                        Ok(Some(pb::WorkerMessage { msg: Some(msg) })) => {
                            hb_sleep
                                .as_mut()
                                .reset(tokio::time::Instant::now() + timeout);
                            if let Err(error) = runtime.session_message(&session_id, connection, msg)
                            {
                                if error.kind == ErrorKind::StaleLease {
                                    tracing::debug!(
                                        session_id,
                                        error = %error,
                                        "ignored worker message"
                                    );
                                } else {
                                    tracing::warn!(
                                        session_id,
                                        error = %error,
                                        "invalid worker message"
                                    );
                                }
                            }
                        }
                        Ok(Some(pb::WorkerMessage { msg: None })) => {}
                        Ok(None) => break,
                        Err(status) => {
                            tracing::debug!(
                                session_id,
                                status = %status,
                                "worker session stream failed"
                            );
                            break;
                        }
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
                |mut client, req| async move { client.attempt(req).await },
            )
            .await?
        {
            Ok(response) => {
                return Ok(Response::new(AttemptResponseStream::forwarded(
                    response.into_inner(),
                )));
            }
            Err(request) => request,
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
                spawn_drain_if_open(inbound, timeout).await;
                return Ok(Response::new(AttemptResponseStream::once(finished(
                    pb::attempt_finished::Status::Fenced,
                    error.message(),
                ))));
            }
            Err(error) => {
                spawn_drain_if_open(inbound, timeout).await;
                return Err(error.into());
            }
        };
        let opened = down(pb::attempt_down::Msg::Opened(pb::AttemptOpened {
            resume_from_sequence: resume_from,
            terminal_replay: matches!(link, AttemptLink::Replay { .. }),
        }));
        let has_inputs = matches!(
            &link,
            AttemptLink::Live {
                inputs: Some(_),
                ..
            }
        );
        let (tx, rx) =
            mpsc::channel::<Result<pb::AttemptDown, Status>>(if has_inputs { 16 } else { 4 });
        let limits = runtime.config().limits;
        let link = match link {
            AttemptLink::Live {
                lease_id,
                resume_from,
                inputs,
                stream,
            } => {
                if let Some(plan) = inputs {
                    tokio::spawn(send_inputs(
                        plan,
                        tx.clone(),
                        limits.max_chunk_bytes as usize,
                    ));
                }
                AttemptLink::Live {
                    lease_id,
                    resume_from,
                    inputs: None,
                    stream,
                }
            }
            replay => replay,
        };
        tokio::spawn(receive_uploads(
            runtime.clone(),
            link,
            inbound,
            tx,
            limits,
            timeout,
            true,
        ));
        Ok(Response::new(AttemptResponseStream::channel(
            Some(opened),
            rx,
        )))
    }
}

/// Drains immediately-ready messages from `inbound`. Returns `true` when the
/// stream has already ended (EOF or error), `false` if it returned `Pending`.
async fn poll_drain_ready<S: Stream<Item = Result<pb::AttemptUp, Status>> + Unpin>(
    inbound: &mut S,
) -> bool {
    std::future::poll_fn(|cx| {
        loop {
            match Pin::new(&mut *inbound).poll_next(cx) {
                Poll::Ready(Some(Ok(_))) => continue,
                Poll::Ready(Some(Err(_)) | None) => return Poll::Ready(true),
                Poll::Pending => return Poll::Ready(false),
            }
        }
    })
    .await
}

async fn spawn_drain_if_open<
    S: Stream<Item = Result<pb::AttemptUp, Status>> + Unpin + Send + 'static,
>(
    mut inbound: S,
    limit: Duration,
) {
    if !poll_drain_ready(&mut inbound).await {
        tokio::spawn(drain(inbound, limit));
    }
}

/// Reads what the worker still sends on an answered attempt stream until it
/// closes its side. Dropping the stream earlier makes h2 reset it, and the
/// worker's messages still in flight then arrive on a stream the server has
/// forgotten: each counts against h2's limit of 1024 locally reset streams
/// per connection, past which the server sends GOAWAY and every attempt on
/// the worker's connection breaks. Bounded by `limit`.
async fn drain<S: Stream<Item = Result<pb::AttemptUp, Status>> + Unpin>(
    mut inbound: S,
    limit: Duration,
) {
    if poll_drain_ready(&mut inbound).await {
        return;
    }
    let _ = tokio::time::timeout(limit, async {
        while let Some(Ok(_)) = inbound.next().await {}
    })
    .await;
}

/// Streams the job's inputs: every object in chunks, then params, then each
/// streaming input chunk as its own object as it arrives, and always a closing
/// trailer. `object_end` marks the last piece of each object and of params.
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
    for (index, object) in plan.objects.iter().enumerate() {
        let index = Some(index as u32);
        let ok = match object {
            Object::Uri { uri, metadata } => {
                send_object_pieces(
                    &tx,
                    &mut sequence,
                    chunk,
                    &Bytes::new(),
                    index,
                    uri,
                    metadata,
                    false,
                )
                .await
            }
            Object::Inline { data, metadata } => {
                send_object_pieces(&tx, &mut sequence, chunk, data, index, "", metadata, false)
                    .await
            }
        };
        if !ok {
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

/// Accounted per result object in addition to its URI, metadata and data, so
/// empty objects are not free.
const OBJECT_OVERHEAD: u64 = 64;

struct PendingObject {
    index: u32,
    buffer: BytesMut,
    metadata: Metadata,
    uri: Option<String>,
    permit: Permit,
}

/// Reassembles chunked result objects. Every byte held — data, URIs,
/// metadata, per-object overhead — counts against the attempt's inline
/// budget, and data also against the runtime-wide result budget for as long
/// as any copy of it is alive. Past a limit nothing more is kept; the attempt
/// then ends as `output_too_large`.
struct ResultAssembler {
    limits: Limits,
    budget: Arc<ByteBudget>,
    /// Frees result budget held by terminal jobs; tried once per refusal.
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

    fn push(&mut self, chunk: pb::ResultChunk) -> Result<(), Status> {
        let expected = self
            .current
            .as_ref()
            .map(|current| current.index)
            .unwrap_or(self.next_index);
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
                // Single-chunk fast path: wrap `chunk.data` directly without allocating
                // a `BytesMut` or copying payload bytes.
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
                        if !permit.grow(chunk.data.len()) && {
                            self.reclaim.reclaim_results(chunk.data.len());
                            !permit.grow(chunk.data.len())
                        } {
                            return Err(Status::resource_exhausted(
                                "result buffers are at capacity; retry the completion later",
                            ));
                        }
                        // Small retained results copy into a tight buffer so
                        // 10k retained jobs never pin multi-KiB HTTP/2 frames.
                        let data = if chunk.data.len() >= 4096 {
                            chunk.data
                        } else {
                            Bytes::copy_from_slice(&chunk.data)
                        };
                        self.objects.push(Object::Inline {
                            data: budgeted_bytes(data, permit),
                            metadata,
                        });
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
            } else if !current.permit.grow(chunk.data.len()) && {
                self.reclaim.reclaim_results(chunk.data.len());
                !current.permit.grow(chunk.data.len())
            } {
                return Err(Status::resource_exhausted(
                    "result buffers are at capacity; retry the completion later",
                ));
            } else {
                current.buffer.extend_from_slice(&chunk.data);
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
        let handler_duration_ms = finish.handler_duration_ms;
        let outcome =
            match finish.outcome {
                Some(pb::finish::Outcome::Succeeded(_)) => AttemptOutcome::Succeeded,
                Some(pb::finish::Outcome::Failed(error)) => AttemptOutcome::Failed(
                    ErrorInfo::bounded(error.code, error.message, error.retryable),
                ),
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
                handler_duration_ms,
            ));
        }
        Ok((outcome, self.objects, handler_duration_ms))
    }
}

const ACK_FRAME_THRESHOLD: usize = 32;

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

    fn record_frame(&mut self, sequence: u64, bytes: usize) {
        self.last_frame = sequence;
        self.pending = true;
        self.unacked_bytes = self.unacked_bytes.saturating_add(bytes);
        self.unacked_frames += 1;
    }

    fn record_result(&mut self, bytes: usize) {
        self.pending = true;
        self.unacked_bytes = self.unacked_bytes.saturating_add(bytes);
        self.unacked_frames += 1;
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

enum ImmediateInbound {
    Message(pb::attempt_up::Msg),
    Empty,
    Pending,
    Closed,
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
    let budget = runtime.result_budget();
    let mut results = ResultAssembler::new(limits, Arc::clone(&budget), runtime.clone());
    let initial_frame = match &link {
        AttemptLink::Live { resume_from, .. } => *resume_from,
        AttemptLink::Replay { .. } => 0,
    };
    let mut acks = AckState::new(initial_frame, limits.attempt_window_bytes);
    let mut pending_finish = None;
    loop {
        let ready = std::future::poll_fn(|cx| {
            Poll::Ready(match Pin::new(&mut inbound).poll_next(cx) {
                Poll::Ready(Some(Ok(pb::AttemptUp { msg: Some(msg) }))) => {
                    ImmediateInbound::Message(msg)
                }
                Poll::Ready(Some(Ok(_))) => ImmediateInbound::Empty,
                Poll::Ready(None | Some(Err(_))) => ImmediateInbound::Closed,
                Poll::Pending => ImmediateInbound::Pending,
            })
        })
        .await;
        let message = match ready {
            ImmediateInbound::Message(msg) => msg,
            ImmediateInbound::Empty => continue,
            ImmediateInbound::Closed => return,
            ImmediateInbound::Pending => {
                if let Some(ack) = acks.take_ack(results.total)
                    && tx.send(Ok(ack)).await.is_err()
                {
                    break;
                }
                match inbound.next().await {
                    Some(Ok(pb::AttemptUp { msg: Some(msg) })) => msg,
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
                        acks.record_frame(acks.last_frame.max(frame.sequence), charged);
                    }
                    AttemptLink::Live {
                        lease_id, stream, ..
                    } => match runtime.push_frame_live(lease_id, stream, frame).await {
                        Ok(sequence) => acks.record_frame(sequence, charged),
                        Err(error) if error.kind == ErrorKind::StaleLease => {
                            let _ = tx
                                .send(Ok(finished(
                                    pb::attempt_finished::Status::Fenced,
                                    error.message(),
                                )))
                                .await;
                            break;
                        }
                        Err(error) => {
                            let _ = tx.send(Err(error.into())).await;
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
            Ok((outcome, outputs, handler_duration_ms)) => runtime
                .finish_attempt_with_duration(&link, outcome, outputs, handler_duration_ms)
                .await
                .map(finish_to_proto)
                .map_err(Status::from),
            Err(status) => Err(status),
        };
        let _ = tx.send(reply).await;
    } else {
        // The answer is final: free any partial result before draining inbound.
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
    async fn receive_uploads_coalesces_burst_acks_and_flushes_when_idle() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let mut session = runtime
            .open_session(pb::Hello {
                worker_id: "w-ack".into(),
                interfaces: vec!["stream".into()],
                max_concurrency: 2,
                ..Default::default()
            })
            .unwrap();
        let mut spec = JobSpec::default();
        spec.demand.interface = "stream".into();
        spec.policy.durability = Some(Durability::Ephemeral);
        runtime
            .submit(SubmitRequest {
                spec,
                ..Default::default()
            })
            .await
            .unwrap();
        let assign = loop {
            if let pb::server_message::Msg::Assign(assign) =
                session.messages.recv().await.unwrap().msg.unwrap()
            {
                break assign;
            }
        };
        let (link, _) = runtime
            .open_attempt(&pb::AttemptOpen {
                lease_id: assign.lease_id,
                generation: runtime.generation(),
                resume_after_sequence: 0,
            })
            .await
            .unwrap();

        let (up_tx, up_rx) = mpsc::channel::<Result<pb::AttemptUp, Status>>(128);
        let (down_tx, mut down_rx) = mpsc::channel::<Result<pb::AttemptDown, Status>>(16);
        let limits = runtime.config().limits;
        let task = tokio::spawn(receive_uploads(
            runtime.clone(),
            link,
            tokio_stream::wrappers::ReceiverStream::new(up_rx),
            down_tx,
            limits,
            Duration::from_secs(5),
            true,
        ));

        // 1. A single frame followed by idle inbound flushes an Ack immediately.
        up_tx
            .send(Ok(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Frame(pb::Frame {
                    sequence: 1,
                    data: Bytes::from(vec![1u8; 1024]),
                    ..Default::default()
                })),
            }))
            .await
            .unwrap();
        let first_ack = tokio::time::timeout(Duration::from_secs(2), down_rx.recv())
            .await
            .expect("idle ack in time")
            .unwrap()
            .unwrap();
        assert!(matches!(
            first_ack.msg,
            Some(pb::attempt_down::Msg::Ack(pb::Ack {
                up_to_sequence: 1,
                ..
            }))
        ));

        // 2. A ready burst of 63 frames + Result + Finish coalesces into <= 2 Acks
        //    and omits any redundant Ack right before AttemptFinished.
        for sequence in 2..=64 {
            up_tx
                .try_send(Ok(pb::AttemptUp {
                    msg: Some(pb::attempt_up::Msg::Frame(pb::Frame {
                        sequence,
                        data: Bytes::from(vec![2u8; 1024]),
                        ..Default::default()
                    })),
                }))
                .unwrap();
        }
        up_tx
            .try_send(Ok(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Result(pb::ResultChunk {
                    index: 0,
                    data: Bytes::from_static(b"ok"),
                    last: true,
                    ..Default::default()
                })),
            }))
            .unwrap();
        up_tx
            .try_send(Ok(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Finish(pb::Finish {
                    outcome: Some(pb::finish::Outcome::Succeeded(pb::Succeeded {})),
                    handler_duration_ms: Some(1),
                })),
            }))
            .unwrap();
        drop(up_tx);

        let mut acks = Vec::new();
        let mut saw_finished = false;
        while let Some(msg) = down_rx.recv().await {
            match msg.unwrap().msg {
                Some(pb::attempt_down::Msg::Ack(ack)) => acks.push(ack.up_to_sequence),
                Some(pb::attempt_down::Msg::Finished(fin)) => {
                    assert_eq!(fin.status, pb::attempt_finished::Status::Committed as i32);
                    saw_finished = true;
                }
                other => panic!("unexpected down message: {other:?}"),
            }
        }
        assert!(saw_finished);
        assert!(
            acks.len() <= 2,
            "expected 63-frame burst to coalesce to <=2 Acks, got {acks:?}"
        );
        task.await.unwrap();
        runtime.shutdown().await;
    }
}
