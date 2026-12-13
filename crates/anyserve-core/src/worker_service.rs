//! gRPC adapter for workers: one control `Session` per worker and one data
//! `Attempt` stream per lease. State transitions belong to the runtime.

// Protocol errors are `tonic::Status` values handed straight to the stream.
#![allow(clippy::result_large_err)]

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};
use std::time::Duration;

use anyserve_proto::v2::{self as pb, worker_client::WorkerClient, worker_server::Worker};
use bytes::{Bytes, BytesMut};
use futures::{Stream, StreamExt};
use pin_project_lite::pin_project;
use tokio::sync::{mpsc, oneshot};
use tonic::metadata::AsciiMetadataKey;
use tonic::transport::Channel;
use tonic::{Request, Response, Status, Streaming};

use crate::auth::{
    AuthPolicy, DEFAULT_NAMESPACE, NAMESPACE_HEADER, Principal, Role, validate_namespace,
};
use crate::error::{ErrorKind, RuntimeError};
use crate::grpc_forward::{self, ChannelPool, InboundForwardStream};
use crate::router::RuntimeRouter;
use crate::runtime::Runtime;
use crate::runtime::api::{ErrorInfo, Limits, Metadata, Object, codes, metadata_bytes};
use crate::runtime::events::{ByteBudget, Permit, budgeted_bytes, budgeted_copy};
use crate::runtime::input::InputStatus;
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
        Inline {
            stream: Box<InlineAttemptStream>,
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

    fn inline(stream: InlineAttemptStream) -> Self {
        Self {
            inner: AttemptResponseInner::Inline {
                stream: Box::new(stream),
            },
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

static NAMESPACE_HEADER_KEY: LazyLock<AsciiMetadataKey> =
    LazyLock::new(|| AsciiMetadataKey::from_static(NAMESPACE_HEADER));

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
        .get(&*NAMESPACE_HEADER_KEY)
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
            let mut last_activity = tokio::time::Instant::now();
            let hb_sleep = tokio::time::sleep_until(last_activity + timeout);
            tokio::pin!(hb_sleep);
            let mut batch = Vec::with_capacity(16);
            loop {
                tokio::select! {
                    _ = &mut closed_rx => break,
                    _ = &mut hb_sleep => {
                        let now = tokio::time::Instant::now();
                        let remaining =
                            timeout.saturating_sub(now.saturating_duration_since(last_activity));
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
                                        Poll::Ready(Some(Ok(pb::WorkerMessage { msg: Some(msg) }))) => {
                                            batch.push(msg);
                                        }
                                        Poll::Ready(Some(Ok(pb::WorkerMessage { msg: None }))) => {}
                                        Poll::Ready(Some(Err(status))) => {
                                            tracing::debug!(
                                                session_id,
                                                status = %status,
                                                "worker session stream failed"
                                            );
                                            return Poll::Ready(true);
                                        }
                                        Poll::Ready(None) => return Poll::Ready(true),
                                        Poll::Pending => break,
                                    }
                                }
                                Poll::Ready(false)
                            })
                            .await;
                            for error in runtime.session_messages_batch(
                                &session_id,
                                connection,
                                &mut batch,
                            ) {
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
                            if closed {
                                break;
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
                spawn_drain_if_open(inbound, timeout);
                return Ok(Response::new(AttemptResponseStream::once(finished(
                    pb::attempt_finished::Status::Fenced,
                    error.message(),
                ))));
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
                    runtime.clone(),
                    link,
                    inbound,
                    tx,
                    limits,
                    timeout,
                    true,
                ));
                Ok(Response::new(AttemptResponseStream::channel(
                    Some(down(pb::attempt_down::Msg::Opened(opened))),
                    rx,
                )))
            }
            link => Ok(Response::new(AttemptResponseStream::inline(
                InlineAttemptStream::new(opened, runtime.clone(), link, inbound, limits, timeout),
            ))),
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
    if poll_drain_ready_sync(&mut inbound) {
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

    fn record_frame(&mut self, sequence: u64, bytes: usize) {
        self.record_frames(sequence, 1, bytes);
    }

    fn record_frames(&mut self, last_sequence: u64, count: usize, bytes: usize) {
        if count == 0 {
            return;
        }
        self.last_frame = last_sequence;
        self.pending = true;
        self.unacked_bytes = self.unacked_bytes.saturating_add(bytes);
        self.unacked_frames += count;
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
        let acks = AckState::new(initial_frame, limits.attempt_window_bytes);
        Self {
            phase: InlinePhase::EmitOpened(opened),
            results: Some(results),
            inbound: Some(inbound),
            pending_frames: VecDeque::new(),
            pending_msg: None,
            link,
            runtime,
            acks,
            idle,
        }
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

    fn flush_pending_frames(
        &mut self,
        emit_idle_ack: bool,
    ) -> Option<Poll<Option<Result<pb::AttemptDown, Status>>>> {
        let AttemptLink::Live {
            lease_id, stream, ..
        } = &self.link
        else {
            self.pending_frames.clear();
            return None;
        };
        match self
            .runtime
            .try_push_frames_batch(stream, &mut self.pending_frames)
        {
            Ok(BatchFrameOutcome::Done {
                pushed_count,
                last_seq,
                charged_bytes,
            }) => {
                self.acks
                    .record_frames(last_seq, pushed_count, charged_bytes);
                if (self.acks.threshold_reached() || emit_idle_ack)
                    && let Some(ack) = self
                        .acks
                        .take_ack(self.results.as_ref().map_or(0, |r| r.total))
                {
                    return Some(Poll::Ready(Some(Ok(ack))));
                }
                None
            }
            Ok(BatchFrameOutcome::Full {
                pushed_count,
                last_seq,
                charged_bytes,
            }) => {
                self.acks
                    .record_frames(last_seq, pushed_count, charged_bytes);
                if (self.acks.threshold_reached() || emit_idle_ack)
                    && let Some(ack) = self
                        .acks
                        .take_ack(self.results.as_ref().map_or(0, |r| r.total))
                {
                    return Some(Poll::Ready(Some(Ok(ack))));
                }
                let next = self
                    .pending_frames
                    .pop_front()
                    .expect("Full implies at least one pending frame");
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
                None
            }
            Err(error) if error.kind == ErrorKind::StaleLease => Some(self.finish_terminal(Ok(
                finished(pb::attempt_finished::Status::Fenced, error.message()),
            ))),
            Err(error) => Some(self.finish_terminal(Err(error.into()))),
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
                let results = self
                    .results
                    .as_mut()
                    .expect("results present while reading");
                if let Err(status) = results.push(chunk) {
                    return Some(self.finish_terminal(Err(status)));
                }
                self.acks.record_result(charged);
                if self.acks.threshold_reached()
                    && let Some(ack) = self.acks.take_ack(results.total)
                {
                    return Some(Poll::Ready(Some(Ok(ack))));
                }
                None
            }
            pb::attempt_up::Msg::Finish(finish) => {
                let results = self.results.take().expect("results present before finish");
                match results.finish(finish) {
                    Err(status) => Some(self.finish_terminal(Err(status))),
                    Ok((outcome, outputs, handler_duration_ms)) => {
                        match self.runtime.begin_finish_attempt(
                            &self.link,
                            outcome,
                            outputs,
                            handler_duration_ms,
                        ) {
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
                        }
                    }
                }
            }
            pb::attempt_up::Msg::Frame(_) => {
                unreachable!("frames handled before non-frame dispatch")
            }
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
                            Ok(sequence) => {
                                this.acks.record_frame(sequence, charged);
                                if this.acks.threshold_reached()
                                    && let Some(ack) = this
                                        .acks
                                        .take_ack(this.results.as_ref().map_or(0, |r| r.total))
                                {
                                    return Poll::Ready(Some(Ok(ack)));
                                }
                            }
                            Err(error) if error.kind == ErrorKind::StaleLease => {
                                return this.finish_terminal(Ok(finished(
                                    pb::attempt_finished::Status::Fenced,
                                    error.message(),
                                )));
                            }
                            Err(error) => {
                                return this.finish_terminal(Err(error.into()));
                            }
                        }
                    }
                },
                InlinePhase::WaitingCommit(rx) => match Pin::new(rx).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(Ok(status))) => {
                        return this.finish_terminal(Ok(finish_to_proto(status)));
                    }
                    Poll::Ready(Ok(Err(error))) => {
                        return this.finish_terminal(Err(error.into()));
                    }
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
                    Poll::Ready(Err(error)) => {
                        return this.finish_terminal(Err(error.into()));
                    }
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
                                    this.acks.record_frame(
                                        this.acks.last_frame.max(frame.sequence),
                                        charged,
                                    );
                                    if this.acks.threshold_reached()
                                        && let Some(ack) = this
                                            .acks
                                            .take_ack(this.results.as_ref().map_or(0, |r| r.total))
                                    {
                                        return Poll::Ready(Some(Ok(ack)));
                                    }
                                }
                                AttemptLink::Live { .. } => {
                                    let prepared = match this.runtime.prepare_frame(frame) {
                                        Ok(prepared) => prepared,
                                        Err(error) => {
                                            return this.finish_terminal(Err(error.into()));
                                        }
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
                                                        Ok(prepared) => prepared,
                                                        Err(error) => {
                                                            return this.finish_terminal(Err(
                                                                error.into(),
                                                            ));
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
                                            Poll::Ready(Some(Ok(pb::AttemptUp { msg: None }))) => {
                                                continue;
                                            }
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
                        Poll::Ready(Some(Ok(pb::AttemptUp { msg: None }))) => continue,
                        Poll::Ready(None | Some(Err(_))) => {
                            this.results = None;
                            this.inbound = None;
                            this.phase = InlinePhase::Done;
                            return Poll::Ready(None);
                        }
                        Poll::Pending => {
                            if let Some(ack) = this
                                .acks
                                .take_ack(this.results.as_ref().map_or(0, |r| r.total))
                            {
                                return Poll::Ready(Some(Ok(ack)));
                            }
                            return Poll::Pending;
                        }
                    }
                }
            }
        }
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

    #[tokio::test]
    async fn inline_attempt_stream_handles_ephemeral_durable_drain_and_drop() {
        use crate::runtime::api::{InvokeRequest, JournalConfig};

        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let mut session = runtime
            .open_session(pb::Hello {
                worker_id: "w-inline".into(),
                interfaces: vec!["stream".into()],
                max_concurrency: 4,
                ..Default::default()
            })
            .unwrap();

        let submit_one = |durability: Durability| {
            let mut spec = JobSpec::default();
            spec.demand.interface = "stream".into();
            spec.policy.durability = Some(durability);
            SubmitRequest {
                spec,
                ..Default::default()
            }
        };

        runtime
            .submit(submit_one(Durability::Ephemeral))
            .await
            .unwrap();
        let assign = loop {
            if let pb::server_message::Msg::Assign(assign) =
                session.messages.recv().await.unwrap().msg.unwrap()
            {
                break assign;
            }
        };
        let (link, resume_from) = runtime
            .open_attempt(&pb::AttemptOpen {
                lease_id: assign.lease_id,
                generation: runtime.generation(),
                resume_after_sequence: 0,
            })
            .await
            .unwrap();
        let (up_tx, up_rx) = mpsc::channel::<Result<pb::AttemptUp, Status>>(128);
        let limits = runtime.config().limits;
        let mut stream = InlineAttemptStream::new(
            pb::AttemptOpened {
                resume_from_sequence: resume_from,
                terminal_replay: false,
            },
            runtime.clone(),
            link,
            tokio_stream::wrappers::ReceiverStream::new(up_rx),
            limits,
            Duration::from_secs(5),
        );

        let opened = stream.next().await.unwrap().unwrap();
        assert!(matches!(opened.msg, Some(pb::attempt_down::Msg::Opened(_))));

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
        let first_ack = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("idle ack")
            .unwrap()
            .unwrap();
        assert!(matches!(
            first_ack.msg,
            Some(pb::attempt_down::Msg::Ack(pb::Ack {
                up_to_sequence: 1,
                ..
            }))
        ));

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
        while let Some(msg) = stream.next().await {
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
        assert!(acks.len() <= 2, "expected <=2 Acks, got {acks:?}");

        runtime
            .submit(submit_one(Durability::Ephemeral))
            .await
            .unwrap();
        let assign2 = loop {
            if let pb::server_message::Msg::Assign(assign) =
                session.messages.recv().await.unwrap().msg.unwrap()
            {
                break assign;
            }
        };
        let (link2, resume_from2) = runtime
            .open_attempt(&pb::AttemptOpen {
                lease_id: assign2.lease_id.clone(),
                generation: runtime.generation(),
                resume_after_sequence: 0,
            })
            .await
            .unwrap();
        let (up_tx2, up_rx2) = mpsc::channel::<Result<pb::AttemptUp, Status>>(8);
        let mut stream2 = InlineAttemptStream::new(
            pb::AttemptOpened {
                resume_from_sequence: resume_from2,
                terminal_replay: false,
            },
            runtime.clone(),
            link2,
            tokio_stream::wrappers::ReceiverStream::new(up_rx2),
            limits,
            Duration::from_secs(5),
        );
        let _ = stream2.next().await.unwrap().unwrap();
        let used_before = runtime.result_budget().used();
        up_tx2
            .send(Ok(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Result(pb::ResultChunk {
                    index: 0,
                    data: Bytes::from(vec![7u8; 8192]),
                    last: false,
                    ..Default::default()
                })),
            }))
            .await
            .unwrap();
        let ack = stream2.next().await.unwrap().unwrap();
        assert!(matches!(ack.msg, Some(pb::attempt_down::Msg::Ack(_))));
        assert!(runtime.result_budget().used() >= used_before + 8192);
        drop(stream2);
        assert_eq!(runtime.result_budget().used(), used_before);
        runtime.shutdown().await;

        let dir = std::env::temp_dir().join(format!("anyserve-inline-{}", uuid::Uuid::new_v4()));
        let durable = Runtime::start(RuntimeConfig {
            journal: Some(JournalConfig::new(dir.join("journal.sqlite"))),
            ..RuntimeConfig::default()
        })
        .await
        .unwrap();
        let mut d_session = durable
            .open_session(pb::Hello {
                worker_id: "w-durable".into(),
                interfaces: vec!["stream".into()],
                max_concurrency: 2,
                ..Default::default()
            })
            .unwrap();
        let submitted = durable
            .submit(submit_one(Durability::Durable))
            .await
            .unwrap()
            .job;
        let d_assign = loop {
            if let pb::server_message::Msg::Assign(assign) =
                d_session.messages.recv().await.unwrap().msg.unwrap()
            {
                break assign;
            }
        };
        let (d_link, d_resume) = durable
            .open_attempt(&pb::AttemptOpen {
                lease_id: d_assign.lease_id,
                generation: durable.generation(),
                resume_after_sequence: 0,
            })
            .await
            .unwrap();
        let (d_up_tx, d_up_rx) = mpsc::channel::<Result<pb::AttemptUp, Status>>(8);
        let mut d_stream = InlineAttemptStream::new(
            pb::AttemptOpened {
                resume_from_sequence: d_resume,
                terminal_replay: false,
            },
            durable.clone(),
            d_link,
            tokio_stream::wrappers::ReceiverStream::new(d_up_rx),
            durable.config().limits,
            Duration::from_secs(5),
        );
        let _ = d_stream.next().await.unwrap().unwrap();
        d_up_tx
            .send(Ok(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Result(pb::ResultChunk {
                    index: 0,
                    data: Bytes::from_static(b"durable-ok"),
                    last: true,
                    ..Default::default()
                })),
            }))
            .await
            .unwrap();
        d_up_tx
            .send(Ok(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Finish(pb::Finish {
                    outcome: Some(pb::finish::Outcome::Succeeded(pb::Succeeded {})),
                    handler_duration_ms: Some(2),
                })),
            }))
            .await
            .unwrap();
        let mut d_finished = false;
        while let Some(item) = d_stream.next().await {
            if let Some(pb::attempt_down::Msg::Finished(fin)) = item.unwrap().msg {
                assert_eq!(fin.status, pb::attempt_finished::Status::Committed as i32);
                d_finished = true;
            }
        }
        assert!(d_finished);
        d_up_tx
            .send(Ok(pb::AttemptUp { msg: None }))
            .await
            .expect("spawned drain keeps inbound open for legacy workers");
        drop(d_up_tx);
        let job = durable.get_job(&submitted.job_id, true).await.unwrap();
        assert_eq!(job.state, crate::runtime::api::JobState::Succeeded);
        durable.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);

        let slow_rt = Runtime::start(RuntimeConfig {
            event_log_max_events: 2,
            ..RuntimeConfig::default()
        })
        .await
        .unwrap();
        let mut s_session = slow_rt
            .open_session(pb::Hello {
                worker_id: "w-slow".into(),
                interfaces: vec!["stream".into()],
                max_concurrency: 2,
                ..Default::default()
            })
            .unwrap();
        let mut spec = JobSpec::default();
        spec.demand.interface = "stream".into();
        let mut execution = slow_rt
            .invoke(InvokeRequest {
                spec,
                ..Default::default()
            })
            .await
            .unwrap();
        let s_assign = loop {
            if let pb::server_message::Msg::Assign(assign) =
                s_session.messages.recv().await.unwrap().msg.unwrap()
            {
                break assign;
            }
        };
        let (s_link, s_resume) = slow_rt
            .open_attempt(&pb::AttemptOpen {
                lease_id: s_assign.lease_id,
                generation: slow_rt.generation(),
                resume_after_sequence: 0,
            })
            .await
            .unwrap();
        let (s_up_tx, s_up_rx) = mpsc::channel::<Result<pb::AttemptUp, Status>>(8);
        let mut s_stream = InlineAttemptStream::new(
            pb::AttemptOpened {
                resume_from_sequence: s_resume,
                terminal_replay: false,
            },
            slow_rt.clone(),
            s_link,
            tokio_stream::wrappers::ReceiverStream::new(s_up_rx),
            slow_rt.config().limits,
            Duration::from_secs(5),
        );
        let _ = s_stream.next().await.unwrap().unwrap();
        s_up_tx
            .send(Ok(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Frame(pb::Frame {
                    sequence: 1,
                    data: Bytes::from_static(b"slow-frame"),
                    ..Default::default()
                })),
            }))
            .await
            .unwrap();
        s_up_tx
            .send(Ok(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Finish(pb::Finish {
                    outcome: Some(pb::finish::Outcome::Succeeded(pb::Succeeded {})),
                    handler_duration_ms: Some(1),
                })),
            }))
            .await
            .unwrap();
        drop(s_up_tx);

        assert!(
            tokio::time::timeout(Duration::from_millis(50), s_stream.next())
                .await
                .is_err()
        );
        let consumer = tokio::spawn(async move {
            let mut saw_output = false;
            while let Some(ev) = execution.next().await {
                if let crate::runtime::api::EventKind::Output { data, .. } = ev.unwrap().kind {
                    assert_eq!(data.as_ref(), b"slow-frame");
                    saw_output = true;
                }
            }
            saw_output
        });
        let mut s_finished = false;
        while let Some(item) = tokio::time::timeout(Duration::from_secs(2), s_stream.next())
            .await
            .expect("slow frame should unblock after consumer reads")
        {
            if let Some(pb::attempt_down::Msg::Finished(fin)) = item.unwrap().msg {
                assert_eq!(fin.status, pb::attempt_finished::Status::Committed as i32);
                s_finished = true;
            }
        }
        assert!(s_finished);
        assert!(consumer.await.unwrap());
        slow_rt.shutdown().await;
    }

    #[tokio::test]
    async fn inline_attempt_stream_batches_burst_frames_with_mid_batch_backpressure_and_finish() {
        use crate::runtime::api::{EventKind, InvokeRequest, JobState};

        let runtime = Runtime::start(RuntimeConfig {
            event_log_max_events: 6,
            ..RuntimeConfig::default()
        })
        .await
        .unwrap();
        let mut session = runtime
            .open_session(pb::Hello {
                worker_id: "w-batch".into(),
                interfaces: vec!["stream".into()],
                max_concurrency: 4,
                ..Default::default()
            })
            .unwrap();
        let limits = runtime.config().limits;

        async fn open_attempt(
            runtime: &Runtime,
            session: &mut crate::runtime::worker::SessionHandle,
            limits: Limits,
        ) -> (
            String,
            crate::runtime::api::Execution,
            mpsc::Sender<Result<pb::AttemptUp, Status>>,
            InlineAttemptStream<
                tokio_stream::wrappers::ReceiverStream<Result<pb::AttemptUp, Status>>,
            >,
        ) {
            let mut spec = JobSpec::default();
            spec.demand.interface = "stream".into();
            let execution = runtime
                .invoke(InvokeRequest {
                    spec,
                    ..Default::default()
                })
                .await
                .unwrap();
            let job_id = execution.job_id().to_owned();
            let assign = loop {
                if let pb::server_message::Msg::Assign(assign) =
                    session.messages.recv().await.unwrap().msg.unwrap()
                {
                    break assign;
                }
            };
            let (link, resume_from) = runtime
                .open_attempt(&pb::AttemptOpen {
                    lease_id: assign.lease_id,
                    generation: runtime.generation(),
                    resume_after_sequence: 0,
                })
                .await
                .unwrap();
            let (up_tx, up_rx) = mpsc::channel::<Result<pb::AttemptUp, Status>>(32);
            let mut stream = InlineAttemptStream::new(
                pb::AttemptOpened {
                    resume_from_sequence: resume_from,
                    terminal_replay: false,
                },
                runtime.clone(),
                link,
                tokio_stream::wrappers::ReceiverStream::new(up_rx),
                limits,
                Duration::from_secs(5),
            );
            let opened = stream.next().await.unwrap().unwrap();
            assert!(matches!(opened.msg, Some(pb::attempt_down::Msg::Opened(_))));
            (job_id, execution, up_tx, stream)
        }

        let (job_id, mut execution, up_tx, mut stream) =
            open_attempt(&runtime, &mut session, limits).await;
        for seq in 1..=10u64 {
            up_tx
                .try_send(Ok(pb::AttemptUp {
                    msg: Some(pb::attempt_up::Msg::Frame(pb::Frame {
                        sequence: seq,
                        data: Bytes::from(format!("frame-{seq}")),
                        ..Default::default()
                    })),
                }))
                .unwrap();
        }
        up_tx
            .try_send(Ok(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Finish(pb::Finish {
                    outcome: Some(pb::finish::Outcome::Succeeded(pb::Succeeded {})),
                    handler_duration_ms: Some(3),
                })),
            }))
            .unwrap();
        drop(up_tx);

        assert!(
            tokio::time::timeout(Duration::from_millis(50), stream.next())
                .await
                .is_err()
        );
        assert_eq!(
            runtime.get_job(&job_id, false).await.unwrap().state,
            JobState::Running
        );

        let consumer = tokio::spawn(async move {
            let mut outputs = Vec::new();
            let mut finished_state = None;
            while let Some(ev) = execution.next().await {
                match ev.unwrap().kind {
                    EventKind::Output { data, .. } => {
                        assert!(finished_state.is_none());
                        outputs.push(String::from_utf8(data.to_vec()).unwrap());
                    }
                    EventKind::Finished { state, .. } => {
                        finished_state = Some(state);
                    }
                    _ => {}
                }
            }
            (outputs, finished_state)
        });

        let mut last_ack = 0u64;
        let mut saw_finished = false;
        while let Some(item) = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("batched stream should finish once consumer drains")
        {
            match item.unwrap().msg {
                Some(pb::attempt_down::Msg::Ack(ack)) => {
                    assert!(ack.up_to_sequence >= last_ack && ack.up_to_sequence <= 10);
                    last_ack = ack.up_to_sequence;
                }
                Some(pb::attempt_down::Msg::Finished(fin)) => {
                    assert_eq!(fin.status, pb::attempt_finished::Status::Committed as i32);
                    saw_finished = true;
                }
                other => panic!("unexpected down message: {other:?}"),
            }
        }
        assert!(saw_finished);
        let (outputs, finished_state) = consumer.await.unwrap();
        let expected: Vec<String> = (1..=10).map(|seq| format!("frame-{seq}")).collect();
        assert_eq!(outputs, expected);
        assert_eq!(finished_state, Some(JobState::Succeeded));

        let (_, mut dup_exec, dup_tx, mut dup_stream) =
            open_attempt(&runtime, &mut session, limits).await;
        for (seq, label) in [(1, "d1"), (2, "d2"), (2, "d2-dup"), (3, "d3")] {
            dup_tx
                .try_send(Ok(pb::AttemptUp {
                    msg: Some(pb::attempt_up::Msg::Frame(pb::Frame {
                        sequence: seq,
                        data: Bytes::from_static(label.as_bytes()),
                        ..Default::default()
                    })),
                }))
                .unwrap();
        }
        dup_tx
            .try_send(Ok(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Finish(pb::Finish {
                    outcome: Some(pb::finish::Outcome::Succeeded(pb::Succeeded {})),
                    handler_duration_ms: Some(1),
                })),
            }))
            .unwrap();
        drop(dup_tx);

        let mut dup_finished = false;
        while let Some(item) = dup_stream.next().await {
            if let Some(pb::attempt_down::Msg::Finished(fin)) = item.unwrap().msg {
                assert_eq!(fin.status, pb::attempt_finished::Status::Committed as i32);
                dup_finished = true;
            }
        }
        assert!(dup_finished);
        let mut dup_outputs = Vec::new();
        while let Some(ev) = dup_exec.next().await {
            if let EventKind::Output { data, .. } = ev.unwrap().kind {
                dup_outputs.push(String::from_utf8(data.to_vec()).unwrap());
            }
        }
        assert_eq!(dup_outputs, vec!["d1", "d2", "d3"]);

        let (_, mut ooo_exec, ooo_tx, mut ooo_stream) =
            open_attempt(&runtime, &mut session, limits).await;
        for (seq, label) in [(1, "o1"), (2, "o2"), (5, "o5")] {
            ooo_tx
                .try_send(Ok(pb::AttemptUp {
                    msg: Some(pb::attempt_up::Msg::Frame(pb::Frame {
                        sequence: seq,
                        data: Bytes::from_static(label.as_bytes()),
                        ..Default::default()
                    })),
                }))
                .unwrap();
        }
        drop(ooo_tx);

        let err = ooo_stream.next().await.unwrap().unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        let mut ooo_outputs = Vec::new();
        while ooo_outputs.len() < 2 {
            let ev = tokio::time::timeout(Duration::from_secs(1), ooo_exec.next())
                .await
                .expect("already-appended frames before out-of-order error must wake consumer")
                .unwrap()
                .unwrap();
            if let EventKind::Output { data, .. } = ev.kind {
                ooo_outputs.push(String::from_utf8(data.to_vec()).unwrap());
            }
        }
        assert_eq!(ooo_outputs, vec!["o1", "o2"]);
        drop(ooo_exec);

        runtime.shutdown().await;
    }
}
