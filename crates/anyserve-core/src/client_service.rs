#![allow(
    clippy::result_large_err,
    reason = "tonic::Status is the transport error type"
)]
//! Protocol adapter for native clients. State transitions belong to Runtime.

use std::borrow::Cow;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};
use std::time::Duration;

use anyserve_proto::v2::{self as pb, client_client::ClientClient, client_server::Client};
use futures::{Stream, StreamExt};
use pin_project_lite::pin_project;
use tonic::metadata::AsciiMetadataKey;
use tonic::transport::Channel;
use tonic::{Request, Response, Status, Streaming};

use crate::auth::{
    AuthPolicy, DEFAULT_NAMESPACE, INVALIDATED_TOKEN_MESSAGE, NAMESPACE_HEADER, Principal,
    validate_namespace, wait_optional_credential_invalidated,
};
use crate::grpc_forward::{self, ChannelPool};
use crate::router::RuntimeRouter;
use crate::runtime::{Runtime, api};

static NAMESPACE_HEADER_KEY: LazyLock<AsciiMetadataKey> =
    LazyLock::new(|| AsciiMetadataKey::from_static(NAMESPACE_HEADER));

fn request_namespace<T>(request: &Request<T>) -> Result<Cow<'_, str>, Status> {
    if let Some(principal) = request.extensions().get::<Principal>() {
        return Ok(Cow::Borrowed(principal.namespace.as_str()));
    }
    match request
        .metadata()
        .get(&*NAMESPACE_HEADER_KEY)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(ns) => validate_namespace(ns).map(Cow::Borrowed),
        None => Ok(Cow::Borrowed(DEFAULT_NAMESPACE)),
    }
}

fn merge_grpc_trace_headers(
    spec: Option<&mut pb::JobSpec>,
    headers: &tonic::metadata::MetadataMap,
) {
    if !headers.is_empty()
        && let Some(spec) = spec
    {
        crate::trace::merge_grpc_trace_headers_into_proto(&mut spec.metadata, headers);
    }
}

enum RouteTarget {
    Local {
        namespace: Cow<'static, str>,
        runtime: Runtime,
    },
    Forward {
        endpoint: String,
        client: ClientClient<Channel>,
    },
}

#[derive(Clone)]
pub struct ClientGrpcService {
    router: RuntimeRouter,
    channels: ChannelPool,
}
impl ClientGrpcService {
    pub fn new(runtime: Runtime) -> Self {
        Self::from_router(RuntimeRouter::single(runtime))
    }

    pub fn from_router(router: RuntimeRouter) -> Self {
        Self {
            router,
            channels: ChannelPool::default(),
        }
    }

    fn route<T>(
        &self,
        request: &Request<T>,
    ) -> impl std::future::Future<Output = Result<RouteTarget, Status>> + Send + '_ {
        let resolved = request_namespace(request).map(|ns| {
            let namespace = if ns == DEFAULT_NAMESPACE {
                Cow::Borrowed(DEFAULT_NAMESPACE)
            } else {
                Cow::Owned(ns.into_owned())
            };
            let runtime = self.router.runtime_for_namespace(&namespace);
            let standby_hop = (!runtime.is_leader_active())
                .then(|| grpc_forward::has_forward_hop(request.metadata()));
            (namespace, runtime, standby_hop)
        });
        async move {
            let (namespace, runtime, standby_hop) = resolved?;
            let Some(has_hop) = standby_hop else {
                return Ok(RouteTarget::Local { namespace, runtime });
            };
            match grpc_forward::standby_leader_channel(&self.channels, &runtime, has_hop).await? {
                Some((endpoint, channel)) => Ok(RouteTarget::Forward {
                    endpoint,
                    client: grpc_forward::client(channel),
                }),
                None => Ok(RouteTarget::Local { namespace, runtime }),
            }
        }
    }
    async fn dispatch_unary<Req, Resp, Fwd, FwdFut, Loc, LocFut>(
        &self,
        request: Request<Req>,
        forward: Fwd,
        local: Loc,
    ) -> Result<Response<Resp>, Status>
    where
        Fwd: FnOnce(ClientClient<Channel>, Request<Req>) -> FwdFut,
        FwdFut: std::future::Future<Output = Result<Response<Resp>, Status>>,
        Loc: FnOnce(Runtime, Cow<'static, str>, Request<Req>) -> LocFut,
        LocFut: std::future::Future<Output = Result<Resp, Status>>,
    {
        match self.route(&request).await? {
            RouteTarget::Forward { endpoint, client } => self.channels.finish(
                &endpoint,
                forward(client, grpc_forward::forwarded_request(request)).await,
            ),
            RouteTarget::Local { namespace, runtime } => {
                local(runtime, namespace, request).await.map(Response::new)
            }
        }
    }
}

type BoxedEventStream = Pin<Box<dyn Stream<Item = Result<pb::ExecutionEvent, Status>> + Send>>;

pin_project! {
    /// Direct `Stream` for non-streaming-input invocations without expiring
    /// bearer credentials: avoids `async_stream` and `tokio::select!` overhead
    /// per output frame while preserving `CancelOnDrop` and unexpected-input checks.
    struct DirectInvokeStream {
        execution: api::Execution,
        incoming: Option<Streaming<pb::InvokeRequest>>,
        done: bool,
    }
}

impl Stream for DirectInvokeStream {
    type Item = Result<pb::ExecutionEvent, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        if *this.done {
            return Poll::Ready(None);
        }
        if let Some(incoming) = this.incoming.as_mut() {
            match Pin::new(incoming).poll_next(cx) {
                Poll::Ready(Some(Ok(_))) => {
                    *this.done = true;
                    return Poll::Ready(Some(Err(Status::invalid_argument(
                        "unexpected invocation input message",
                    ))));
                }
                Poll::Ready(Some(Err(status))) => {
                    *this.done = true;
                    return Poll::Ready(Some(Err(status)));
                }
                Poll::Ready(None) => {
                    *this.incoming = None;
                }
                Poll::Pending => {}
            }
        }
        match this.execution.poll_next_proto(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(event))) => {
                if matches!(event.event, Some(pb::execution_event::Event::Finished(_))) {
                    *this.done = true;
                }
                Poll::Ready(Some(Ok(event)))
            }
            Poll::Ready(Some(Err(err))) => {
                *this.done = true;
                Poll::Ready(Some(Err(err.into())))
            }
            Poll::Ready(None) => {
                *this.done = true;
                Poll::Ready(Some(Err(Status::unavailable(
                    "execution ended without a terminal event",
                ))))
            }
        }
    }
}

pin_project! {
    #[project = InvokeResponseProj]
    enum InvokeResponseInner {
        Direct {
            #[pin]
            stream: DirectInvokeStream,
        },
        Forwarded {
            #[pin]
            stream: Streaming<pb::ExecutionEvent>,
        },
        Boxed {
            #[pin]
            stream: BoxedEventStream,
        },
    }
}

pin_project! {
    pub struct InvokeResponseStream {
        #[pin]
        inner: InvokeResponseInner,
    }
}

impl Stream for InvokeResponseStream {
    type Item = Result<pb::ExecutionEvent, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.project().inner.project() {
            InvokeResponseProj::Direct { stream } => stream.poll_next(cx),
            InvokeResponseProj::Forwarded { stream } => stream.poll_next(cx),
            InvokeResponseProj::Boxed { stream } => stream.poll_next(cx),
        }
    }
}

pin_project! {
    #[project = WatchResponseProj]
    enum WatchResponseInner {
        Direct {
            stream: api::EventStream,
        },
        Forwarded {
            #[pin]
            stream: Streaming<pb::ExecutionEvent>,
        },
        Boxed {
            #[pin]
            stream: BoxedEventStream,
        },
    }
}

pin_project! {
    pub struct WatchResponseStream {
        #[pin]
        inner: WatchResponseInner,
    }
}

impl Stream for WatchResponseStream {
    type Item = Result<pb::ExecutionEvent, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.project().inner.project() {
            WatchResponseProj::Direct { stream } => stream
                .poll_next_proto(cx)
                .map(|opt| opt.map(|res| res.map_err(Status::from))),
            WatchResponseProj::Forwarded { stream } => stream.poll_next(cx),
            WatchResponseProj::Boxed { stream } => stream.poll_next(cx),
        }
    }
}

#[tonic::async_trait]
impl Client for ClientGrpcService {
    async fn submit(
        &self,
        request: Request<pb::SubmitRequest>,
    ) -> Result<Response<pb::SubmitResponse>, Status> {
        self.dispatch_unary(
            request,
            |mut client, req| async move { client.submit(req).await },
            |runtime, namespace, req| async move {
                let (headers, _, mut inner) = req.into_parts();
                merge_grpc_trace_headers(inner.spec.as_mut(), &headers);
                submit_request(&runtime, namespace, inner).await
            },
        )
        .await
    }

    type InvokeStream = InvokeResponseStream;
    async fn invoke(
        &self,
        request: Request<Streaming<pb::InvokeRequest>>,
    ) -> Result<Response<Self::InvokeStream>, Status> {
        let (namespace, runtime) = match self.route(&request).await? {
            RouteTarget::Forward {
                endpoint,
                mut client,
            } => {
                let response = self.channels.finish(
                    &endpoint,
                    client
                        .invoke(grpc_forward::forward_stream(request, true))
                        .await,
                )?;
                return Ok(Response::new(InvokeResponseStream {
                    inner: InvokeResponseInner::Forwarded {
                        stream: response.into_inner(),
                    },
                }));
            }
            RouteTarget::Local { namespace, runtime } => (namespace, runtime),
        };
        let principal = request.extensions().get::<Principal>().cloned();
        let auth = request.extensions().get::<Arc<AuthPolicy>>().cloned();
        let (headers, _, mut incoming) = request.into_parts();
        let timeout = runtime.config().heartbeat_timeout;
        let first = crate::worker_service::next_message_with_timeout(&mut incoming, timeout)
            .await
            .map_err(|_| Status::deadline_exceeded("no invocation Start received"))?;
        let mut start = match first?.and_then(|message| message.msg) {
            Some(pb::invoke_request::Msg::Start(start)) => start,
            _ => {
                return Err(Status::invalid_argument(
                    "first invocation message must be Start",
                ));
            }
        };
        if let (Some(auth), Some(principal)) = (auth.as_deref(), principal.as_ref()) {
            auth.check_principal(principal)?;
        }
        merge_grpc_trace_headers(start.spec.as_mut(), &headers);
        let mut execution = start_invoke(&runtime, namespace, start).await?;
        let input = execution.take_input();
        let has_credential_expiry = auth.is_some()
            && principal
                .as_ref()
                .is_some_and(|p| p.jti.is_some() || p.exp.is_some());
        if input.is_none() && !has_credential_expiry {
            return Ok(Response::new(InvokeResponseStream {
                inner: InvokeResponseInner::Direct {
                    stream: DirectInvokeStream {
                        execution,
                        incoming: Some(incoming),
                        done: false,
                    },
                },
            }));
        }
        let stream = async_stream::try_stream! {
            // Execution owns the cancellation guard. Its Drop runs even if the
            // HTTP/2 caller disappears before this generator is first polled.
            let pump = pump_input(incoming, input);
            let invalidated = wait_optional_credential_invalidated(auth.as_deref(), principal.as_ref());
            tokio::pin!(pump);
            tokio::pin!(invalidated);
            let mut input_done = false;
            loop {
                enum Next {
                    Invalidated,
                    Input(Result<(), Status>),
                    Event(Option<Result<api::ExecutionEvent, crate::error::RuntimeError>>),
                }
                let next = tokio::select! {
                    biased;
                    _ = &mut invalidated => Next::Invalidated,
                    result = &mut pump, if !input_done => Next::Input(result),
                    next = execution.next() => Next::Event(next),
                };
                match next {
                    Next::Invalidated => {
                        if let Some(auth) = &auth {
                            auth.record_rejection();
                        }
                        Err(Status::unauthenticated(INVALIDATED_TOKEN_MESSAGE))?;
                    }
                    Next::Input(result) => { result?; input_done = true; }
                    Next::Event(next) => {
                        let event = next.ok_or_else(|| Status::unavailable("execution ended without a terminal event"))??;
                        let terminal = matches!(event.kind, api::EventKind::Finished { .. });
                        yield event_to_proto(event);
                        if terminal { break; }
                    }
                }
            }
        };
        Ok(Response::new(InvokeResponseStream {
            inner: InvokeResponseInner::Boxed {
                stream: Box::pin(stream),
            },
        }))
    }

    type WatchStream = WatchResponseStream;
    async fn watch(
        &self,
        request: Request<pb::WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let (namespace, runtime) = match self.route(&request).await? {
            RouteTarget::Forward {
                endpoint,
                mut client,
            } => {
                let response = self.channels.finish(
                    &endpoint,
                    client.watch(grpc_forward::forwarded_request(request)).await,
                )?;
                return Ok(Response::new(WatchResponseStream {
                    inner: WatchResponseInner::Forwarded {
                        stream: response.into_inner(),
                    },
                }));
            }
            RouteTarget::Local { namespace, runtime } => (namespace, runtime),
        };
        let principal = request.extensions().get::<Principal>().cloned();
        let auth = request.extensions().get::<Arc<AuthPolicy>>().cloned();
        if let (Some(auth), Some(principal)) = (auth.as_deref(), principal.as_ref()) {
            auth.check_principal(principal)?;
        }
        let request = request.into_inner();
        let mut events = runtime.watch_in(&namespace, &request.job_id, request.after_sequence)?;
        if let (Some(auth), Some(principal)) = (auth, principal)
            && (principal.jti.is_some() || principal.exp.is_some())
        {
            let stream = async_stream::stream! {
                let invalidated = crate::auth::wait_credential_invalidated(&auth, &principal);
                tokio::pin!(invalidated);
                loop {
                    tokio::select! {
                        biased;
                        _ = &mut invalidated => {
                            auth.record_rejection();
                            yield Err(Status::unauthenticated(INVALIDATED_TOKEN_MESSAGE));
                            break;
                        }
                        next = events.next() => match next {
                            Some(Ok(event)) => yield Ok(event_to_proto(event)),
                            Some(Err(err)) => {
                                yield Err(Status::from(err));
                                break;
                            }
                            None => break,
                        }
                    }
                }
            };
            return Ok(Response::new(WatchResponseStream {
                inner: WatchResponseInner::Boxed {
                    stream: Box::pin(stream),
                },
            }));
        }
        Ok(Response::new(WatchResponseStream {
            inner: WatchResponseInner::Direct { stream: events },
        }))
    }

    async fn get_job(
        &self,
        request: Request<pb::GetJobRequest>,
    ) -> Result<Response<pb::Job>, Status> {
        self.dispatch_unary(
            request,
            |mut client, req| async move { client.get_job(req).await },
            |runtime, namespace, req| async move {
                get_job_request(&runtime, &namespace, req.into_inner()).await
            },
        )
        .await
    }
    async fn cancel(
        &self,
        request: Request<pb::CancelRequest>,
    ) -> Result<Response<pb::Job>, Status> {
        self.dispatch_unary(
            request,
            |mut client, req| async move { client.cancel(req).await },
            |runtime, namespace, req| async move {
                cancel_request(&runtime, &namespace, req.into_inner()).await
            },
        )
        .await
    }
    async fn list_jobs(
        &self,
        request: Request<pb::ListJobsRequest>,
    ) -> Result<Response<pb::ListJobsResponse>, Status> {
        self.dispatch_unary(
            request,
            |mut client, req| async move { client.list_jobs(req).await },
            |runtime, namespace, req| async move {
                list_jobs_request(&runtime, namespace, req.into_inner()).await
            },
        )
        .await
    }
}

pub(crate) async fn submit_request(
    runtime: &Runtime,
    namespace: impl Into<Cow<'static, str>>,
    request: pb::SubmitRequest,
) -> Result<pb::SubmitResponse, Status> {
    let namespace = namespace.into();
    let namespace = (namespace.as_ref() != DEFAULT_NAMESPACE).then(|| namespace.into_owned());
    let conflict = match pb::ConflictPolicy::try_from(request.conflict_policy) {
        Ok(pb::ConflictPolicy::Fail) => api::ConflictPolicy::Fail,
        Ok(pb::ConflictPolicy::UseExisting | pb::ConflictPolicy::Unspecified) => {
            api::ConflictPolicy::UseExisting
        }
        Err(_) => return Err(Status::invalid_argument("unknown conflict policy")),
    };
    let result = runtime
        .submit(api::SubmitRequest {
            job_id: nonempty(request.job_id),
            namespace,
            conflict,
            spec: spec_from_proto(
                request
                    .spec
                    .ok_or_else(|| Status::invalid_argument("spec is required"))?,
            )?,
        })
        .await?;
    Ok(pb::SubmitResponse {
        job: Some(job_to_proto(result.job)),
        created: result.created,
    })
}

pub(crate) async fn start_invoke(
    runtime: &Runtime,
    namespace: impl Into<Cow<'static, str>>,
    start: pb::InvokeStart,
) -> Result<api::Execution, Status> {
    let namespace = namespace.into();
    let namespace = (namespace.as_ref() != DEFAULT_NAMESPACE).then(|| namespace.into_owned());
    Ok(runtime
        .invoke(api::InvokeRequest {
            namespace,
            spec: spec_from_proto(
                start
                    .spec
                    .ok_or_else(|| Status::invalid_argument("spec is required"))?,
            )?,
            input: if start.streaming_input {
                api::InputMode::Streaming
            } else {
                api::InputMode::Complete
            },
        })
        .await?)
}

pub(crate) async fn get_job_request(
    runtime: &Runtime,
    namespace: &str,
    request: pb::GetJobRequest,
) -> Result<pb::Job, Status> {
    Ok(job_to_proto(
        runtime
            .get_job_in(namespace, &request.job_id, request.include_outputs)
            .await?,
    ))
}

pub(crate) async fn cancel_request(
    runtime: &Runtime,
    namespace: &str,
    request: pb::CancelRequest,
) -> Result<pb::Job, Status> {
    Ok(job_to_proto(
        runtime
            .cancel_in(namespace, &request.job_id, request.reason)
            .await?,
    ))
}

pub(crate) async fn list_jobs_request(
    runtime: &Runtime,
    namespace: impl Into<Cow<'static, str>>,
    request: pb::ListJobsRequest,
) -> Result<pb::ListJobsResponse, Status> {
    let states = request
        .states
        .into_iter()
        .map(state_from_proto)
        .collect::<Result<_, _>>()?;
    let page = runtime
        .list_jobs(api::JobFilter {
            states,
            limit: request.limit as usize,
            page_token: nonempty(request.page_token),
            interface: None,
            namespace: Some(namespace.into().into_owned()),
        })
        .await?;
    Ok(pb::ListJobsResponse {
        jobs: page.jobs.into_iter().map(job_to_proto).collect(),
        next_page_token: page.next_page_token.unwrap_or_default(),
    })
}

pub(crate) async fn handle_invoke_message(
    message: pb::InvokeRequest,
    input: &Option<api::InputSink>,
    ended: &mut bool,
) -> Result<(), Status> {
    match (message.msg, input, *ended) {
        (Some(pb::invoke_request::Msg::Input(chunk)), Some(input), false) => {
            input
                .send(chunk.data, chunk.metadata.into_iter().collect())
                .await?;
            Ok(())
        }
        (Some(pb::invoke_request::Msg::InputEnd(_)), Some(input), false) => {
            input.finish().await?;
            *ended = true;
            Ok(())
        }
        _ => Err(Status::invalid_argument(
            "unexpected invocation input message",
        )),
    }
}

async fn pump_input(
    mut incoming: Streaming<pb::InvokeRequest>,
    input: Option<api::InputSink>,
) -> Result<(), Status> {
    let mut ended = input.is_none();
    while let Some(message) = incoming.message().await? {
        handle_invoke_message(message, &input, &mut ended).await?;
    }
    if !ended {
        return Err(Status::invalid_argument(
            "streaming input ended without InputEnd",
        ));
    }
    Ok(())
}

pub fn spec_from_proto(spec: pb::JobSpec) -> Result<api::JobSpec, Status> {
    let demand = spec
        .demand
        .ok_or_else(|| Status::invalid_argument("demand is required"))?;
    let policy = spec.policy.unwrap_or_default();
    let durability = match pb::Durability::try_from(policy.durability) {
        Ok(pb::Durability::Unspecified) => None,
        Ok(pb::Durability::Ephemeral) => Some(api::Durability::Ephemeral),
        Ok(pb::Durability::Durable) => Some(api::Durability::Durable),
        Err(_) => return Err(Status::invalid_argument("unknown durability")),
    };
    Ok(api::JobSpec {
        demand: api::Demand {
            interface: demand.interface,
            required_attributes: demand.required_attributes.into_iter().collect(),
            preferred_attributes: demand.preferred_attributes.into_iter().collect(),
            required_capacity: demand.required_capacity.into_iter().collect(),
            affinity_key: demand.affinity_key,
        },
        inputs: spec
            .inputs
            .into_iter()
            .map(object_from_proto)
            .collect::<Result<_, _>>()?,
        params: spec.params,
        metadata: spec.metadata.into_iter().collect(),
        policy: api::ExecutionPolicy {
            durability,
            priority: policy.priority,
            queue_timeout: milliseconds(policy.queue_timeout_ms),
            execution_timeout: milliseconds(policy.execution_timeout_ms),
            total_timeout: milliseconds(policy.total_timeout_ms),
            spillover_after: milliseconds(policy.spillover_after_ms),
            max_attempts: (policy.max_attempts > 0).then_some(policy.max_attempts),
            fairness_key: policy.fairness_key,
            concurrency_key: policy.concurrency_key,
        },
    })
}

pub fn object_from_proto(object: pb::Object) -> Result<api::Object, Status> {
    let metadata = object.metadata.into_iter().collect();
    match object.body {
        Some(pb::object::Body::Inline(data)) => Ok(api::Object::Inline { data, metadata }),
        Some(pb::object::Body::Uri(uri)) => Ok(api::Object::Uri { uri, metadata }),
        None => Err(Status::invalid_argument("object body is required")),
    }
}
pub fn object_to_proto(object: api::Object) -> pb::Object {
    match object {
        api::Object::Inline { data, metadata } => pb::Object {
            body: Some(pb::object::Body::Inline(data)),
            metadata: metadata.into_iter().collect(),
        },
        api::Object::Uri { uri, metadata } => pb::Object {
            body: Some(pb::object::Body::Uri(uri)),
            metadata: metadata.into_iter().collect(),
        },
    }
}
pub fn job_to_proto(job: api::JobView) -> pb::Job {
    pb::Job {
        job_id: job.job_id,
        namespace: job.namespace,
        state: state_to_proto(job.state),
        durability: match job.durability {
            api::Durability::Ephemeral => pb::Durability::Ephemeral as i32,
            api::Durability::Durable => pb::Durability::Durable as i32,
        },
        interface: job.interface,
        attempt_count: job.attempt_count,
        current_attempt_id: job.current_attempt_id.unwrap_or_default(),
        current_worker_id: job.current_worker_id.unwrap_or_default(),
        created_at_ms: job.created_at_ms,
        updated_at_ms: job.updated_at_ms,
        error: job.error.map(error_to_proto),
        outputs: job
            .outputs
            .unwrap_or_default()
            .into_iter()
            .map(object_to_proto)
            .collect(),
        metadata: job.metadata.into_iter().collect(),
        spec_hash: job.spec_hash,
    }
}
pub fn event_to_proto(event: api::ExecutionEvent) -> pb::ExecutionEvent {
    let kind = match event.kind {
        api::EventKind::Accepted => pb::execution_event::Event::Accepted(pb::Accepted {}),
        api::EventKind::Assigned {
            worker_id,
            attempt_number,
        } => pb::execution_event::Event::Assigned(pb::Assigned {
            worker_id,
            attempt_number,
        }),
        api::EventKind::Output {
            data,
            metadata,
            progress,
        } => pb::execution_event::Event::Output(pb::Output {
            data,
            metadata: metadata.into_iter().collect(),
            progress,
        }),
        api::EventKind::AttemptRestarted {
            previous_attempt_id,
            reason,
        } => pb::execution_event::Event::AttemptRestarted(pb::AttemptRestarted {
            previous_attempt_id,
            reason: Some(error_to_proto(reason)),
        }),
        api::EventKind::Finished {
            state,
            outputs,
            error,
            ..
        } => pb::execution_event::Event::Finished(pb::ExecutionFinished {
            state: state_to_proto(state),
            outputs: outputs.into_iter().map(object_to_proto).collect(),
            error: error.map(error_to_proto),
        }),
    };
    pb::ExecutionEvent {
        job_id: event.job_id,
        sequence: event.sequence,
        attempt_id: event.attempt_id.unwrap_or_default(),
        at_ms: event.at_ms,
        event: Some(kind),
    }
}
pub fn error_to_proto(error: api::ErrorInfo) -> pb::ErrorInfo {
    pb::ErrorInfo {
        code: error.code,
        message: error.message,
        retryable: error.retryable,
    }
}
pub(crate) fn state_to_proto(state: api::JobState) -> i32 {
    (match state {
        api::JobState::Queued => pb::JobState::Queued,
        api::JobState::Running => pb::JobState::Running,
        api::JobState::Succeeded => pb::JobState::Succeeded,
        api::JobState::Failed => pb::JobState::Failed,
        api::JobState::Cancelled => pb::JobState::Cancelled,
    }) as i32
}
fn state_from_proto(state: i32) -> Result<api::JobState, Status> {
    Ok(match pb::JobState::try_from(state) {
        Ok(pb::JobState::Queued) => api::JobState::Queued,
        Ok(pb::JobState::Running) => api::JobState::Running,
        Ok(pb::JobState::Succeeded) => api::JobState::Succeeded,
        Ok(pb::JobState::Failed) => api::JobState::Failed,
        Ok(pb::JobState::Cancelled) => api::JobState::Cancelled,
        _ => return Err(Status::invalid_argument("unknown job state")),
    })
}
fn nonempty(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}
fn milliseconds(value: u64) -> Option<Duration> {
    (value > 0).then(|| Duration::from_millis(value))
}
