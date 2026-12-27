#![allow(
    clippy::result_large_err,
    reason = "tonic::Status is the transport error type"
)]
//! Single-port HTTP + WebSocket Protobuf transport adapter (`/rpc/v2/*` and `/ws/v2/*`).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use anyserve_proto::v2 as pb;
pub use anyserve_proto::wire::GRPC_CODE_HEADER;
use anyserve_proto::wire::{
    ERROR_HEADER, LEADER_HEADER, PROTOBUF_CONTENT_TYPE, RPC_CLIENT_CANCEL_PATH,
    RPC_CLIENT_EXECUTE_PATH, RPC_CLIENT_GET_JOB_PATH, RPC_CLIENT_LIST_JOBS_PATH,
    RPC_CLIENT_SUBMIT_PATH, WS_CLIENT_INVOKE_PATH, WS_CLIENT_WATCH_PATH, WS_ERR_TAG,
    WS_MAX_FRAME_SIZE, WS_MSG_TAG, WS_WORKER_ATTEMPT_PATH, WS_WORKER_SESSION_PATH,
    grpc_code_to_http_status,
};
use axum::Router;
use axum::body::Bytes;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::http::header::{self, HeaderMap, HeaderName, HeaderValue};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt, Stream, StreamExt};
use prost::Message as ProstMessage;
use tokio::sync::{Notify, mpsc};
use tonic::Status;

use crate::auth::{
    AuthPolicy, INVALIDATED_TOKEN_MESSAGE, Principal, Role, wait_credential_invalidated,
};
use crate::client_service::{
    cancel_request, event_to_proto, get_job_request, handle_invoke_message, list_jobs_request,
    start_invoke, submit_request,
};
use crate::error::ErrorKind;
use crate::router::RuntimeRouter;
use crate::runtime::worker::{AttemptLink, WorkerOpenError};
use crate::runtime::{Runtime, api};
use crate::worker_service::{down, finished, receive_uploads, send_inputs};

const WS_WATCH_MAX_BYTES: usize = 16 * 1024;
const WS_ATTEMPT_INBOUND_SLOTS: usize = 16;
const WS_PING_INTERVAL: Duration = Duration::from_secs(30);

type WsTx = SplitSink<WebSocket, Message>;
type WsRx = SplitStream<WebSocket>;

#[derive(Clone)]
struct HttpWsState {
    router: RuntimeRouter,
    auth: Arc<AuthPolicy>,
    ping_interval: Duration,
}

pub fn router(runtime: Runtime, auth: Arc<AuthPolicy>) -> Router<()> {
    router_from_router(RuntimeRouter::single(runtime), auth)
}

pub fn router_from_router(router: RuntimeRouter, auth: Arc<AuthPolicy>) -> Router<()> {
    router_with_ping_interval(router, auth, WS_PING_INTERVAL)
}

fn router_with_ping_interval(
    router: RuntimeRouter,
    auth: Arc<AuthPolicy>,
    ping_interval: Duration,
) -> Router<()> {
    let state = HttpWsState {
        router,
        auth,
        ping_interval,
    };
    let unary = Router::new()
        .route(RPC_CLIENT_SUBMIT_PATH, post(rpc_submit))
        .route(RPC_CLIENT_EXECUTE_PATH, post(rpc_execute))
        .route(RPC_CLIENT_GET_JOB_PATH, post(rpc_get_job))
        .route(RPC_CLIENT_CANCEL_PATH, post(rpc_cancel))
        .route(RPC_CLIENT_LIST_JOBS_PATH, post(rpc_list_jobs))
        .layer(DefaultBodyLimit::max(anyserve_proto::MAX_MESSAGE_SIZE));
    let ws = Router::new()
        .route(WS_WORKER_SESSION_PATH, get(ws_worker_session))
        .route(WS_WORKER_ATTEMPT_PATH, get(ws_worker_attempt))
        .route(WS_CLIENT_INVOKE_PATH, get(ws_client_invoke))
        .route(WS_CLIENT_WATCH_PATH, get(ws_client_watch));
    unary.merge(ws).with_state(state)
}

fn status_response(status: Status) -> Response {
    let http_status = StatusCode::from_u16(grpc_code_to_http_status(status.code() as i32))
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut response = (http_status, status.message().to_owned()).into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    if let Ok(value) = HeaderValue::from_str(&(status.code() as i32).to_string()) {
        headers.insert(HeaderName::from_static(GRPC_CODE_HEADER), value);
    }
    for name in [ERROR_HEADER, LEADER_HEADER] {
        if let Some(value) = status.metadata().get(name)
            && let Ok(val) = HeaderValue::from_bytes(value.as_bytes())
            && let Ok(header_name) = HeaderName::try_from(name)
        {
            headers.insert(header_name, val);
        }
    }
    response
}

fn merge_http_trace_headers(spec: Option<&mut pb::JobSpec>, headers: &HeaderMap) {
    if let Some(spec) = spec {
        crate::trace::merge_trace_headers_into_proto(&mut spec.metadata, |key| {
            headers.get(key).and_then(|v| v.to_str().ok())
        });
    }
}

fn extract_http_trace_headers(headers: &HeaderMap) -> Vec<(&'static str, String)> {
    api::IDENTITY_EXCLUDED_METADATA_KEYS
        .iter()
        .filter_map(|&key| {
            let val = headers.get(key)?.to_str().ok()?.trim();
            (!val.is_empty() && val.len() <= crate::trace::MAX_TRACE_HEADER_BYTES)
                .then(|| (key, val.to_owned()))
        })
        .collect()
}

async fn handle_unary_client<Req, Resp, F, Fut>(
    state: HttpWsState,
    headers: HeaderMap,
    body: Bytes,
    handler: F,
) -> Response
where
    Req: ProstMessage + Default,
    Resp: ProstMessage,
    F: FnOnce(Runtime, Arc<AuthPolicy>, Principal, HeaderMap, Req) -> Fut,
    Fut: Future<Output = Result<Resp, Status>>,
{
    let principal = match state.auth.verify_client_headers(&headers) {
        Ok(p) => p,
        Err(s) => return status_response(s),
    };
    let runtime = state.router.runtime_for_namespace(&principal.namespace);
    if let Err(err) = runtime.ensure_active_leader() {
        return status_response(err.into());
    }
    let req = match Req::decode(body) {
        Ok(r) => r,
        Err(err) => {
            return status_response(Status::invalid_argument(format!(
                "invalid protobuf request: {err}"
            )));
        }
    };
    match handler(runtime, state.auth, principal, headers, req).await {
        Ok(resp) => {
            let mut out = Vec::with_capacity(resp.encoded_len());
            if let Err(err) = resp.encode(&mut out) {
                return status_response(Status::internal(format!(
                    "encode protobuf response: {err}"
                )));
            }
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, PROTOBUF_CONTENT_TYPE)],
                out,
            )
                .into_response()
        }
        Err(status) => status_response(status),
    }
}

async fn rpc_submit(State(state): State<HttpWsState>, headers: HeaderMap, body: Bytes) -> Response {
    handle_unary_client(
        state,
        headers,
        body,
        |runtime, _auth, principal, headers, mut req: pb::SubmitRequest| async move {
            merge_http_trace_headers(req.spec.as_mut(), &headers);
            submit_request(&runtime, principal.namespace, req).await
        },
    )
    .await
}

async fn rpc_execute(
    State(state): State<HttpWsState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle_unary_client(
        state,
        headers,
        body,
        |runtime, auth, principal, headers, mut start: pb::InvokeStart| async move {
            if start.streaming_input {
                return Err(Status::invalid_argument(
                    "/rpc/v2/client/execute does not accept streaming_input",
                ));
            }
            merge_http_trace_headers(start.spec.as_mut(), &headers);
            let mut execution = start_invoke(&runtime, principal.namespace.clone(), start).await?;
            let invalidated = wait_credential_invalidated(&auth, &principal);
            tokio::pin!(invalidated);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut invalidated => {
                        auth.record_rejection();
                        return Err(Status::unauthenticated(INVALIDATED_TOKEN_MESSAGE));
                    }
                    next = execution.next() => {
                        let event = next.ok_or_else(|| Status::unavailable("execution ended without a terminal event"))??;
                        if matches!(event.kind, api::EventKind::Finished { .. }) {
                            return Ok(event_to_proto(event));
                        }
                    }
                }
            }
        },
    )
    .await
}

async fn rpc_get_job(
    State(state): State<HttpWsState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle_unary_client(
        state,
        headers,
        body,
        |runtime, _, principal, _, req: pb::GetJobRequest| async move {
            get_job_request(&runtime, &principal.namespace, req).await
        },
    )
    .await
}

async fn rpc_cancel(State(state): State<HttpWsState>, headers: HeaderMap, body: Bytes) -> Response {
    handle_unary_client(
        state,
        headers,
        body,
        |runtime, _, principal, _, req: pb::CancelRequest| async move {
            cancel_request(&runtime, &principal.namespace, req).await
        },
    )
    .await
}

async fn rpc_list_jobs(
    State(state): State<HttpWsState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle_unary_client(
        state,
        headers,
        body,
        |runtime, _, principal, _, req: pb::ListJobsRequest| async move {
            list_jobs_request(&runtime, principal.namespace, req).await
        },
    )
    .await
}

fn upgrade_ws<F, Fut>(
    state: HttpWsState,
    headers: &HeaderMap,
    ws: WebSocketUpgrade,
    role: Role,
    limits: impl FnOnce(&Runtime) -> (usize, usize),
    handler: F,
) -> Response
where
    F: FnOnce(Runtime, Arc<AuthPolicy>, Principal, WebSocket, Duration) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let auth_res = match match role {
        Role::Client => state.auth.verify_ws_client_headers(headers),
        Role::Worker => state.auth.verify_ws_worker_headers(headers),
    } {
        Ok(res) => res,
        Err(status) => return status_response(status),
    };
    let runtime = state
        .router
        .runtime_for_namespace(&auth_res.principal.namespace);
    if let Err(err) = runtime.ensure_active_leader() {
        return status_response(err.into());
    }
    let (max_frame, max_message) = limits(&runtime);
    let ws = match auth_res.selected_protocol {
        Some(proto) => ws.protocols([proto]),
        None => ws,
    };
    ws.max_frame_size(max_frame)
        .max_message_size(max_message)
        .on_upgrade(move |socket| {
            handler(
                runtime,
                state.auth,
                auth_res.principal,
                socket,
                state.ping_interval,
            )
        })
}

async fn ws_worker_session(
    State(state): State<HttpWsState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    upgrade_ws(
        state,
        &headers,
        ws,
        Role::Worker,
        |rt| {
            let max = rt.config().limits.max_control_message_bytes as usize;
            (max, max)
        },
        handle_worker_session,
    )
}

async fn ws_worker_attempt(
    State(state): State<HttpWsState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    upgrade_ws(
        state,
        &headers,
        ws,
        Role::Worker,
        |_| (WS_MAX_FRAME_SIZE, anyserve_proto::MAX_MESSAGE_SIZE),
        handle_worker_attempt,
    )
}

async fn ws_client_invoke(
    State(state): State<HttpWsState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let trace_headers = extract_http_trace_headers(&headers);
    upgrade_ws(
        state,
        &headers,
        ws,
        Role::Client,
        |_| (WS_MAX_FRAME_SIZE, anyserve_proto::MAX_MESSAGE_SIZE),
        move |rt, auth, principal, socket, ping| {
            handle_client_invoke(rt, auth, principal, socket, ping, trace_headers)
        },
    )
}

async fn ws_client_watch(
    State(state): State<HttpWsState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    upgrade_ws(
        state,
        &headers,
        ws,
        Role::Client,
        |_| (WS_WATCH_MAX_BYTES, WS_WATCH_MAX_BYTES),
        handle_client_watch,
    )
}

fn new_ping_interval(period: Duration) -> tokio::time::Interval {
    let period = period.max(Duration::from_millis(1));
    let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

async fn send_ping(ws_tx: &mut WsTx) -> bool {
    ws_tx.send(Message::Ping(Vec::new())).await.is_ok()
}

async fn send_ok<M: ProstMessage>(ws_tx: &mut WsTx, msg: &M) -> bool {
    let mut buf = Vec::with_capacity(1 + msg.encoded_len());
    buf.push(WS_MSG_TAG);
    msg.encode(&mut buf).is_ok() && ws_tx.send(Message::Binary(buf)).await.is_ok()
}

async fn send_close(ws_tx: &mut WsTx) {
    let _ = ws_tx.send(Message::Close(None)).await;
    let _ = ws_tx.close().await;
}

async fn send_error_and_close(ws_tx: &mut WsTx, status: &Status) {
    let message = status.message().as_bytes();
    let mut buf = Vec::with_capacity(2 + message.len());
    buf.push(WS_ERR_TAG);
    buf.push((status.code() as i32) as u8);
    buf.extend_from_slice(message);
    let _ = ws_tx.send(Message::Binary(buf)).await;
    send_close(ws_tx).await;
}

enum DecodedFrame<M> {
    Message(M, usize),
    Ignore,
    Closed,
    Error(Status),
}

fn decode_ws_frame<M: ProstMessage + Default>(
    frame: Option<Result<Message, axum::Error>>,
    label: &str,
) -> DecodedFrame<M> {
    match frame {
        Some(Ok(Message::Binary(bytes))) => match M::decode(bytes.as_slice()) {
            Ok(msg) => DecodedFrame::Message(msg, bytes.len()),
            Err(err) => DecodedFrame::Error(Status::invalid_argument(format!(
                "invalid protobuf {label}: {err}"
            ))),
        },
        Some(Ok(Message::Ping(_) | Message::Pong(_))) => DecodedFrame::Ignore,
        Some(Ok(Message::Text(_))) => {
            DecodedFrame::Error(Status::invalid_argument("expected binary protobuf frame"))
        }
        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => DecodedFrame::Closed,
    }
}

async fn recv_initial_proto<M: ProstMessage + Default>(
    ws_rx: &mut WsRx,
    ws_tx: &mut WsTx,
    ping_interval: &mut tokio::time::Interval,
    timeout: Duration,
    timeout_msg: &'static str,
) -> Option<M> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        tokio::select! {
            frame = ws_rx.next() => match decode_ws_frame::<M>(frame, "frame") {
                DecodedFrame::Message(msg, _) => return Some(msg),
                DecodedFrame::Ignore => {}
                DecodedFrame::Closed => return None,
                DecodedFrame::Error(status) => { send_error_and_close(ws_tx, &status).await; return None; }
            },
            _ = ping_interval.tick() => { if !send_ping(ws_tx).await { return None; } }
            _ = tokio::time::sleep_until(deadline) => {
                send_error_and_close(ws_tx, &Status::deadline_exceeded(timeout_msg)).await;
                return None;
            }
        }
    }
}

struct SessionGuard {
    runtime: Runtime,
    session_id: String,
    connection: u64,
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        self.runtime
            .session_closed(&self.session_id, self.connection);
    }
}

struct MeteredInbound {
    rx: mpsc::Receiver<(Result<pb::AttemptUp, Status>, usize)>,
    queued_bytes: Arc<AtomicUsize>,
    drained: Arc<Notify>,
}

impl Stream for MeteredInbound {
    type Item = Result<pb::AttemptUp, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some((item, bytes))) => {
                self.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
                self.drained.notify_one();
                Poll::Ready(Some(item))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

async fn handle_worker_session(
    runtime: Runtime,
    auth: Arc<AuthPolicy>,
    principal: Principal,
    socket: WebSocket,
    ping_period: Duration,
) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let mut ping_interval = new_ping_interval(ping_period);
    let timeout = runtime.config().heartbeat_timeout;
    let Some(first) = recv_initial_proto::<pb::WorkerMessage>(
        &mut ws_rx,
        &mut ws_tx,
        &mut ping_interval,
        timeout,
        "no Hello received",
    )
    .await
    else {
        return;
    };
    let Some(pb::worker_message::Msg::Hello(hello)) = first.msg else {
        send_error_and_close(
            &mut ws_tx,
            &Status::invalid_argument("a session must start with Hello"),
        )
        .await;
        return;
    };
    let mut handle = match runtime.open_session_for(hello, principal, &auth) {
        Ok(h) => h,
        Err(err) => {
            send_error_and_close(&mut ws_tx, &Status::from(err)).await;
            return;
        }
    };
    let _guard = SessionGuard {
        runtime: runtime.clone(),
        session_id: handle.session_id.clone(),
        connection: handle.connection,
    };
    let hb_sleep = tokio::time::sleep(timeout);
    tokio::pin!(hb_sleep);
    loop {
        tokio::select! {
            _ = &mut hb_sleep => { send_close(&mut ws_tx).await; break; }
            _ = ping_interval.tick() => { if !send_ping(&mut ws_tx).await { break; } }
            outbound = handle.messages.recv() => match outbound {
                Some(msg) => { if !send_ok(&mut ws_tx, &msg).await { break; } }
                None => { send_close(&mut ws_tx).await; break; }
            },
            inbound = ws_rx.next() => match decode_ws_frame::<pb::WorkerMessage>(inbound, "WorkerMessage") {
                DecodedFrame::Message(pb::WorkerMessage { msg: Some(msg) }, _) => {
                    hb_sleep.as_mut().reset(tokio::time::Instant::now() + timeout);
                    let _ = runtime.session_message(&handle.session_id, handle.connection, msg);
                }
                DecodedFrame::Message(pb::WorkerMessage { msg: None }, _) | DecodedFrame::Ignore => {}
                DecodedFrame::Error(status) => { send_error_and_close(&mut ws_tx, &status).await; break; }
                DecodedFrame::Closed => break,
            },
        }
    }
}

async fn handle_worker_attempt(
    runtime: Runtime,
    auth: Arc<AuthPolicy>,
    principal: Principal,
    socket: WebSocket,
    ping_period: Duration,
) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let mut ping_interval = new_ping_interval(ping_period);
    let timeout = runtime.config().heartbeat_timeout;
    let Some(first) = recv_initial_proto::<pb::AttemptUp>(
        &mut ws_rx,
        &mut ws_tx,
        &mut ping_interval,
        timeout,
        "no Open received",
    )
    .await
    else {
        return;
    };
    let Some(pb::attempt_up::Msg::Open(open)) = first.msg else {
        send_error_and_close(
            &mut ws_tx,
            &Status::invalid_argument("an attempt stream must start with Open"),
        )
        .await;
        return;
    };
    let (link, resume_from) = match runtime.open_attempt_for(&principal, &auth, &open).await {
        Ok(opened) => opened,
        Err(WorkerOpenError::Runtime(error)) if error.kind == ErrorKind::StaleLease => {
            let _ = send_ok(
                &mut ws_tx,
                &finished(pb::attempt_finished::Status::Fenced, error.message()),
            )
            .await;
            send_close(&mut ws_tx).await;
            return;
        }
        Err(error) => {
            send_error_and_close(&mut ws_tx, &Status::from(error)).await;
            return;
        }
    };
    let opened = down(pb::attempt_down::Msg::Opened(pb::AttemptOpened {
        resume_from_sequence: resume_from,
        terminal_replay: matches!(link, AttemptLink::Replay { .. }),
    }));
    if !send_ok(&mut ws_tx, &opened).await {
        return;
    }

    let (tx, mut rx) = mpsc::channel::<Result<pb::AttemptDown, Status>>(64);
    let limits = runtime.config().limits;
    let (link, mut inputs_abort) = match link {
        AttemptLink::Live {
            lease_id,
            resume_from,
            ephemeral,
            inputs,
            stream,
        } => {
            let abort = inputs.map(|plan| {
                tokio::spawn(send_inputs(
                    plan,
                    tx.clone(),
                    limits.max_chunk_bytes as usize,
                ))
                .abort_handle()
            });
            (
                AttemptLink::Live {
                    lease_id,
                    resume_from,
                    ephemeral,
                    inputs: None,
                    stream,
                },
                abort,
            )
        }
        replay => (replay, None),
    };

    let (inbound_tx, inbound_rx) =
        mpsc::channel::<(Result<pb::AttemptUp, Status>, usize)>(WS_ATTEMPT_INBOUND_SLOTS);
    let queued_bytes = Arc::new(AtomicUsize::new(0));
    let drained = Arc::new(Notify::new());
    let window_bytes = (limits.attempt_window_bytes as usize).max(1);
    let mut inbound_tx = Some(inbound_tx);
    let mut upload_task = tokio::spawn(receive_uploads(
        runtime,
        link,
        MeteredInbound {
            rx: inbound_rx,
            queued_bytes: Arc::clone(&queued_bytes),
            drained: Arc::clone(&drained),
        },
        tx,
        limits,
        timeout,
        false,
    ));
    let mut upload_done = false;
    let mut pending_up: Option<(Result<pb::AttemptUp, Status>, usize)> = None;

    loop {
        let mut close_inbound = false;
        let window_wait = drained.notified();
        tokio::pin!(window_wait);
        window_wait.as_mut().enable();
        let can_read = pending_up.is_none() && queued_bytes.load(Ordering::Acquire) < window_bytes;
        let should_exit = tokio::select! {
            _ = &mut upload_task, if !upload_done => {
                upload_done = true;
                if let Some(abort) = inputs_abort.take() { abort.abort(); }
                false
            }
            down_msg = rx.recv() => match down_msg {
                Some(Ok(msg)) => !send_ok(&mut ws_tx, &msg).await,
                Some(Err(status)) => { send_error_and_close(&mut ws_tx, &status).await; true }
                None => { send_close(&mut ws_tx).await; true }
            },
            _ = ping_interval.tick() => !send_ping(&mut ws_tx).await,
            _ = &mut window_wait, if pending_up.is_none() && !can_read && inbound_tx.is_some() => false,
            frame = ws_rx.next(), if can_read => match decode_ws_frame::<pb::AttemptUp>(frame, "AttemptUp") {
                DecodedFrame::Message(up, len) => {
                    let frame_bytes = len.max(1);
                    if let Some(tx_in) = inbound_tx.as_ref() {
                        queued_bytes.fetch_add(frame_bytes, Ordering::AcqRel);
                        match tx_in.try_send((Ok(up), frame_bytes)) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(item)) => {
                                queued_bytes.fetch_sub(frame_bytes, Ordering::AcqRel);
                                pending_up = Some(item);
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                queued_bytes.fetch_sub(frame_bytes, Ordering::AcqRel);
                                close_inbound = true;
                            }
                        }
                    }
                    false
                }
                DecodedFrame::Ignore => false,
                DecodedFrame::Error(status) => { send_error_and_close(&mut ws_tx, &status).await; true }
                DecodedFrame::Closed => true,
            },
            permit = async {
                inbound_tx.as_ref().expect("precondition").reserve().await
            }, if pending_up.is_some() && inbound_tx.is_some() => {
                match permit {
                    Ok(permit) => if let Some((item, bytes)) = pending_up.take() {
                        queued_bytes.fetch_add(bytes, Ordering::AcqRel);
                        permit.send((item, bytes));
                    },
                    Err(_) => { pending_up = None; close_inbound = true; }
                }
                false
            }
        };
        if close_inbound {
            inbound_tx = None;
        }
        if should_exit {
            break;
        }
    }
    if let Some(abort) = inputs_abort.take() {
        abort.abort();
    }
    drop(inbound_tx);
    if !upload_done {
        upload_task.abort();
    }
}

enum ClientInboundMode {
    Invoke {
        input: Option<api::InputSink>,
        input_done: bool,
    },
    Watch,
}

async fn pump_client_events<S>(
    mut events: S,
    auth: &AuthPolicy,
    principal: &Principal,
    ws_tx: &mut WsTx,
    ws_rx: &mut WsRx,
    ping_interval: &mut tokio::time::Interval,
    mut mode: ClientInboundMode,
) where
    S: Stream<Item = Result<api::ExecutionEvent, crate::error::RuntimeError>> + Unpin,
{
    let invalidated = wait_credential_invalidated(auth, principal);
    tokio::pin!(invalidated);
    loop {
        tokio::select! {
            biased;
            _ = &mut invalidated => {
                auth.record_rejection();
                send_error_and_close(ws_tx, &Status::unauthenticated(INVALIDATED_TOKEN_MESSAGE)).await;
                break;
            }
            _ = ping_interval.tick() => { if !send_ping(ws_tx).await { break; } }
            next_event = events.next() => match next_event {
                None => {
                    match mode {
                        ClientInboundMode::Invoke { .. } => {
                            send_error_and_close(ws_tx, &Status::unavailable("execution ended without a terminal event")).await;
                        }
                        ClientInboundMode::Watch => send_close(ws_tx).await,
                    }
                    break;
                }
                Some(Err(err)) => { send_error_and_close(ws_tx, &Status::from(err)).await; break; }
                Some(Ok(event)) => {
                    let terminal = matches!(event.kind, api::EventKind::Finished { .. });
                    if !send_ok(ws_tx, &event_to_proto(event)).await { break; }
                    if terminal { send_close(ws_tx).await; break; }
                }
            },
            frame = ws_rx.next() => match &mut mode {
                ClientInboundMode::Invoke { input, input_done } => {
                    match decode_ws_frame::<pb::InvokeRequest>(frame, "InvokeRequest") {
                        DecodedFrame::Message(msg, _) => {
                            if let Err(s) = handle_invoke_message(msg, input, input_done).await {
                                send_error_and_close(ws_tx, &s).await;
                                break;
                            }
                        }
                        DecodedFrame::Ignore => {}
                        DecodedFrame::Error(s) => { send_error_and_close(ws_tx, &s).await; break; }
                        DecodedFrame::Closed => break,
                    }
                }
                ClientInboundMode::Watch => match frame {
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                    Some(Ok(_)) => {
                        send_error_and_close(ws_tx, &Status::invalid_argument("unexpected watch message")).await;
                        break;
                    }
                },
            },
        }
    }
}

async fn handle_client_invoke(
    runtime: Runtime,
    auth: Arc<AuthPolicy>,
    principal: Principal,
    socket: WebSocket,
    ping_period: Duration,
    trace_headers: Vec<(&'static str, String)>,
) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let mut ping_interval = new_ping_interval(ping_period);
    let Some(first) = recv_initial_proto::<pb::InvokeRequest>(
        &mut ws_rx,
        &mut ws_tx,
        &mut ping_interval,
        runtime.config().heartbeat_timeout,
        "no Start received",
    )
    .await
    else {
        return;
    };
    let Some(pb::invoke_request::Msg::Start(mut start)) = first.msg else {
        send_error_and_close(
            &mut ws_tx,
            &Status::invalid_argument("first invocation message must be Start"),
        )
        .await;
        return;
    };
    if let Err(status) = auth.check_principal(&principal) {
        send_error_and_close(&mut ws_tx, &status).await;
        return;
    }
    if let Some(spec) = start.spec.as_mut()
        && !trace_headers.is_empty()
    {
        crate::trace::merge_trace_headers_into_proto(&mut spec.metadata, |key| {
            trace_headers
                .iter()
                .find_map(|(k, v)| (*k == key).then_some(v.as_str()))
        });
    }
    let mut execution = match start_invoke(&runtime, principal.namespace.clone(), start).await {
        Ok(e) => e,
        Err(status) => {
            send_error_and_close(&mut ws_tx, &status).await;
            return;
        }
    };
    let input = execution.take_input();
    let input_done = input.is_none();
    pump_client_events(
        execution,
        &auth,
        &principal,
        &mut ws_tx,
        &mut ws_rx,
        &mut ping_interval,
        ClientInboundMode::Invoke { input, input_done },
    )
    .await;
}

async fn handle_client_watch(
    runtime: Runtime,
    auth: Arc<AuthPolicy>,
    principal: Principal,
    socket: WebSocket,
    ping_period: Duration,
) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let mut ping_interval = new_ping_interval(ping_period);
    let Some(req) = recv_initial_proto::<pb::WatchRequest>(
        &mut ws_rx,
        &mut ws_tx,
        &mut ping_interval,
        runtime.config().heartbeat_timeout,
        "no WatchRequest received",
    )
    .await
    else {
        return;
    };
    if let Err(status) = auth.check_principal(&principal) {
        send_error_and_close(&mut ws_tx, &status).await;
        return;
    }
    let events = match runtime.watch_in(&principal.namespace, &req.job_id, req.after_sequence) {
        Ok(e) => e,
        Err(err) => {
            send_error_and_close(&mut ws_tx, &Status::from(err)).await;
            return;
        }
    };
    pump_client_events(
        events,
        &auth,
        &principal,
        &mut ws_tx,
        &mut ws_rx,
        &mut ping_interval,
        ClientInboundMode::Watch,
    )
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{WS_BEARER_SUBPROTOCOL_PREFIX, WS_SUBPROTOCOL_V2};
    use crate::runtime::api::RuntimeConfig;
    use base64::Engine as _;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use tokio_tungstenite::tungstenite::{Message as TsMessage, client::IntoClientRequest};

    async fn start_server(
        auth: AuthPolicy,
    ) -> (Runtime, String, String, tokio::task::JoinHandle<()>) {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = router(runtime.clone(), Arc::new(auth));
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (
            runtime,
            format!("http://{addr}"),
            format!("ws://{addr}"),
            task,
        )
    }

    async fn recv_ws_proto<M: ProstMessage + Default>(
        ws: &mut tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
    ) -> M {
        while let Some(Ok(frame)) = ws.next().await {
            if let TsMessage::Binary(bytes) = frame {
                assert_eq!(bytes[0], WS_MSG_TAG);
                return M::decode(&bytes[1..]).unwrap();
            }
        }
        panic!("ws closed unexpectedly");
    }

    #[tokio::test]
    async fn http_unary_and_ws_worker_client_round_trip_with_auth() {
        let auth = AuthPolicy::new(["ctok".into()], ["wtok".into()]);
        let (runtime, http_base, ws_base, task) = start_server(auth).await;
        let http = reqwest::Client::new();

        // Unauthenticated unary RPC rejected.
        let unauth = http
            .post(format!("{http_base}{RPC_CLIENT_SUBMIT_PATH}"))
            .body(pb::SubmitRequest::default().encode_to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        // Worker connects via browser bearer subprotocol.
        let mut wreq = format!("{ws_base}{WS_WORKER_SESSION_PATH}")
            .into_client_request()
            .unwrap();
        wreq.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            format!(
                "{WS_SUBPROTOCOL_V2}, {WS_BEARER_SUBPROTOCOL_PREFIX}{}",
                URL_SAFE_NO_PAD.encode("wtok")
            )
            .parse()
            .unwrap(),
        );
        let (mut ws_session, resp) = tokio_tungstenite::connect_async(wreq).await.unwrap();
        assert_eq!(
            resp.headers().get("sec-websocket-protocol").unwrap(),
            WS_SUBPROTOCOL_V2
        );
        ws_session
            .send(TsMessage::Binary(
                pb::WorkerMessage {
                    msg: Some(pb::worker_message::Msg::Hello(pb::Hello {
                        worker_id: "w-ws".into(),
                        interfaces: vec!["echo".into()],
                        max_concurrency: 2,
                        ..Default::default()
                    })),
                }
                .encode_to_vec(),
            ))
            .await
            .unwrap();
        let welcome = recv_ws_proto::<pb::ServerMessage>(&mut ws_session).await;
        assert!(matches!(
            welcome.msg,
            Some(pb::server_message::Msg::Welcome(_))
        ));

        // Client submits via HTTP unary RPC.
        let submit = pb::SubmitRequest {
            job_id: "http-job-1".into(),
            spec: Some(pb::JobSpec {
                demand: Some(pb::Demand {
                    interface: "echo".into(),
                    ..Default::default()
                }),
                policy: Some(pb::ExecutionPolicy {
                    durability: pb::Durability::Ephemeral as i32,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let resp = http
            .post(format!("{http_base}{RPC_CLIENT_SUBMIT_PATH}"))
            .header(header::AUTHORIZATION, "Bearer ctok")
            .body(submit.encode_to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let sub_resp = pb::SubmitResponse::decode(resp.bytes().await.unwrap()).unwrap();
        assert!(sub_resp.created);

        // Worker receives Assign, opens attempt WS, finishes job.
        let assign = match recv_ws_proto::<pb::ServerMessage>(&mut ws_session)
            .await
            .msg
        {
            Some(pb::server_message::Msg::Assign(a)) => a,
            other => panic!("expected Assign, got {other:?}"),
        };
        let mut areq = format!("{ws_base}{WS_WORKER_ATTEMPT_PATH}")
            .into_client_request()
            .unwrap();
        areq.headers_mut()
            .insert(header::AUTHORIZATION, "Bearer wtok".parse().unwrap());
        let (mut ws_att, _) = tokio_tungstenite::connect_async(areq).await.unwrap();
        for msg in [
            pb::attempt_up::Msg::Open(pb::AttemptOpen {
                lease_id: assign.lease_id,
                generation: assign.generation,
                ..Default::default()
            }),
            pb::attempt_up::Msg::Result(pb::ResultChunk {
                index: 0,
                data: Bytes::from_static(b"ok"),
                last: true,
                ..Default::default()
            }),
            pb::attempt_up::Msg::Finish(pb::Finish {
                outcome: Some(pb::finish::Outcome::Succeeded(pb::Succeeded {})),
                handler_duration_ms: None,
            }),
        ] {
            ws_att
                .send(TsMessage::Binary(
                    pb::AttemptUp { msg: Some(msg) }.encode_to_vec(),
                ))
                .await
                .unwrap();
        }
        let _opened = recv_ws_proto::<pb::AttemptDown>(&mut ws_att).await;
        loop {
            let down = recv_ws_proto::<pb::AttemptDown>(&mut ws_att).await;
            if let Some(pb::attempt_down::Msg::Finished(f)) = down.msg {
                assert_eq!(f.status, pb::attempt_finished::Status::Committed as i32);
                break;
            }
        }

        // Client watches via WS and observes Finished.
        let mut wcreq = format!("{ws_base}{WS_CLIENT_WATCH_PATH}")
            .into_client_request()
            .unwrap();
        wcreq
            .headers_mut()
            .insert(header::AUTHORIZATION, "Bearer ctok".parse().unwrap());
        let (mut ws_watch, _) = tokio_tungstenite::connect_async(wcreq).await.unwrap();
        ws_watch
            .send(TsMessage::Binary(
                pb::WatchRequest {
                    job_id: "http-job-1".into(),
                    after_sequence: 0,
                }
                .encode_to_vec(),
            ))
            .await
            .unwrap();
        loop {
            let ev = recv_ws_proto::<pb::ExecutionEvent>(&mut ws_watch).await;
            if let Some(pb::execution_event::Event::Finished(f)) = ev.event {
                assert_eq!(f.state, pb::JobState::Succeeded as i32);
                break;
            }
        }

        task.abort();
        runtime.shutdown().await;
    }
}
