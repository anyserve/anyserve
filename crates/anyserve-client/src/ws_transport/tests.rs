use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::extract::ws::{Message as AxumMsg, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use tokio::sync::Notify;
use tokio_stream::wrappers::TcpListenerStream;

use super::*;
use crate::execution::{Attempt, AttemptClient, ExecutionClient, WorkerSession};
use crate::{is_ws_endpoint, parse_endpoints};

#[derive(Clone, Default)]
struct MockState {
    name: String,
    unavailable: Arc<AtomicBool>,
    require_client_token: Option<String>,
    require_worker_token: Option<String>,
    expected_namespace: Option<String>,
    calls: Arc<AtomicUsize>,
    live_stream: bool,
    send_ping: bool,
    error_frame: Option<(u8, String)>,
    trailer_error_after_finished: bool,
    ws_dropped: Arc<Notify>,
    ws_input_chunks: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    attempt_frames: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    attempt_results: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    not_found_on_get: bool,
}

impl MockState {
    fn new(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            ..Default::default()
        }
    }
}

struct TestServer {
    ws_url: String,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn http_error(status: StatusCode, grpc_code: Option<Code>, msg: &str) -> Response {
    let mut builder = Response::builder().status(status);
    if let Some(code) = grpc_code {
        builder = builder.header(GRPC_CODE_HEADER, (code as i32).to_string());
    }
    builder
        .body(axum::body::Body::from(msg.to_owned()))
        .unwrap()
}

fn check_auth(state: &MockState, headers: &HeaderMap, is_worker: bool) -> Result<(), Response> {
    if state.unavailable.load(Ordering::SeqCst) {
        return Err(http_error(
            StatusCode::SERVICE_UNAVAILABLE,
            Some(Code::Unavailable),
            "standby replica",
        ));
    }
    if let Some(expected_ns) = &state.expected_namespace {
        let actual = headers.get(NAMESPACE_HEADER).and_then(|v| v.to_str().ok());
        if actual != Some(expected_ns.as_str()) {
            return Err(http_error(
                StatusCode::BAD_REQUEST,
                Some(Code::InvalidArgument),
                "unexpected namespace",
            ));
        }
    }
    let expected = if is_worker {
        state.require_worker_token.as_deref()
    } else {
        state.require_client_token.as_deref()
    };
    let other = if is_worker {
        state.require_client_token.as_deref()
    } else {
        state.require_worker_token.as_deref()
    };
    if let Some(expected_tok) = expected {
        let provided = headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "));
        match provided {
            Some(tok) if tok == expected_tok => {}
            Some(tok) if other == Some(tok) => {
                return Err(http_error(
                    StatusCode::FORBIDDEN,
                    Some(Code::PermissionDenied),
                    "wrong token role",
                ));
            }
            _ => {
                return Err(http_error(
                    StatusCode::UNAUTHORIZED,
                    Some(Code::Unauthenticated),
                    "missing or invalid bearer token",
                ));
            }
        }
    }
    Ok(())
}

fn envelope_ok<M: ProstMessage>(msg: &M) -> AxumMsg {
    let mut buf = Vec::with_capacity(1 + msg.encoded_len());
    buf.push(WS_MSG_TAG);
    msg.encode(&mut buf).unwrap();
    AxumMsg::Binary(buf)
}

fn envelope_err(code: u8, message: &str) -> AxumMsg {
    let mut buf = Vec::with_capacity(2 + message.len());
    buf.push(WS_ERR_TAG);
    buf.push(code);
    buf.extend_from_slice(message.as_bytes());
    AxumMsg::Binary(buf)
}

fn proto_response<M: ProstMessage>(msg: &M) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "application/x-protobuf")
        .body(axum::body::Body::from(msg.encode_to_vec()))
        .unwrap()
}

async fn handle_submit(
    State(state): State<MockState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    state.calls.fetch_add(1, Ordering::SeqCst);
    if let Err(resp) = check_auth(&state, &headers, false) {
        return resp;
    }
    assert_eq!(
        headers
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("application/x-protobuf")
    );
    let req = v2::SubmitRequest::decode(body).unwrap();
    let job_id = if req.job_id.is_empty() {
        format!("job-{}", state.name)
    } else {
        req.job_id
    };
    proto_response(&v2::SubmitResponse {
        job: Some(v2::Job {
            job_id,
            namespace: state.name.clone(),
            state: v2::JobState::Queued as i32,
            ..Default::default()
        }),
        created: true,
    })
}

async fn handle_get_job(
    State(state): State<MockState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    state.calls.fetch_add(1, Ordering::SeqCst);
    if let Err(resp) = check_auth(&state, &headers, false) {
        return resp;
    }
    if state.not_found_on_get {
        return http_error(StatusCode::NOT_FOUND, Some(Code::NotFound), "job missing");
    }
    let req = v2::GetJobRequest::decode(body).unwrap();
    proto_response(&v2::Job {
        job_id: req.job_id,
        state: v2::JobState::Succeeded as i32,
        ..Default::default()
    })
}

async fn handle_cancel(
    State(state): State<MockState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    state.calls.fetch_add(1, Ordering::SeqCst);
    if let Err(resp) = check_auth(&state, &headers, false) {
        return resp;
    }
    let req = v2::CancelRequest::decode(body).unwrap();
    proto_response(&v2::Job {
        job_id: req.job_id,
        state: v2::JobState::Cancelled as i32,
        error: Some(v2::ErrorInfo {
            code: "cancelled".into(),
            message: req.reason,
            retryable: false,
        }),
        ..Default::default()
    })
}

async fn handle_list_jobs(
    State(state): State<MockState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    state.calls.fetch_add(1, Ordering::SeqCst);
    if let Err(resp) = check_auth(&state, &headers, false) {
        return resp;
    }
    let req = v2::ListJobsRequest::decode(body).unwrap();
    proto_response(&v2::ListJobsResponse {
        jobs: vec![v2::Job {
            job_id: format!("listed-limit-{}", req.limit),
            ..Default::default()
        }],
        next_page_token: "next-tok".into(),
    })
}

async fn handle_invoke(
    State(state): State<MockState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    state.calls.fetch_add(1, Ordering::SeqCst);
    if let Err(resp) = check_auth(&state, &headers, false) {
        return resp;
    }
    ws.on_upgrade(move |socket| serve_invoke_ws(socket, state))
}

async fn serve_invoke_ws(mut socket: WebSocket, state: MockState) {
    let Some(Ok(AxumMsg::Binary(first))) = socket.recv().await else {
        return;
    };
    let req = v2::InvokeRequest::decode(first.as_slice()).unwrap();
    let streaming_input = match req.msg {
        Some(v2::invoke_request::Msg::Start(start)) => start.streaming_input,
        _ => panic!("expected InvokeStart"),
    };
    if let Some((code, msg)) = &state.error_frame {
        let _ = socket.send(envelope_err(*code, msg)).await;
        let _ = socket.send(AxumMsg::Close(None)).await;
        return;
    }
    if state.send_ping {
        let _ = socket.send(AxumMsg::Ping(b"keepalive".to_vec())).await;
    }
    let _ = socket
        .send(envelope_ok(&v2::ExecutionEvent {
            job_id: state.name.clone(),
            event: Some(v2::execution_event::Event::Accepted(v2::Accepted {})),
            ..Default::default()
        }))
        .await;

    if state.live_stream {
        loop {
            tokio::select! {
                biased;
                msg = socket.recv() => {
                    match msg {
                        Some(Ok(AxumMsg::Close(_))) | Some(Err(_)) | None => break,
                        Some(Ok(AxumMsg::Binary(_))) => {}
                        Some(Ok(_)) => {}
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(20)) => {
                    if socket.send(envelope_ok(&v2::ExecutionEvent {
                        job_id: state.name.clone(),
                        event: Some(v2::execution_event::Event::Output(v2::Output::default())),
                        ..Default::default()
                    })).await.is_err() {
                        break;
                    }
                }
            }
        }
        state.ws_dropped.notify_one();
        return;
    }

    if streaming_input {
        while let Some(Ok(msg)) = socket.recv().await {
            match msg {
                AxumMsg::Binary(bytes) => {
                    let req = v2::InvokeRequest::decode(bytes.as_slice()).unwrap();
                    match req.msg {
                        Some(v2::invoke_request::Msg::Input(chunk)) => {
                            state
                                .ws_input_chunks
                                .lock()
                                .unwrap()
                                .push(chunk.data.to_vec());
                        }
                        Some(v2::invoke_request::Msg::InputEnd(_)) => break,
                        _ => {}
                    }
                }
                AxumMsg::Close(_) => return,
                _ => {}
            }
        }
    }

    let _ = socket
        .send(envelope_ok(&v2::ExecutionEvent {
            job_id: state.name.clone(),
            event: Some(v2::execution_event::Event::Output(v2::Output {
                data: b"out".to_vec().into(),
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await;
    let _ = socket
        .send(envelope_ok(&v2::ExecutionEvent {
            job_id: state.name.clone(),
            event: Some(v2::execution_event::Event::Finished(
                v2::ExecutionFinished {
                    state: v2::JobState::Succeeded as i32,
                    ..Default::default()
                },
            )),
            ..Default::default()
        }))
        .await;
    if state.trailer_error_after_finished {
        let _ = socket
            .send(envelope_err(Code::Unavailable as u8, "late stream failure"))
            .await;
    }
    let _ = socket.send(AxumMsg::Close(None)).await;
}

async fn handle_watch(
    State(state): State<MockState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    state.calls.fetch_add(1, Ordering::SeqCst);
    if let Err(resp) = check_auth(&state, &headers, false) {
        return resp;
    }
    ws.on_upgrade(move |socket| serve_watch_ws(socket, state))
}

async fn serve_watch_ws(mut socket: WebSocket, state: MockState) {
    let Some(Ok(AxumMsg::Binary(first))) = socket.recv().await else {
        return;
    };
    let req = v2::WatchRequest::decode(first.as_slice()).unwrap();
    let _ = socket
        .send(envelope_ok(&v2::ExecutionEvent {
            job_id: req.job_id.clone(),
            event: Some(v2::execution_event::Event::Accepted(v2::Accepted {})),
            ..Default::default()
        }))
        .await;
    if state.live_stream {
        loop {
            tokio::select! {
                msg = socket.recv() => {
                    match msg {
                        Some(Ok(AxumMsg::Close(_))) | Some(Err(_)) | None => break,
                        _ => {}
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(20)) => {
                    if socket.send(envelope_ok(&v2::ExecutionEvent {
                        job_id: req.job_id.clone(),
                        event: Some(v2::execution_event::Event::Output(v2::Output::default())),
                        ..Default::default()
                    })).await.is_err() {
                        break;
                    }
                }
            }
        }
        state.ws_dropped.notify_one();
        return;
    }
    let _ = socket
        .send(envelope_ok(&v2::ExecutionEvent {
            job_id: req.job_id,
            event: Some(v2::execution_event::Event::Finished(
                v2::ExecutionFinished {
                    state: v2::JobState::Succeeded as i32,
                    ..Default::default()
                },
            )),
            ..Default::default()
        }))
        .await;
    let _ = socket.send(AxumMsg::Close(None)).await;
}

async fn handle_worker_session(
    State(state): State<MockState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    state.calls.fetch_add(1, Ordering::SeqCst);
    if let Err(resp) = check_auth(&state, &headers, true) {
        return resp;
    }
    ws.on_upgrade(move |socket| serve_worker_session_ws(socket, state))
}

async fn serve_worker_session_ws(mut socket: WebSocket, state: MockState) {
    let Some(Ok(AxumMsg::Binary(first))) = socket.recv().await else {
        return;
    };
    let msg = v2::WorkerMessage::decode(first.as_slice()).unwrap();
    let Some(v2::worker_message::Msg::Hello(hello)) = msg.msg else {
        panic!("expected Hello");
    };
    if let Some((code, err)) = &state.error_frame {
        let _ = socket.send(envelope_err(*code, err)).await;
        let _ = socket.send(AxumMsg::Close(None)).await;
        return;
    }
    if state.send_ping {
        let _ = socket.send(AxumMsg::Ping(b"session-ping".to_vec())).await;
    }
    let _ = socket
        .send(envelope_ok(&v2::ServerMessage {
            msg: Some(v2::server_message::Msg::Welcome(v2::Welcome {
                session_id: format!("sess-{}", hello.worker_id),
                generation: 1,
                heartbeat_interval_ms: 1000,
                heartbeat_timeout_ms: 5000,
                limits: Some(v2::Limits {
                    max_chunk_bytes: 1024,
                    attempt_window_bytes: 4096,
                    ..Default::default()
                }),
                resumed_lease_ids: Vec::new(),
            })),
        }))
        .await;

    while let Some(Ok(msg)) = socket.recv().await {
        match msg {
            AxumMsg::Binary(bytes) => {
                let wm = v2::WorkerMessage::decode(bytes.as_slice()).unwrap();
                if matches!(wm.msg, Some(v2::worker_message::Msg::Credit(_))) {
                    let _ = socket
                        .send(envelope_ok(&v2::ServerMessage {
                            msg: Some(v2::server_message::Msg::Assign(v2::Assign {
                                job_id: "job-ws-1".into(),
                                lease_id: "lease-ws-1".into(),
                                attempt_id: "att-1".into(),
                                interface: "echo.v1".into(),
                                generation: 1,
                                inputs_via_attempt: true,
                                total_deadline_ms: 5000,
                                execution_deadline_ms: 5000,
                                ..Default::default()
                            })),
                        }))
                        .await;
                }
            }
            AxumMsg::Pong(_) => {}
            AxumMsg::Close(_) => break,
            _ => {}
        }
    }
}

async fn handle_worker_attempt(
    State(state): State<MockState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    state.calls.fetch_add(1, Ordering::SeqCst);
    if let Err(resp) = check_auth(&state, &headers, true) {
        return resp;
    }
    ws.on_upgrade(move |socket| serve_worker_attempt_ws(socket, state))
}

async fn serve_worker_attempt_ws(mut socket: WebSocket, state: MockState) {
    let Some(Ok(AxumMsg::Binary(first))) = socket.recv().await else {
        return;
    };
    let up = v2::AttemptUp::decode(first.as_slice()).unwrap();
    assert!(matches!(up.msg, Some(v2::attempt_up::Msg::Open(_))));
    if let Some((code, err)) = &state.error_frame {
        let _ = socket.send(envelope_err(*code, err)).await;
        let _ = socket.send(AxumMsg::Close(None)).await;
        return;
    }
    let _ = socket
        .send(envelope_ok(&v2::AttemptDown {
            msg: Some(v2::attempt_down::Msg::Opened(v2::AttemptOpened {
                resume_from_sequence: 0,
                terminal_replay: false,
            })),
        }))
        .await;
    let _ = socket
        .send(envelope_ok(&v2::AttemptDown {
            msg: Some(v2::attempt_down::Msg::Input(v2::InputData {
                object_index: Some(0),
                data: b"hello-input".to_vec().into(),
                object_end: true,
                ..Default::default()
            })),
        }))
        .await;
    let _ = socket
        .send(envelope_ok(&v2::AttemptDown {
            msg: Some(v2::attempt_down::Msg::Input(v2::InputData {
                last: true,
                ..Default::default()
            })),
        }))
        .await;

    while let Some(Ok(msg)) = socket.recv().await {
        match msg {
            AxumMsg::Binary(bytes) => {
                let up = v2::AttemptUp::decode(bytes.as_slice()).unwrap();
                match up.msg {
                    Some(v2::attempt_up::Msg::Frame(frame)) => {
                        state
                            .attempt_frames
                            .lock()
                            .unwrap()
                            .push(frame.data.to_vec());
                        let _ = socket
                            .send(envelope_ok(&v2::AttemptDown {
                                msg: Some(v2::attempt_down::Msg::Ack(v2::Ack {
                                    up_to_sequence: frame.sequence,
                                    result_bytes: 0,
                                })),
                            }))
                            .await;
                    }
                    Some(v2::attempt_up::Msg::Result(chunk)) => {
                        state
                            .attempt_results
                            .lock()
                            .unwrap()
                            .push(chunk.data.to_vec());
                    }
                    Some(v2::attempt_up::Msg::Finish(_)) => {
                        let _ = socket
                            .send(envelope_ok(&v2::AttemptDown {
                                msg: Some(v2::attempt_down::Msg::Finished(v2::AttemptFinished {
                                    status: v2::attempt_finished::Status::Committed as i32,
                                    reason: String::new(),
                                })),
                            }))
                            .await;
                        let _ = socket.send(AxumMsg::Close(None)).await;
                        break;
                    }
                    _ => {}
                }
            }
            AxumMsg::Close(_) => break,
            _ => {}
        }
    }
}

async fn spawn_mock(state: MockState) -> TestServer {
    let app = Router::new()
        .route("/rpc/v2/client/submit", post(handle_submit))
        .route("/rpc/v2/client/get_job", post(handle_get_job))
        .route("/rpc/v2/client/cancel", post(handle_cancel))
        .route("/rpc/v2/client/list_jobs", post(handle_list_jobs))
        .route("/ws/v2/client/invoke", get(handle_invoke))
        .route("/ws/v2/client/watch", get(handle_watch))
        .route("/ws/v2/worker/session", get(handle_worker_session))
        .route("/ws/v2/worker/attempt", get(handle_worker_attempt))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    TestServer {
        ws_url: format!("ws://{addr}"),
        task,
    }
}

#[test]
fn endpoint_parsing_and_auth_helpers() {
    assert_eq!(
        parse_endpoints(" http://a:1 , https://b:2, ws://c:3/ , wss://d.example/v2 ").unwrap(),
        vec![
            "http://a:1",
            "https://b:2",
            "ws://c:3/",
            "wss://d.example/v2"
        ]
    );
    assert!(is_ws_endpoint("ws://localhost:3001"));
    assert!(is_ws_endpoint("WSS://example.com"));
    assert!(!is_ws_endpoint("http://localhost:3001"));
    assert!(!is_ws_endpoint("https://example.com"));

    assert!(parse_endpoints("").is_err());
    assert!(parse_endpoints("   ,  ").is_err());
    assert!(parse_endpoints("ftp://example.com").is_err());
    assert!(parse_endpoints("ws://").is_err());
    assert!(parse_endpoints("ws:///only-path").is_err());
    assert!(parse_endpoints("localhost:3001").is_err());

    assert_eq!(
        ws_to_http_base("ws://127.0.0.1:3001").unwrap(),
        "http://127.0.0.1:3001"
    );
    assert_eq!(
        ws_to_http_base("WSS://anyserve.example.com/sub").unwrap(),
        "https://anyserve.example.com/sub"
    );
    assert!(ws_to_http_base("http://127.0.0.1:3001").is_err());

    let auth = BearerAuth::with_namespace(Some(" tok-1 "), Some(" ns-1 ")).unwrap();
    assert_eq!(auth.authorization_header(), Some("Bearer tok-1"));
    assert_eq!(auth.namespace_header(), Some("ns-1"));

    let empty = BearerAuth::with_namespace(Some("  "), None).unwrap();
    assert_eq!(empty.authorization_header(), None);
    assert_eq!(empty.namespace_header(), None);
}

#[test]
fn http_status_and_grpc_code_header_decoding() {
    let mut headers = http::HeaderMap::new();
    headers.insert(
        GRPC_CODE_HEADER,
        http::HeaderValue::from_static("14"), // Unavailable
    );
    let status = status_from_http_parts(
        http::StatusCode::BAD_GATEWAY,
        &headers,
        b"leader stepping down",
    );
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(status.message(), "leader stepping down");

    let empty_headers = http::HeaderMap::new();
    let cases = [
        (http::StatusCode::BAD_REQUEST, Code::InvalidArgument),
        (http::StatusCode::UNAUTHORIZED, Code::Unauthenticated),
        (http::StatusCode::FORBIDDEN, Code::PermissionDenied),
        (http::StatusCode::NOT_FOUND, Code::NotFound),
        (http::StatusCode::CONFLICT, Code::AlreadyExists),
        (
            http::StatusCode::PRECONDITION_FAILED,
            Code::FailedPrecondition,
        ),
        (http::StatusCode::PAYLOAD_TOO_LARGE, Code::ResourceExhausted),
        (http::StatusCode::TOO_MANY_REQUESTS, Code::ResourceExhausted),
        (http::StatusCode::NOT_IMPLEMENTED, Code::Unimplemented),
        (http::StatusCode::BAD_GATEWAY, Code::Unavailable),
        (http::StatusCode::SERVICE_UNAVAILABLE, Code::Unavailable),
        (http::StatusCode::GATEWAY_TIMEOUT, Code::DeadlineExceeded),
        (http::StatusCode::INTERNAL_SERVER_ERROR, Code::Internal),
        (http::StatusCode::IM_A_TEAPOT, Code::Internal),
    ];
    for (http_status, expected_code) in cases {
        let decoded = status_from_http_parts(http_status, &empty_headers, b"err");
        assert_eq!(decoded.code(), expected_code, "http status {http_status}");
        assert_eq!(decoded.message(), "err");
    }
}

#[tokio::test]
async fn ws_unary_endpoints_round_trip_and_headers() {
    let mut state = MockState::new("unary");
    state.require_client_token = Some("secret-client".into());
    state.expected_namespace = Some("tenant-x".into());
    let server = spawn_mock(state).await;

    let mut client = ExecutionClient::connect_with_options(
        &format!("{}/", server.ws_url),
        Some("secret-client"),
        Some("tenant-x"),
    )
    .await
    .unwrap();

    let sub = client
        .submit(Some("job-1".into()), v2::JobSpec::default())
        .await
        .unwrap();
    assert!(sub.created);
    assert_eq!(sub.job.unwrap().job_id, "job-1");

    let got = client.get("job-1", true).await.unwrap();
    assert_eq!(got.job_id, "job-1");
    assert_eq!(got.state, v2::JobState::Succeeded as i32);

    let cancelled = client.cancel("job-1", "user abort").await.unwrap();
    assert_eq!(cancelled.state, v2::JobState::Cancelled as i32);
    assert_eq!(cancelled.error.unwrap().message, "user abort");

    let listed = client
        .list(v2::ListJobsRequest {
            limit: 25,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(listed.jobs[0].job_id, "listed-limit-25");
    assert_eq!(listed.next_page_token, "next-tok");
}

#[tokio::test]
async fn ws_invoke_invoke_stream_and_watch_streaming_and_trailer_errors() {
    let mut state = MockState::new("stream");
    state.send_ping = true;
    let server = spawn_mock(state.clone()).await;

    let mut client = ExecutionClient::connect(&server.ws_url).await.unwrap();

    // Non-streaming invoke
    let mut events = client.invoke(v2::JobSpec::default()).await.unwrap();
    assert!(matches!(
        events.message().await.unwrap().unwrap().event,
        Some(v2::execution_event::Event::Accepted(_))
    ));
    assert!(matches!(
        events.message().await.unwrap().unwrap().event,
        Some(v2::execution_event::Event::Output(_))
    ));
    assert!(matches!(
        events.message().await.unwrap().unwrap().event,
        Some(v2::execution_event::Event::Finished(_))
    ));
    assert!(events.message().await.unwrap().is_none());

    // Duplex invoke_stream: drop input after InputEnd and verify WS stays open for Finished.
    let invocation = client.invoke_stream(v2::JobSpec::default()).await.unwrap();
    invocation.send(b"part-1".as_slice()).await.unwrap();
    invocation.send(b"part-2".as_slice()).await.unwrap();
    invocation.finish_input().await.unwrap();
    drop(invocation.input);
    let collected: Vec<_> = invocation
        .events
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(collected.len(), 3);
    assert!(matches!(
        collected.last().unwrap().event,
        Some(v2::execution_event::Event::Finished(_))
    ));
    assert_eq!(
        *state.ws_input_chunks.lock().unwrap(),
        vec![b"part-1".to_vec(), b"part-2".to_vec()]
    );

    // Watch
    let mut watched = client.watch("job-w", 0).await.unwrap();
    assert!(matches!(
        watched.message().await.unwrap().unwrap().event,
        Some(v2::execution_event::Event::Accepted(_))
    ));
    assert!(matches!(
        watched.message().await.unwrap().unwrap().event,
        Some(v2::execution_event::Event::Finished(_))
    ));

    // 0x01 error frame after Finished replaces Finished (matching trailer error semantics).
    let mut err_state = MockState::new("late-err");
    err_state.trailer_error_after_finished = true;
    let err_server = spawn_mock(err_state).await;
    let mut err_client = ExecutionClient::connect(&err_server.ws_url).await.unwrap();
    let mut err_events = err_client.invoke(v2::JobSpec::default()).await.unwrap();
    assert!(matches!(
        err_events.message().await.unwrap().unwrap().event,
        Some(v2::execution_event::Event::Accepted(_))
    ));
    assert!(matches!(
        err_events.message().await.unwrap().unwrap().event,
        Some(v2::execution_event::Event::Output(_))
    ));
    let status = err_events.message().await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(status.message(), "late stream failure");
}

#[tokio::test]
async fn ws_early_drop_cancels_server_stream_immediately() {
    let mut state = MockState::new("live");
    state.live_stream = true;
    let server = spawn_mock(state.clone()).await;
    let mut client = ExecutionClient::connect(&server.ws_url).await.unwrap();

    // invoke() early drop
    let mut events = client.invoke(v2::JobSpec::default()).await.unwrap();
    assert!(events.message().await.unwrap().is_some());
    drop(events);
    tokio::time::timeout(Duration::from_secs(2), state.ws_dropped.notified())
        .await
        .expect("invoke WS not closed on early drop");

    // invoke_stream() early drop
    let mut inv = client.invoke_stream(v2::JobSpec::default()).await.unwrap();
    assert!(inv.events.message().await.unwrap().is_some());
    drop(inv.input);
    drop(inv.events);
    tokio::time::timeout(Duration::from_secs(2), state.ws_dropped.notified())
        .await
        .expect("invoke_stream WS not closed on early drop");

    // watch() early drop
    let mut watched = client.watch("live-job", 0).await.unwrap();
    assert!(watched.message().await.unwrap().is_some());
    drop(watched);
    tokio::time::timeout(Duration::from_secs(2), state.ws_dropped.notified())
        .await
        .expect("watch WS not closed on early drop");
}

#[tokio::test]
async fn ws_0x01_error_frames_and_worker_attempt_round_trip() {
    // 1. Immediate 0x01 error frames on invoke, worker session, and worker attempt
    let mut err_state = MockState::new("err");
    err_state.error_frame = Some((Code::PermissionDenied as u8, "quota exhausted".into()));
    let err_server = spawn_mock(err_state).await;

    let mut client = ExecutionClient::connect(&err_server.ws_url).await.unwrap();
    let mut events = client.invoke(v2::JobSpec::default()).await.unwrap();
    let status = events.message().await.unwrap_err();
    assert_eq!(status.code(), Code::PermissionDenied);
    assert_eq!(status.message(), "quota exhausted");

    let mut session = WorkerSession::connect(&err_server.ws_url, None, v2::Hello::default())
        .await
        .unwrap();
    let ws_err = session.messages.message().await.unwrap_err();
    assert_eq!(ws_err.code(), Code::PermissionDenied);
    assert_eq!(ws_err.message(), "quota exhausted");

    let mut attempt_client = AttemptClient::connect(&err_server.ws_url, None)
        .await
        .unwrap();
    let mut link = attempt_client.open("lease-1".into(), 1, 0).await.unwrap();
    let att_err = link.events.message().await.unwrap_err();
    assert_eq!(att_err.code(), Code::PermissionDenied);
    assert_eq!(att_err.message(), "quota exhausted");

    // 2. Full WorkerSession + Attempt round-trip over ws:// with Ping
    let mut state = MockState::new("worker-ok");
    state.require_worker_token = Some("worker-tok".into());
    state.expected_namespace = Some("ns-w".into());
    state.send_ping = true;
    let server = spawn_mock(state.clone()).await;

    let mut session = WorkerSession::connect_with_namespace(
        &server.ws_url,
        Some("worker-tok"),
        Some("ns-w"),
        v2::Hello {
            worker_id: "w-1".into(),
            interfaces: vec!["echo.v1".into()],
            max_concurrency: 1,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let Some(v2::server_message::Msg::Welcome(welcome)) =
        session.messages.message().await.unwrap().unwrap().msg
    else {
        panic!("expected Welcome");
    };
    assert_eq!(welcome.session_id, "sess-w-1");
    let limits = welcome.limits.unwrap();

    session
        .control
        .send(v2::WorkerMessage {
            msg: Some(v2::worker_message::Msg::Credit(v2::Credit {
                free_slots: 1,
            })),
        })
        .await
        .unwrap();
    let Some(v2::server_message::Msg::Assign(assign)) =
        session.messages.message().await.unwrap().unwrap().msg
    else {
        panic!("expected Assign");
    };

    let mut attempt = Attempt::open(&mut session.data, &assign, &limits, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(attempt.inputs.len(), 1);
    assert!(matches!(
        attempt.inputs[0].body,
        Some(v2::object::Body::Inline(ref b)) if b.as_ref() == b"hello-input"
    ));

    attempt
        .frame(Bytes::from_static(b"chunk-a"), HashMap::new(), true)
        .await
        .unwrap();
    attempt
        .finish(
            &[v2::Object {
                body: Some(v2::object::Body::Inline(Bytes::from_static(b"done-out"))),
                ..Default::default()
            }],
            v2::finish::Outcome::Succeeded(v2::Succeeded {}),
        )
        .await
        .unwrap();

    assert_eq!(
        *state.attempt_frames.lock().unwrap(),
        vec![b"chunk-a".to_vec()]
    );
    assert_eq!(
        *state.attempt_results.lock().unwrap(),
        vec![b"done-out".to_vec()]
    );
}

#[tokio::test]
async fn ws_auth_401_and_403_do_not_failover() {
    let mut auth_state = MockState::new("auth");
    auth_state.require_client_token = Some("client-tok".into());
    auth_state.require_worker_token = Some("worker-tok".into());
    let auth_server = spawn_mock(auth_state.clone()).await;

    let backup_state = MockState::new("backup");
    let backup_server = spawn_mock(backup_state.clone()).await;

    let endpoints = format!("{}, {}", auth_server.ws_url, backup_server.ws_url);

    // Missing token -> 401 Unauthenticated, never fails over to backup
    let mut unauth = ExecutionClient::connect(&endpoints).await.unwrap();
    assert_eq!(
        unauth
            .submit(None, v2::JobSpec::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert_eq!(
        unauth
            .invoke(v2::JobSpec::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert_eq!(backup_state.calls.load(Ordering::SeqCst), 0);

    // Worker token on client endpoint -> 403 PermissionDenied, never fails over
    let mut wrong_role = ExecutionClient::connect_with_token(&endpoints, Some("worker-tok"))
        .await
        .unwrap();
    assert_eq!(
        wrong_role
            .submit(None, v2::JobSpec::default())
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        wrong_role
            .invoke(v2::JobSpec::default())
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(backup_state.calls.load(Ordering::SeqCst), 0);

    // Client token on WorkerSession WS handshake -> 403 PermissionDenied, preserves tonic::Status
    let err = WorkerSession::connect(&endpoints, Some("client-tok"), v2::Hello::default())
        .await
        .err()
        .unwrap();
    assert_eq!(
        err.downcast_ref::<Status>().unwrap().code(),
        Code::PermissionDenied
    );
    assert_eq!(backup_state.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn ws_multi_endpoint_503_and_closed_port_failover() {
    let closed_port = {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().port()
    };
    let closed_ws = format!("ws://127.0.0.1:{closed_port}");
    let closed_http = format!("http://127.0.0.1:{closed_port}");

    let standby_state = MockState::new("standby");
    standby_state.unavailable.store(true, Ordering::SeqCst);
    let standby = spawn_mock(standby_state.clone()).await;

    let mut leader1_state = MockState::new("leader1");
    leader1_state.not_found_on_get = true;
    let leader1 = spawn_mock(leader1_state.clone()).await;

    let leader2_state = MockState::new("leader2");
    let leader2 = spawn_mock(leader2_state.clone()).await;

    let endpoints = format!(
        "{closed_ws}, {}, {}, {}",
        standby.ws_url, leader1.ws_url, leader2.ws_url
    );

    let mut client = ExecutionClient::connect(&endpoints).await.unwrap();
    // Probing skips closed_ws + standby (503) and sticks to leader1.
    for i in 0..3 {
        let res = client
            .submit(Some(format!("j-{i}")), v2::JobSpec::default())
            .await
            .unwrap();
        assert_eq!(res.job.unwrap().namespace, "leader1");
    }
    assert_eq!(leader1_state.calls.load(Ordering::SeqCst), 3);
    assert_eq!(leader2_state.calls.load(Ordering::SeqCst), 0);

    // Non-Unavailable error stays pinned to leader1.
    assert_eq!(
        client.get("missing", false).await.unwrap_err().code(),
        Code::NotFound
    );
    assert_eq!(leader2_state.calls.load(Ordering::SeqCst), 0);

    // Leader1 steps down (503) -> next WS + Unary RPCs fail over and stick to leader2.
    leader1_state.unavailable.store(true, Ordering::SeqCst);
    let mut events = client.invoke(v2::JobSpec::default()).await.unwrap();
    let first = events.message().await.unwrap().unwrap();
    assert_eq!(first.job_id, "leader2");
    assert_eq!(leader2_state.calls.load(Ordering::SeqCst), 1);
    let after = client
        .submit(Some("after".into()), v2::JobSpec::default())
        .await
        .unwrap();
    assert_eq!(after.job.unwrap().namespace, "leader2");

    // WorkerSession skips closed port + 503 WS handshake and connects to leader2.
    let mut worker = WorkerSession::connect(&endpoints, None, v2::Hello::default())
        .await
        .unwrap();
    assert!(matches!(
        worker.messages.message().await.unwrap().unwrap().msg,
        Some(v2::server_message::Msg::Welcome(_))
    ));

    // Mixed dead gRPC + standby WS + live gRPC failover check
    #[derive(Clone)]
    struct DummyGrpc;
    #[tonic::async_trait]
    impl v2::client_server::Client for DummyGrpc {
        type InvokeStream =
            tokio_stream::wrappers::ReceiverStream<Result<v2::ExecutionEvent, Status>>;
        type WatchStream = Self::InvokeStream;
        async fn submit(
            &self,
            _: tonic::Request<v2::SubmitRequest>,
        ) -> Result<tonic::Response<v2::SubmitResponse>, Status> {
            Ok(tonic::Response::new(v2::SubmitResponse {
                job: Some(v2::Job {
                    namespace: "grpc-leader".into(),
                    ..Default::default()
                }),
                created: true,
            }))
        }
        async fn invoke(
            &self,
            _: tonic::Request<tonic::Streaming<v2::InvokeRequest>>,
        ) -> Result<tonic::Response<Self::InvokeStream>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn watch(
            &self,
            _: tonic::Request<v2::WatchRequest>,
        ) -> Result<tonic::Response<Self::WatchStream>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn get_job(
            &self,
            _: tonic::Request<v2::GetJobRequest>,
        ) -> Result<tonic::Response<v2::Job>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn cancel(
            &self,
            _: tonic::Request<v2::CancelRequest>,
        ) -> Result<tonic::Response<v2::Job>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn list_jobs(
            &self,
            _: tonic::Request<v2::ListJobsRequest>,
        ) -> Result<tonic::Response<v2::ListJobsResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
    }
    let grpc_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_url = format!("http://{}", grpc_listener.local_addr().unwrap());
    let grpc_task = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(v2::client_server::ClientServer::new(DummyGrpc))
            .serve_with_incoming(TcpListenerStream::new(grpc_listener))
            .await
            .unwrap();
    });
    let mixed = format!("{closed_http}, {}, {grpc_url}", standby.ws_url);
    let mut mixed_client = ExecutionClient::connect(&mixed).await.unwrap();
    let resp = mixed_client
        .submit(None, v2::JobSpec::default())
        .await
        .unwrap();
    assert_eq!(resp.job.unwrap().namespace, "grpc-leader");
    grpc_task.abort();

    // Mixed closed gRPC -> live WS
    let mixed_to_ws = format!("{closed_http}, {}", leader2.ws_url);
    let mut mixed_ws_client = ExecutionClient::connect(&mixed_to_ws).await.unwrap();
    let resp = mixed_ws_client
        .submit(None, v2::JobSpec::default())
        .await
        .unwrap();
    assert_eq!(resp.job.unwrap().namespace, "leader2");
}

#[tokio::test]
async fn execute_pooled_http_ws_fallback_validation_and_failover_safety() {
    #[derive(Clone, Copy)]
    enum ExecMode {
        OkFinished,
        NotImplemented,
        NotFound,
        Empty200,
        Html200,
        NonTerminal200,
        GatewayTimeout,
        Standby503WithHeader,
        RawProxy503NoHeader,
        MidFlightDrop,
    }

    async fn spawn_exec_mock(mode: ExecMode, name: &str) -> (TestServer, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = Arc::clone(&calls);
        let name_owned = name.to_owned();
        let ws_state = MockState::new(name);
        let app = Router::new()
            .route(
                "/rpc/v2/client/execute",
                post(move |body: Bytes| {
                    let calls = Arc::clone(&calls_clone);
                    let name = name_owned.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        let _ = v2::InvokeStart::decode(body);
                        match mode {
                            ExecMode::OkFinished => proto_response(&v2::ExecutionEvent {
                                job_id: format!("exec-{name}"),
                                event: Some(v2::execution_event::Event::Finished(
                                    v2::ExecutionFinished {
                                        state: v2::JobState::Succeeded as i32,
                                        ..Default::default()
                                    },
                                )),
                                ..Default::default()
                            }),
                            ExecMode::NotImplemented => {
                                http_error(StatusCode::NOT_IMPLEMENTED, None, "unimplemented")
                            }
                            ExecMode::NotFound => {
                                http_error(StatusCode::NOT_FOUND, None, "not found")
                            }
                            ExecMode::Empty200 => Response::builder()
                                .status(StatusCode::OK)
                                .header(axum::http::header::CONTENT_TYPE, "application/x-protobuf")
                                .body(axum::body::Body::empty())
                                .unwrap(),
                            ExecMode::Html200 => Response::builder()
                                .status(StatusCode::OK)
                                .header(axum::http::header::CONTENT_TYPE, "text/html")
                                .body(axum::body::Body::from("<html>ok</html>"))
                                .unwrap(),
                            ExecMode::NonTerminal200 => proto_response(&v2::ExecutionEvent {
                                job_id: "not-done".into(),
                                event: Some(v2::execution_event::Event::Accepted(v2::Accepted {})),
                                ..Default::default()
                            }),
                            ExecMode::GatewayTimeout => {
                                http_error(StatusCode::GATEWAY_TIMEOUT, None, "proxy timeout")
                            }
                            ExecMode::Standby503WithHeader => http_error(
                                StatusCode::SERVICE_UNAVAILABLE,
                                Some(Code::Unavailable),
                                "standby replica",
                            ),
                            ExecMode::RawProxy503NoHeader => http_error(
                                StatusCode::SERVICE_UNAVAILABLE,
                                None,
                                "upstream overloaded",
                            ),
                            ExecMode::MidFlightDrop => unreachable!(),
                        }
                    }
                }),
            )
            .route("/ws/v2/client/invoke", get(handle_invoke))
            .with_state(ws_state);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = if matches!(mode, ExecMode::MidFlightDrop) {
            let calls_drop = Arc::clone(&calls);
            tokio::spawn(async move {
                use tokio::io::AsyncReadExt;
                while let Ok((mut sock, _)) = listener.accept().await {
                    let mut buf = [0u8; 1024];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    if n > 0 {
                        calls_drop.fetch_add(1, Ordering::SeqCst);
                    }
                    drop(sock);
                }
            })
        } else {
            tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            })
        };
        (
            TestServer {
                ws_url: format!("ws://{addr}"),
                task,
            },
            calls,
        )
    }

    // 1. Pooled HTTP execute success.
    let (ok_srv, ok_calls) = spawn_exec_mock(ExecMode::OkFinished, "ok").await;
    let mut client = ExecutionClient::connect(&ok_srv.ws_url).await.unwrap();
    let ev = client.execute(v2::JobSpec::default()).await.unwrap();
    assert_eq!(ev.job_id, "exec-ok");
    assert_eq!(ok_calls.load(Ordering::SeqCst), 1);

    // 2. 501 and 404 fall back cleanly to WS invoke.
    for (mode, name) in [
        (ExecMode::NotImplemented, "fb501"),
        (ExecMode::NotFound, "fb404"),
    ] {
        let (srv, _) = spawn_exec_mock(mode, name).await;
        let mut c = ExecutionClient::connect(&srv.ws_url).await.unwrap();
        let ev = c.execute(v2::JobSpec::default()).await.unwrap();
        assert_eq!(ev.job_id, name);
        assert!(matches!(
            ev.event,
            Some(v2::execution_event::Event::Finished(_))
        ));
    }

    // 3. Empty 200, HTML 200, and non-terminal 200 rejected with Code::Internal.
    for mode in [
        ExecMode::Empty200,
        ExecMode::Html200,
        ExecMode::NonTerminal200,
    ] {
        let (srv, _) = spawn_exec_mock(mode, "bad200").await;
        let mut c = ExecutionClient::connect(&srv.ws_url).await.unwrap();
        assert_eq!(
            c.execute(v2::JobSpec::default()).await.unwrap_err().code(),
            Code::Internal
        );
    }

    // 4. Standby 503 + x-anyserve-grpc-code: 14 fails over to healthy leader2.
    let (standby, _) = spawn_exec_mock(ExecMode::Standby503WithHeader, "standby").await;
    let (leader2, l2_calls) = spawn_exec_mock(ExecMode::OkFinished, "leader2").await;
    let mut c = ExecutionClient::connect(&format!("{},{}", standby.ws_url, leader2.ws_url))
        .await
        .unwrap();
    let ev = c.execute(v2::JobSpec::default()).await.unwrap();
    assert_eq!(ev.job_id, "exec-leader2");
    assert_eq!(l2_calls.load(Ordering::SeqCst), 1);

    // 5. 504 => DeadlineExceeded, raw proxy 503 (no grpc code header), and mid-flight TCP drop
    //    must NEVER retry on leader2!
    for (mode, expected_code) in [
        (ExecMode::GatewayTimeout, Code::DeadlineExceeded),
        (ExecMode::RawProxy503NoHeader, Code::Unavailable),
        (ExecMode::MidFlightDrop, Code::Unavailable),
    ] {
        let (bad1, bad1_calls) = spawn_exec_mock(mode, "bad1").await;
        let (backup, backup_calls) = spawn_exec_mock(ExecMode::OkFinished, "backup").await;
        let mut c = ExecutionClient::connect(&format!("{},{}", bad1.ws_url, backup.ws_url))
            .await
            .unwrap();
        let err = c.execute(v2::JobSpec::default()).await.unwrap_err();
        assert_eq!(err.code(), expected_code);
        assert_eq!(bad1_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            backup_calls.load(Ordering::SeqCst),
            0,
            "execute must not duplicate across endpoints after non-standby failure"
        );
    }
}

#[tokio::test]
async fn single_endpoint_failover_timeout_retries_transient_unavailable() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_bg = Arc::clone(&attempts);
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let counter = Arc::clone(&attempts_bg);
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf).await;
                let n = counter.fetch_add(1, Ordering::SeqCst);
                if n < 2 {
                    let body = b"standby";
                    let resp = format!(
                        "HTTP/1.1 503 Service Unavailable\r\nx-anyserve-grpc-code: 14\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.write_all(body).await;
                } else {
                    let payload = v2::ListJobsResponse {
                        jobs: vec![],
                        next_page_token: String::new(),
                    }
                    .encode_to_vec();
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/x-protobuf\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        payload.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.write_all(&payload).await;
                }
                let _ = stream.shutdown().await;
            });
        }
    });

    let ws_url = format!("ws://{addr}");
    let mut client = ExecutionClient::connect(&ws_url)
        .await
        .unwrap()
        .with_failover_timeout(Duration::from_secs(3));
    let res = client.list(v2::ListJobsRequest::default()).await.unwrap();
    assert!(res.jobs.is_empty());
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    server.abort();
}
