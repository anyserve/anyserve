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

use super::*;
use crate::execution::{Attempt, ExecutionClient, WorkerSession};
use crate::{is_ws_endpoint, parse_endpoints};

#[derive(Clone, Default)]
struct MockState {
    name: String,
    unavailable: Arc<AtomicBool>,
    token: Option<String>,
    ns: Option<String>,
    calls: Arc<AtomicUsize>,
    live: bool,
    err_frame: Option<(u8, String)>,
    exec_err: Option<(StatusCode, Option<Code>, &'static str)>,
    dropped: Arc<Notify>,
    inputs: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    frames: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
}

struct Server(String, tokio::task::JoinHandle<()>);
impl Drop for Server {
    fn drop(&mut self) {
        self.1.abort();
    }
}

fn err_resp(status: StatusCode, code: Option<Code>, msg: &str) -> Response {
    let mut b = Response::builder().status(status);
    if let Some(c) = code {
        b = b.header(GRPC_CODE_HEADER, (c as i32).to_string());
    }
    b.body(axum::body::Body::from(msg.to_owned())).unwrap()
}

fn check(st: &MockState, h: &HeaderMap) -> Result<(), Response> {
    if st.unavailable.load(Ordering::SeqCst) {
        return Err(err_resp(
            StatusCode::SERVICE_UNAVAILABLE,
            Some(Code::Unavailable),
            "standby",
        ));
    }
    if let Some(ns) = &st.ns
        && h.get(NAMESPACE_HEADER).and_then(|v| v.to_str().ok()) != Some(ns.as_str())
    {
        return Err(err_resp(
            StatusCode::BAD_REQUEST,
            Some(Code::InvalidArgument),
            "bad ns",
        ));
    }
    if let Some(tok) = &st.token
        && h.get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            != Some(tok.as_str())
    {
        return Err(err_resp(
            StatusCode::UNAUTHORIZED,
            Some(Code::Unauthenticated),
            "bad tok",
        ));
    }
    Ok(())
}

fn env_ok<M: ProstMessage>(msg: &M) -> AxumMsg {
    let mut buf = Vec::with_capacity(1 + msg.encoded_len());
    buf.push(WS_MSG_TAG);
    msg.encode(&mut buf).unwrap();
    AxumMsg::Binary(buf)
}

fn proto_ok<M: ProstMessage>(msg: &M) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, PROTOBUF_CONTENT_TYPE)
        .body(axum::body::Body::from(msg.encode_to_vec()))
        .unwrap()
}

fn fin_ev(job_id: &str) -> v2::ExecutionEvent {
    v2::ExecutionEvent {
        job_id: job_id.into(),
        sequence: 2,
        event: Some(v2::execution_event::Event::Finished(
            v2::ExecutionFinished {
                state: v2::JobState::Succeeded as i32,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

async fn handle_invoke_ws(mut sock: WebSocket, st: MockState) {
    let Some(Ok(AxumMsg::Binary(raw))) = sock.recv().await else {
        return;
    };
    let req = v2::InvokeRequest::decode(raw.as_slice()).unwrap();
    let streaming = matches!(
        req.msg,
        Some(v2::invoke_request::Msg::Start(v2::InvokeStart {
            streaming_input: true,
            ..
        }))
    );
    if let Some((c, m)) = &st.err_frame {
        let mut buf = vec![WS_ERR_TAG, *c];
        buf.extend_from_slice(m.as_bytes());
        let _ = sock.send(AxumMsg::Binary(buf)).await;
        return;
    }
    let _ = sock
        .send(env_ok(&v2::ExecutionEvent {
            job_id: st.name.clone(),
            sequence: 1,
            event: Some(v2::execution_event::Event::Accepted(v2::Accepted {})),
            ..Default::default()
        }))
        .await;
    if st.live {
        while let Some(Ok(m)) = sock.recv().await {
            if matches!(m, AxumMsg::Close(_)) {
                break;
            }
        }
        st.dropped.notify_one();
        return;
    }
    if streaming {
        while let Some(Ok(AxumMsg::Binary(bin))) = sock.recv().await {
            match v2::InvokeRequest::decode(bin.as_slice()).unwrap().msg {
                Some(v2::invoke_request::Msg::Input(c)) => {
                    st.inputs.lock().unwrap().push(c.data.to_vec())
                }
                Some(v2::invoke_request::Msg::InputEnd(_)) => break,
                _ => {}
            }
        }
    }
    let _ = sock.send(env_ok(&fin_ev(&st.name))).await;
    let _ = sock.close().await;
}

async fn handle_attempt_ws(mut sock: WebSocket, st: MockState) {
    let _ = sock.recv().await;
    let _ = sock
        .send(env_ok(&v2::AttemptDown {
            msg: Some(v2::attempt_down::Msg::Opened(v2::AttemptOpened {
                resume_from_sequence: 0,
                terminal_replay: false,
            })),
        }))
        .await;
    while let Some(Ok(AxumMsg::Binary(bin))) = sock.recv().await {
        match v2::AttemptUp::decode(bin.as_slice()).unwrap().msg {
            Some(v2::attempt_up::Msg::Frame(f)) => {
                st.frames.lock().unwrap().push(f.data.to_vec());
                let _ = sock
                    .send(env_ok(&v2::AttemptDown {
                        msg: Some(v2::attempt_down::Msg::Ack(v2::Ack {
                            up_to_sequence: f.sequence,
                            result_bytes: 0,
                        })),
                    }))
                    .await;
            }
            Some(v2::attempt_up::Msg::Finish(_)) => {
                let _ = sock
                    .send(env_ok(&v2::AttemptDown {
                        msg: Some(v2::attempt_down::Msg::Finished(v2::AttemptFinished {
                            status: v2::attempt_finished::Status::Committed as i32,
                            reason: String::new(),
                        })),
                    }))
                    .await;
                break;
            }
            _ => {}
        }
    }
}

async fn spawn_mock(state: MockState) -> Server {
    use anyserve_proto::wire::*;
    let app = Router::new()
        .route(
            RPC_CLIENT_SUBMIT_PATH,
            post(
                |State(st): State<MockState>, h: HeaderMap, b: Bytes| async move {
                    st.calls.fetch_add(1, Ordering::SeqCst);
                    if let Err(r) = check(&st, &h) {
                        return r;
                    }
                    let req = v2::SubmitRequest::decode(b).unwrap();
                    proto_ok(&v2::SubmitResponse {
                        job: Some(v2::Job {
                            job_id: if req.job_id.is_empty() {
                                st.name
                            } else {
                                req.job_id
                            },
                            ..Default::default()
                        }),
                        created: true,
                    })
                },
            ),
        )
        .route(
            RPC_CLIENT_GET_JOB_PATH,
            post(
                |State(st): State<MockState>, h: HeaderMap, b: Bytes| async move {
                    if let Err(r) = check(&st, &h) {
                        return r;
                    }
                    let req = v2::GetJobRequest::decode(b).unwrap();
                    proto_ok(&v2::Job {
                        job_id: req.job_id,
                        state: v2::JobState::Succeeded as i32,
                        ..Default::default()
                    })
                },
            ),
        )
        .route(
            RPC_CLIENT_CANCEL_PATH,
            post(
                |State(st): State<MockState>, h: HeaderMap, b: Bytes| async move {
                    if let Err(r) = check(&st, &h) {
                        return r;
                    }
                    let req = v2::CancelRequest::decode(b).unwrap();
                    proto_ok(&v2::Job {
                        job_id: req.job_id,
                        state: v2::JobState::Cancelled as i32,
                        ..Default::default()
                    })
                },
            ),
        )
        .route(
            RPC_CLIENT_LIST_JOBS_PATH,
            post(
                |State(st): State<MockState>, h: HeaderMap, _: Bytes| async move {
                    if let Err(r) = check(&st, &h) {
                        return r;
                    }
                    proto_ok(&v2::ListJobsResponse {
                        jobs: vec![v2::Job {
                            job_id: st.name,
                            ..Default::default()
                        }],
                        ..Default::default()
                    })
                },
            ),
        )
        .route(
            RPC_CLIENT_EXECUTE_PATH,
            post(
                |State(st): State<MockState>, h: HeaderMap, _: Bytes| async move {
                    st.calls.fetch_add(1, Ordering::SeqCst);
                    if let Err(r) = check(&st, &h) {
                        return r;
                    }
                    if let Some((s, c, m)) = st.exec_err {
                        return err_resp(s, c, m);
                    }
                    proto_ok(&fin_ev(&st.name))
                },
            ),
        )
        .route(
            WS_CLIENT_INVOKE_PATH,
            get(
                |State(st): State<MockState>, h: HeaderMap, ws: WebSocketUpgrade| async move {
                    if let Err(r) = check(&st, &h) {
                        return r;
                    }
                    ws.on_upgrade(move |sock| handle_invoke_ws(sock, st))
                },
            ),
        )
        .route(
            WS_CLIENT_WATCH_PATH,
            get(
                |State(st): State<MockState>, h: HeaderMap, ws: WebSocketUpgrade| async move {
                    if let Err(r) = check(&st, &h) {
                        return r;
                    }
                    ws.on_upgrade(move |mut sock| async move {
                        let _ = sock.recv().await;
                        let _ = sock.send(env_ok(&fin_ev(&st.name))).await;
                        let _ = sock.close().await;
                    })
                },
            ),
        )
        .route(
            WS_WORKER_SESSION_PATH,
            get(
                |State(st): State<MockState>, h: HeaderMap, ws: WebSocketUpgrade| async move {
                    if let Err(r) = check(&st, &h) {
                        return r;
                    }
                    ws.on_upgrade(move |mut sock| async move {
                        let _ = sock.recv().await;
                        let _ = sock
                            .send(env_ok(&v2::ServerMessage {
                                msg: Some(v2::server_message::Msg::Welcome(v2::Welcome {
                                    session_id: "s1".into(),
                                    generation: 1,
                                    ..Default::default()
                                })),
                            }))
                            .await;
                        let _ = sock.recv().await;
                    })
                },
            ),
        )
        .route(
            WS_WORKER_ATTEMPT_PATH,
            get(
                |State(st): State<MockState>, h: HeaderMap, ws: WebSocketUpgrade| async move {
                    if let Err(r) = check(&st, &h) {
                        return r;
                    }
                    ws.on_upgrade(move |sock| handle_attempt_ws(sock, st))
                },
            ),
        )
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    Server(
        format!("ws://{addr}"),
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        }),
    )
}

#[test]
fn endpoint_parsing_headers_and_status_decoding() {
    assert_eq!(
        parse_endpoints(" http://a:1 , ws://c:3/ , wss://d/v2 ").unwrap(),
        vec!["http://a:1", "ws://c:3/", "wss://d/v2"]
    );
    assert!(
        is_ws_endpoint("ws://h:1") && is_ws_endpoint("WSS://h") && !is_ws_endpoint("http://h:1")
    );
    for bad in ["", "ftp://x", "ws://", "ws:///p", "localhost:3001"] {
        assert!(parse_endpoints(bad).is_err());
    }
    assert_eq!(ws_to_http_base("WSS://h/p").unwrap(), "https://h/p");
    assert_eq!(ws_to_http_base("ws://h:1").unwrap(), "http://h:1");
    assert!(ws_to_http_base("http://h").is_err());

    let mut hdrs = http::HeaderMap::new();
    hdrs.insert(
        GRPC_CODE_HEADER,
        http::HeaderValue::from(Code::Unavailable as i32),
    );
    let st = status_from_http_parts(http::StatusCode::BAD_GATEWAY, &hdrs, b"standby");
    assert_eq!((st.code(), st.message()), (Code::Unavailable, "standby"));
    assert_eq!(
        status_from_http_parts(
            http::StatusCode::TOO_MANY_REQUESTS,
            &http::HeaderMap::new(),
            b""
        )
        .code(),
        Code::ResourceExhausted
    );
}

#[tokio::test]
async fn ws_unary_streaming_errors_and_worker_attempt_round_trip() {
    let st = MockState {
        name: "ws-1".into(),
        token: Some("tok".into()),
        ns: Some("ns-a".into()),
        ..Default::default()
    };
    let srv = spawn_mock(st.clone()).await;

    let mut c = ExecutionClient::connect_with_options(&srv.0, Some("tok"), Some("ns-a"))
        .await
        .unwrap();
    assert_eq!(
        c.submit(Some("j1".into()), Default::default())
            .await
            .unwrap()
            .job
            .unwrap()
            .job_id,
        "j1"
    );
    assert_eq!(
        c.get("j1", false).await.unwrap().state,
        v2::JobState::Succeeded as i32
    );
    assert_eq!(
        c.cancel("j1", "x").await.unwrap().state,
        v2::JobState::Cancelled as i32
    );
    assert_eq!(c.list(Default::default()).await.unwrap().jobs.len(), 1);

    let inv = c.invoke_stream(Default::default()).await.unwrap();
    inv.send(Bytes::from_static(b"chunk-1")).await.unwrap();
    inv.finish_input().await.unwrap();
    let mut evs = inv.events;
    let mut saw_fin = false;
    while let Some(ev) = evs.message().await.unwrap() {
        saw_fin |= matches!(ev.event, Some(v2::execution_event::Event::Finished(_)));
    }
    assert!(saw_fin && st.inputs.lock().unwrap().as_slice() == [b"chunk-1".to_vec()]);
    assert!(matches!(
        c.watch("j1", 0)
            .await
            .unwrap()
            .message()
            .await
            .unwrap()
            .unwrap()
            .event,
        Some(v2::execution_event::Event::Finished(_))
    ));

    let mut ws = WorkerSession::connect_with_namespace(
        &srv.0,
        Some("tok"),
        Some("ns-a"),
        Default::default(),
    )
    .await
    .unwrap();
    assert!(matches!(
        ws.messages.message().await.unwrap().unwrap().msg,
        Some(v2::server_message::Msg::Welcome(_))
    ));
    let limits = v2::Limits {
        max_chunk_bytes: 1024,
        attempt_window_bytes: 4096,
        ..Default::default()
    };
    let mut att = Attempt::open(
        &mut ws.data,
        &Default::default(),
        &limits,
        Duration::from_secs(1),
    )
    .await
    .unwrap();
    att.frame(Bytes::from_static(b"f1"), HashMap::new(), false)
        .await
        .unwrap();
    att.finish(&[], v2::finish::Outcome::Succeeded(v2::Succeeded {}))
        .await
        .unwrap();
    assert_eq!(st.frames.lock().unwrap().as_slice(), &[b"f1".to_vec()]);

    let err_srv = spawn_mock(MockState {
        err_frame: Some((Code::FailedPrecondition as u8, "bad".into())),
        ..Default::default()
    })
    .await;
    let mut ec = ExecutionClient::connect_with_token(&err_srv.0, None)
        .await
        .unwrap();
    assert_eq!(
        ec.invoke(Default::default())
            .await
            .unwrap()
            .message()
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );

    let live_st = MockState {
        live: true,
        ..Default::default()
    };
    let live_srv = spawn_mock(live_st.clone()).await;
    let mut lc = ExecutionClient::connect_with_token(&live_srv.0, None)
        .await
        .unwrap();
    let mut evs = lc.invoke(Default::default()).await.unwrap();
    let _ = evs.message().await.unwrap();
    drop(evs);
    tokio::time::timeout(Duration::from_secs(2), live_st.dropped.notified())
        .await
        .unwrap();
}

#[tokio::test]
async fn execute_fallback_failover_auth_no_retry_and_failover_timeout() {
    let fb = spawn_mock(MockState {
        name: "fb".into(),
        exec_err: Some((StatusCode::NOT_IMPLEMENTED, Some(Code::Unimplemented), "no")),
        ..Default::default()
    })
    .await;
    let mut c = ExecutionClient::connect_with_token(&fb.0, None)
        .await
        .unwrap();
    assert_eq!(c.execute(Default::default()).await.unwrap().job_id, "fb");

    let s1 = spawn_mock(MockState {
        name: "standby".into(),
        unavailable: Arc::new(AtomicBool::new(true)),
        ..Default::default()
    })
    .await;
    let s2 = spawn_mock(MockState {
        name: "leader".into(),
        ..Default::default()
    })
    .await;
    let mut multi = ExecutionClient::connect_with_token(&format!("{},{}", s1.0, s2.0), None)
        .await
        .unwrap();
    assert_eq!(
        multi.execute(Default::default()).await.unwrap().job_id,
        "leader"
    );

    let a1 = spawn_mock(MockState {
        token: Some("sec".into()),
        ..Default::default()
    })
    .await;
    let a2_st = MockState::default();
    let a2 = spawn_mock(a2_st.clone()).await;
    let mut bad = ExecutionClient::connect_with_token(&format!("{},{}", a1.0, a2.0), Some("wrong"))
        .await
        .unwrap();
    assert_eq!(
        bad.submit(None, Default::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert_eq!(a2_st.calls.load(Ordering::SeqCst), 0);

    // 504 DeadlineExceeded must never fail over to a second endpoint on execute.
    let t1 = spawn_mock(MockState {
        exec_err: Some((
            StatusCode::GATEWAY_TIMEOUT,
            Some(Code::DeadlineExceeded),
            "timeout",
        )),
        ..Default::default()
    })
    .await;
    let t2_st = MockState::default();
    let t2 = spawn_mock(t2_st.clone()).await;
    let mut no_retry = ExecutionClient::connect_with_token(&format!("{},{}", t1.0, t2.0), None)
        .await
        .unwrap();
    assert_eq!(
        no_retry
            .execute(Default::default())
            .await
            .unwrap_err()
            .code(),
        Code::DeadlineExceeded
    );
    assert_eq!(t2_st.calls.load(Ordering::SeqCst), 0);

    let flag = Arc::new(AtomicBool::new(true));
    let fl = spawn_mock(MockState {
        name: "rec".into(),
        unavailable: Arc::clone(&flag),
        ..Default::default()
    })
    .await;
    let mut rc = ExecutionClient::connect_with_token(&fl.0, None)
        .await
        .unwrap()
        .with_failover_timeout(Duration::from_secs(2));
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(120)).await;
        flag.store(false, Ordering::SeqCst);
    });
    assert_eq!(rc.execute(Default::default()).await.unwrap().job_id, "rec");
}
