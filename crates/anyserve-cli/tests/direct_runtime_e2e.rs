#![cfg(feature = "direct")]
//! Hermetic integration tests for the iroh direct QUIC data plane against the real Runtime.

use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use anyserve_client::direct::{
    DirectCancel, DirectConfig, DirectEndpoint, DirectError, DirectPath, IrohConnection,
    ObservedPath, PathClassifier,
};
use anyserve_client::execution::{
    Attempt, DirectAttemptError, DirectExecutionEvents, DirectWorkerSession, ExecutionClient,
    WorkerSession, v2,
};
use anyserve_client::{
    DIRECT_PATH_METADATA_KEY, ERROR_CODE_DIRECT_PUBLIC_RELAY_THROTTLED,
    ERROR_CODE_DIRECT_UNSUPPORTED,
};
use anyserve_core::client_service::ClientGrpcService;
use anyserve_core::runtime::Runtime;
use anyserve_core::runtime::api::RuntimeConfig;
use anyserve_core::worker_service::WorkerGrpcService;
use anyserve_proto::v2::client_server::ClientServer;
use bytes::Bytes;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Code, Status};

struct TestServer {
    _runtime: Runtime,
    url: String,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }
}

async fn start_runtime(config: RuntimeConfig) -> TestServer {
    let runtime = Runtime::start(config).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let client = ClientServer::new(ClientGrpcService::new(runtime.clone()));
    let worker = WorkerGrpcService::server(runtime.clone());
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(client)
            .add_service(worker)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                let _ = rx.await;
            })
            .await;
    });
    TestServer {
        _runtime: runtime,
        url: format!("http://{addr}"),
        shutdown: Some(tx),
    }
}

fn direct_cfg() -> DirectConfig {
    DirectConfig {
        disable_relays: true,
        bind_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 0))),
        threshold_bytes: 1024,
        inline_fallback_limit_bytes: 64 * 1024,
        upgrade_window: Duration::from_millis(50),
        idle_timeout: Duration::from_secs(5),
        ..DirectConfig::default()
    }
}

#[derive(Debug)]
struct AlwaysPublicRelay;
impl PathClassifier for AlwaysPublicRelay {
    fn classify(&self, _: &IrohConnection, _: bool) -> ObservedPath {
        ObservedPath::PublicRelayOnly
    }
}

async fn welcome_and_credit(session: &mut WorkerSession, slots: u32) -> v2::Limits {
    let limits = match session.messages.message().await.unwrap().unwrap().msg {
        Some(v2::server_message::Msg::Welcome(w)) => w.limits.unwrap(),
        other => panic!("expected welcome, got {other:?}"),
    };
    send_credit(&session.control, slots).await;
    limits
}

async fn send_credit(control: &tokio::sync::mpsc::Sender<v2::WorkerMessage>, free_slots: u32) {
    control
        .send(v2::WorkerMessage {
            msg: Some(v2::worker_message::Msg::Credit(v2::Credit { free_slots })),
        })
        .await
        .unwrap();
}

async fn next_assign(session: &mut WorkerSession) -> Option<v2::Assign> {
    let assign = match session.messages.message().await.transpose()? {
        Ok(v2::ServerMessage {
            msg: Some(v2::server_message::Msg::Assign(a)),
        }) => a,
        _ => return None,
    };
    session
        .control
        .send(v2::WorkerMessage {
            msg: Some(v2::worker_message::Msg::AssignReply(v2::AssignReply {
                lease_id: assign.lease_id.clone(),
                accepted: true,
                reject_reason: String::new(),
            })),
        })
        .await
        .unwrap();
    Some(assign)
}

fn make_spec(interface: &str, payload: Option<Bytes>, max_attempts: u32) -> v2::JobSpec {
    v2::JobSpec {
        demand: Some(v2::Demand {
            interface: interface.into(),
            ..Default::default()
        }),
        inputs: payload
            .map(|b| {
                vec![v2::Object {
                    body: Some(v2::object::Body::Inline(b)),
                    ..Default::default()
                }]
            })
            .unwrap_or_default(),
        policy: (max_attempts > 0).then(|| v2::ExecutionPolicy {
            max_attempts,
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn finish_direct(
    events: &mut DirectExecutionEvents,
) -> Result<(String, v2::ExecutionFinished), Box<Status>> {
    while let Some(ev) = events.message().await.map_err(Box::new)? {
        if let Some(v2::execution_event::Event::Finished(fin)) = ev.event {
            return Ok((ev.job_id, fin));
        }
    }
    Err(Box::new(Status::unavailable(
        "stream ended without Finished",
    )))
}

#[tokio::test]
async fn direct_object_routing_and_public_relay_fallback() {
    let server = start_runtime(RuntimeConfig::default()).await;

    // 1. Direct worker + non-direct worker on the same interface: direct invoke routes to direct worker.
    let mut nd = WorkerSession::connect(
        &server.url,
        None,
        v2::Hello {
            worker_id: "w-nondirect".into(),
            interfaces: vec!["direct.echo".into()],
            max_concurrency: 1,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let _ = welcome_and_credit(&mut nd, 1).await;
    let nd_hits = Arc::new(AtomicUsize::new(0));
    let nd_hits_w = Arc::clone(&nd_hits);
    let nd_task = tokio::spawn(async move {
        if next_assign(&mut nd).await.is_some() {
            nd_hits_w.fetch_add(1, Ordering::SeqCst);
        }
    });

    let w_ep = DirectEndpoint::bind(direct_cfg()).await.unwrap();
    let mut dw = DirectWorkerSession::connect(
        &server.url,
        None,
        v2::Hello {
            worker_id: "w-direct".into(),
            interfaces: vec!["direct.echo".into()],
            max_concurrency: 2,
            ..Default::default()
        },
        Arc::clone(&w_ep),
    )
    .await
    .unwrap();
    let d_limits = welcome_and_credit(&mut dw.session, 2).await;
    let dw_task = tokio::spawn(async move {
        if let Some(assign) = next_assign(&mut dw.session).await {
            let mut att = dw
                .open_attempt(
                    &assign,
                    &d_limits,
                    Duration::from_secs(5),
                    &DirectCancel::new(),
                )
                .await
                .unwrap();
            let data = match &att.inputs()[0].body {
                Some(v2::object::Body::Inline(b)) => b.clone(),
                _ => Bytes::new(),
            };
            att.finish_succeeded(vec![(data, HashMap::new())])
                .await
                .unwrap();
        }
    });

    // 2. Public-relay throttled worker falls back once inline for small payloads, fails fast for > limit.
    let t_ep = DirectEndpoint::bind(DirectConfig {
        path_classifier: Arc::new(AlwaysPublicRelay),
        ..direct_cfg()
    })
    .await
    .unwrap();
    let mut tw = DirectWorkerSession::connect(
        &server.url,
        None,
        v2::Hello {
            worker_id: "w-throttled".into(),
            interfaces: vec!["throttled.echo".into()],
            max_concurrency: 2,
            ..Default::default()
        },
        Arc::clone(&t_ep),
    )
    .await
    .unwrap();
    let t_limits = welcome_and_credit(&mut tw.session, 2).await;
    let tw_task = tokio::spawn(async move {
        for _ in 0..3 {
            let Some(assign) = next_assign(&mut tw.session).await else {
                break;
            };
            match tw
                .open_attempt(
                    &assign,
                    &t_limits,
                    Duration::from_secs(5),
                    &DirectCancel::new(),
                )
                .await
            {
                Ok(mut att) => {
                    let data = match &att.inputs()[0].body {
                        Some(v2::object::Body::Inline(b)) => b.clone(),
                        _ => Bytes::new(),
                    };
                    att.finish_succeeded(vec![(data, HashMap::new())])
                        .await
                        .unwrap();
                }
                Err(DirectAttemptError::Direct(DirectError::PublicRelayThrottled { .. })) => {}
                Err(other) => panic!("unexpected error: {other:?}"),
            }
            send_credit(&tw.session.control, 2).await;
        }
    });

    tokio::time::sleep(Duration::from_millis(40)).await;
    let mut client = ExecutionClient::connect(&server.url)
        .await
        .unwrap()
        .with_direct(direct_cfg());

    // Direct 16 KiB object transfer routes exclusively to the direct worker.
    let payload = Bytes::from(vec![0x5Au8; 16 * 1024]);
    let mut ev = client
        .invoke_direct(make_spec("direct.echo", Some(payload.clone()), 1))
        .await
        .unwrap();
    let (_, fin) = finish_direct(&mut ev).await.unwrap();
    assert_eq!(fin.state, v2::JobState::Succeeded as i32);
    assert!(matches!(&fin.outputs[0].body, Some(v2::object::Body::Inline(b)) if b == &payload));
    assert_eq!(nd_hits.load(Ordering::SeqCst), 0);

    // Throttled 4 KiB payload falls back inline cleanly and original job records attempt_count == 1.
    let small = Bytes::from(vec![0x11u8; 4 * 1024]);
    let mut fb_ev = client
        .invoke_direct(make_spec("throttled.echo", Some(small.clone()), 3))
        .await
        .unwrap();
    let (_, fb_fin) = finish_direct(&mut fb_ev).await.unwrap();
    assert_eq!(fb_fin.state, v2::JobState::Succeeded as i32);
    assert!(fb_ev.fell_back_inline());
    assert!(matches!(&fb_fin.outputs[0].body, Some(v2::object::Body::Inline(b)) if b == &small));
    let orig = client
        .get(fb_ev.fallback_from_job_id().unwrap(), false)
        .await
        .unwrap();
    assert_eq!(orig.attempt_count, 1);
    assert_eq!(
        orig.error.unwrap().code,
        ERROR_CODE_DIRECT_PUBLIC_RELAY_THROTTLED
    );

    // Throttled 80 KiB payload (> 64 KiB fallback limit) fails fast with FailedPrecondition.
    let mut big_ev = client
        .invoke_direct(make_spec(
            "throttled.echo",
            Some(Bytes::from(vec![0x33u8; 80 * 1024])),
            3,
        ))
        .await
        .unwrap();
    let err = finish_direct(&mut big_ev).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(!big_ev.fell_back_inline());

    nd_task.abort();
    dw_task.await.unwrap();
    tw_task.await.unwrap();
    w_ep.close().await;
    t_ep.close().await;
    client
        .direct_endpoint()
        .await
        .unwrap()
        .unwrap()
        .close()
        .await;
}

#[tokio::test]
async fn non_direct_worker_rejects_direct_uri_as_direct_unsupported() {
    let server = start_runtime(RuntimeConfig::default()).await;
    let mut w = WorkerSession::connect(
        &server.url,
        None,
        v2::Hello {
            worker_id: "w-plain".into(),
            interfaces: vec!["plain.stream".into()],
            max_concurrency: 1,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let limits = welcome_and_credit(&mut w, 1).await;
    let w_task = tokio::spawn(async move {
        if let Some(assign) = next_assign(&mut w).await {
            let err = Attempt::open_stream(&mut w.data, &assign, &limits, Duration::from_secs(5))
                .await
                .err()
                .expect("non-direct worker must reject direct URI");
            assert_eq!(err.code(), Code::FailedPrecondition);
        }
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    let mut client = ExecutionClient::connect(&server.url).await.unwrap();
    let mut events = client
        .invoke(v2::JobSpec {
            demand: Some(v2::Demand {
                interface: "plain.stream".into(),
                ..Default::default()
            }),
            inputs: vec![v2::Object {
                body: Some(v2::object::Body::Uri(
                    "anyserve+iroh://0000000000000000000000000000000000000000000000000000000000000001/0123456789abcdef0123456789abcdef".into(),
                )),
                ..Default::default()
            }],
            policy: Some(v2::ExecutionPolicy {
                max_attempts: 3,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut job_id = String::new();
    let mut fin = None;
    while let Some(ev) = events.message().await.unwrap() {
        job_id = ev.job_id;
        if let Some(v2::execution_event::Event::Finished(f)) = ev.event {
            fin = Some(f);
        }
    }
    let fin = fin.unwrap();
    assert_eq!(fin.state, v2::JobState::Failed as i32);
    assert_eq!(fin.error.unwrap().code, ERROR_CODE_DIRECT_UNSUPPORTED);
    assert_eq!(client.get(&job_id, false).await.unwrap().attempt_count, 1);
    w_task.await.unwrap();
}

#[tokio::test]
async fn full_duplex_p2p_streaming_and_receipt_telemetry() {
    let server = start_runtime(RuntimeConfig::default()).await;
    let w_ep = DirectEndpoint::bind(direct_cfg()).await.unwrap();
    let mut ws = DirectWorkerSession::connect(
        &server.url,
        None,
        v2::Hello {
            worker_id: "w-stream".into(),
            interfaces: vec!["p2p.stream".into()],
            max_concurrency: 2,
            ..Default::default()
        },
        Arc::clone(&w_ep),
    )
    .await
    .unwrap();
    let limits = welcome_and_credit(&mut ws.session, 2).await;
    let w_task = tokio::spawn(async move {
        if let Some(assign) = next_assign(&mut ws.session).await {
            let mut att = ws
                .open_stream_attempt(
                    &assign,
                    &limits,
                    Duration::from_secs(5),
                    &DirectCancel::new(),
                )
                .await
                .unwrap();
            assert!(att.is_p2p());
            assert_eq!(att.direct_path(), Some(DirectPath::Direct));
            att.frame(Bytes::from_static(b"ready"), HashMap::new(), true)
                .await
                .unwrap();
            while let Some(chunk) = att.input_chunk().await.unwrap() {
                let mut rev = chunk.data.to_vec();
                rev.reverse();
                att.frame(Bytes::from(rev), chunk.metadata, false)
                    .await
                    .unwrap();
            }
            att.finish_succeeded(Vec::new()).await.unwrap();
        }
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    let mut client = ExecutionClient::connect(&server.url)
        .await
        .unwrap()
        .with_direct(direct_cfg());
    let mut inv = client
        .invoke_stream_direct(make_spec("p2p.stream", None, 0))
        .await
        .unwrap();
    let sender = inv.sender();
    let send_task = tokio::spawn(async move {
        for part in [b"alpha".as_slice(), b"beta".as_slice()] {
            sender.send(Bytes::copy_from_slice(part)).await.unwrap();
        }
        sender.finish_input().await.unwrap();
    });

    let (mut job_id, mut progress, mut frames) = (String::new(), Vec::new(), Vec::new());
    while let Some(ev) = inv.message().await.unwrap() {
        if !ev.job_id.is_empty() {
            job_id = ev.job_id;
        }
        match ev.event {
            Some(v2::execution_event::Event::Output(out)) if out.progress => {
                progress.push(String::from_utf8(out.data.to_vec()).unwrap());
            }
            Some(v2::execution_event::Event::Output(out)) => {
                frames.push(String::from_utf8(out.data.to_vec()).unwrap());
            }
            Some(v2::execution_event::Event::Finished(fin)) => {
                assert_eq!(fin.state, v2::JobState::Succeeded as i32);
                assert!(fin.outputs.is_empty());
                break;
            }
            _ => {}
        }
    }
    send_task.await.unwrap();
    assert_eq!(progress, vec!["ready"]);
    assert_eq!(frames, vec!["ahpla", "ateb"]);
    assert_eq!(inv.direct_path(), Some(DirectPath::Direct));

    let job = client.get(&job_id, true).await.unwrap();
    assert_eq!(
        job.outputs[0]
            .metadata
            .get(DIRECT_PATH_METADATA_KEY)
            .map(String::as_str),
        Some("direct")
    );
    assert_eq!(
        job.outputs[0]
            .metadata
            .get(anyserve_client::DIRECT_STREAM_CAPABILITY_KEY)
            .map(String::as_str),
        Some("1")
    );

    w_task.await.unwrap();
    w_ep.close().await;
    client
        .direct_endpoint()
        .await
        .unwrap()
        .unwrap()
        .close()
        .await;
}

#[tokio::test]
async fn direct_stream_pre_attach_over_replay_budget_preserves_bytes_and_forbids_truncated_retry() {
    let server = start_runtime(RuntimeConfig::default()).await;

    // Part A: stream > replay_budget (1 MiB floor) BEFORE any worker connects; 100% of bytes must arrive.
    let mut c_cfg = direct_cfg();
    c_cfg.inline_fallback_limit_bytes = 1024 * 1024;
    let mut client = ExecutionClient::connect(&server.url)
        .await
        .unwrap()
        .with_direct(c_cfg);

    let mut inv = client
        .invoke_stream_direct(make_spec("p2p.bigpre", None, 0))
        .await
        .unwrap();
    let chunk1 = Bytes::from(vec![0xA1u8; 768 * 1024]);
    let chunk2 = Bytes::from(vec![0xB2u8; 768 * 1024]);
    let chunk3 = Bytes::from(vec![0xC3u8; 256 * 1024]);
    let expected: Vec<u8> = [chunk1.as_ref(), chunk2.as_ref(), chunk3.as_ref()].concat();

    let sender = inv.sender();
    let (c1, c2, c3) = (chunk1.clone(), chunk2.clone(), chunk3.clone());
    let send_task = tokio::spawn(async move {
        sender.send(c1).await.unwrap();
        sender.send(c2).await.unwrap();
        sender.send(c3).await.unwrap();
        sender.finish_input().await.unwrap();
    });

    // Give Phase A time to pull the first chunk past replay_budget and pause on backpressure.
    tokio::time::sleep(Duration::from_millis(50)).await;

    let w_ep = DirectEndpoint::bind(direct_cfg()).await.unwrap();
    let mut ws = DirectWorkerSession::connect(
        &server.url,
        None,
        v2::Hello {
            worker_id: "w-bigpre".into(),
            interfaces: vec!["p2p.bigpre".into()],
            max_concurrency: 2,
            ..Default::default()
        },
        Arc::clone(&w_ep),
    )
    .await
    .unwrap();
    let limits = welcome_and_credit(&mut ws.session, 2).await;
    let w_task = tokio::spawn(async move {
        let assign = next_assign(&mut ws.session).await.unwrap();
        let mut att = ws
            .open_stream_attempt(
                &assign,
                &limits,
                Duration::from_secs(5),
                &DirectCancel::new(),
            )
            .await
            .unwrap();
        let mut got = Vec::new();
        while let Some(chunk) = att.input_chunk().await.unwrap() {
            got.extend_from_slice(&chunk.data);
        }
        att.frame(Bytes::from(got), HashMap::new(), false)
            .await
            .unwrap();
        att.finish_succeeded(Vec::new()).await.unwrap();
    });

    let mut echoed = Vec::new();
    while let Some(ev) = inv.message().await.unwrap() {
        match ev.event {
            Some(v2::execution_event::Event::Output(out)) if !out.progress => {
                echoed.extend_from_slice(&out.data);
            }
            Some(v2::execution_event::Event::Finished(fin)) => {
                assert_eq!(fin.state, v2::JobState::Succeeded as i32);
                break;
            }
            _ => {}
        }
    }
    send_task.await.unwrap();
    w_task.await.unwrap();
    assert_eq!(
        echoed, expected,
        "pre-attach >replay_budget bytes were lost"
    );

    // Part B: post-overflow retryable failure before exposed output must NOT retry with truncated input.
    let opened_attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let opened_bg = Arc::clone(&opened_attempts);
    let mut ws2 = DirectWorkerSession::connect(
        &server.url,
        None,
        v2::Hello {
            worker_id: "w-overflow-fail".into(),
            interfaces: vec!["p2p.overflow.fail".into()],
            max_concurrency: 2,
            ..Default::default()
        },
        Arc::clone(&w_ep),
    )
    .await
    .unwrap();
    let limits2 = welcome_and_credit(&mut ws2.session, 4).await;
    let w2_task = tokio::spawn(async move {
        while let Some(assign) = next_assign(&mut ws2.session).await {
            if let Ok(mut att) = ws2
                .open_stream_attempt(
                    &assign,
                    &limits2,
                    Duration::from_secs(2),
                    &DirectCancel::new(),
                )
                .await
            {
                opened_bg.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                while let Ok(Some(_)) = att.input_chunk().await {}
                let _ = att
                    .finish_failed(v2::ErrorInfo {
                        code: "retryable_worker_err".into(),
                        message: "boom".into(),
                        retryable: true,
                    })
                    .await;
            }
        }
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    let mut spec = make_spec("p2p.overflow.fail", None, 0);
    spec.policy = Some(v2::ExecutionPolicy {
        max_attempts: 2,
        ..Default::default()
    });
    let mut inv2 = client.invoke_stream_direct(spec).await.unwrap();
    inv2.send(chunk1).await.unwrap();
    inv2.send(chunk2).await.unwrap();
    inv2.finish_input().await.unwrap();

    let mut finished = None;
    while let Some(ev) = inv2.message().await.unwrap() {
        if let Some(v2::execution_event::Event::Finished(fin)) = ev.event {
            finished = Some(fin);
            break;
        }
    }
    let fin = finished.expect("expected terminal interrupted finish after overflow");
    assert_eq!(fin.state, v2::JobState::Failed as i32);
    assert_eq!(
        fin.error.as_ref().map(|e| e.code.as_str()),
        Some(anyserve_client::ERROR_CODE_OUTPUT_INTERRUPTED)
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        opened_attempts.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "must not allow attempt #2 with truncated input after replay buffer overflow"
    );

    w2_task.abort();
    w_ep.close().await;
    if let Some(ep) = client.direct_endpoint_if_initialized() {
        ep.close().await;
    }
}
