//! End-to-end integration tests for the execution runtime, gRPC services,
//! SQLite durability, retries, namespaces, and scheduling policies.

use std::path::PathBuf;
use std::time::Duration;

use anyserve_core::client_service::ClientGrpcService;
use anyserve_core::error::ErrorKind;
use anyserve_core::runtime::Runtime;
use anyserve_core::runtime::api::{
    self, ConflictPolicy, Durability, EventKind, InputMode, InterfacePolicy, InvokeRequest,
    JobSpec, JobState, JournalConfig, Object, PoolTier, RuntimeConfig, SubmitRequest, codes,
};
use anyserve_core::worker_service::WorkerGrpcService;
use anyserve_proto::v2::client_server::ClientServer;
use anyserve_proto::v2::worker_client::WorkerClient;
use anyserve_proto::v2::{self as pb};
use bytes::Bytes;
use futures::StreamExt;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::Streaming;
use tonic::transport::{Channel, Server as TonicServer};

struct Server {
    runtime: Runtime,
    url: String,
    stop: Option<oneshot::Sender<()>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

async fn serve(config: RuntimeConfig) -> Server {
    let runtime = Runtime::start(config).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (stop, rx) = oneshot::channel::<()>();
    let client = ClientServer::new(ClientGrpcService::new(runtime.clone()))
        .max_decoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
        .max_encoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE);
    let worker = WorkerGrpcService::server(runtime.clone());
    tokio::spawn(async move {
        let _ = TonicServer::builder()
            .add_service(client)
            .add_service(worker)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                let _ = rx.await;
            })
            .await;
    });
    Server {
        runtime,
        url,
        stop: Some(stop),
    }
}

fn test_config() -> RuntimeConfig {
    RuntimeConfig {
        heartbeat_interval: Duration::from_millis(50),
        heartbeat_timeout: Duration::from_millis(300),
        default_initial_backoff: Duration::from_millis(10),
        default_max_backoff: Duration::from_millis(40),
        cancel_grace: Duration::from_millis(150),
        ..Default::default()
    }
}

fn job_spec(interface: &str, input: &[u8]) -> JobSpec {
    let mut spec = JobSpec::default();
    spec.demand.interface = interface.to_string();
    spec.inputs
        .push(Object::inline(Bytes::copy_from_slice(input)));
    spec.policy.durability = Some(Durability::Ephemeral);
    spec
}

struct Worker {
    client: WorkerClient<Channel>,
    _tx: mpsc::Sender<pb::WorkerMessage>,
    rx: Streaming<pb::ServerMessage>,
    welcome: pb::Welcome,
}

impl Worker {
    async fn connect(url: &str, hello: pb::Hello) -> Self {
        let mut client = WorkerClient::connect(url.to_string()).await.unwrap();
        let (tx, rx) = mpsc::channel(32);
        tx.send(pb::WorkerMessage {
            msg: Some(pb::worker_message::Msg::Hello(hello)),
        })
        .await
        .unwrap();
        let mut inbound = client
            .session(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        let welcome = match inbound.message().await.unwrap().unwrap().msg {
            Some(pb::server_message::Msg::Welcome(w)) => w,
            other => panic!("expected Welcome, got {other:?}"),
        };
        Self {
            client,
            _tx: tx,
            rx: inbound,
            welcome,
        }
    }

    async fn next_msg(&mut self) -> pb::server_message::Msg {
        tokio::time::timeout(Duration::from_secs(5), self.rx.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .msg
            .unwrap()
    }

    async fn next_assign(&mut self) -> pb::Assign {
        match self.next_msg().await {
            pb::server_message::Msg::Assign(a) => a,
            other => panic!("expected Assign, got {other:?}"),
        }
    }

    async fn attempt(&self, lease_id: &str, generation: u64) -> Attempt {
        let mut client = self.client.clone();
        let (tx, rx) = mpsc::channel(32);
        tx.send(pb::AttemptUp {
            msg: Some(pb::attempt_up::Msg::Open(pb::AttemptOpen {
                lease_id: lease_id.to_string(),
                generation,
                ..Default::default()
            })),
        })
        .await
        .unwrap();
        let mut inbound = client
            .attempt(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        let _opened = inbound.message().await.unwrap().unwrap();
        Attempt { tx, rx: inbound }
    }
}

struct Attempt {
    tx: mpsc::Sender<pb::AttemptUp>,
    rx: Streaming<pb::AttemptDown>,
}

impl Attempt {
    async fn read_inputs(&mut self) -> (Vec<Vec<u8>>, Vec<u8>) {
        let (mut objs, mut params) = (Vec::<Vec<u8>>::new(), Vec::<u8>::new());
        while let Some(msg) = tokio::time::timeout(Duration::from_secs(5), self.rx.message())
            .await
            .unwrap()
            .unwrap()
        {
            if let Some(pb::attempt_down::Msg::Input(d)) = msg.msg {
                if d.last {
                    break;
                }
                if d.parameter_chunk {
                    params.extend_from_slice(&d.data);
                } else if let Some(idx) = d.object_index {
                    let i = idx as usize;
                    if objs.len() <= i {
                        objs.resize_with(i + 1, Vec::new);
                    }
                    objs[i].extend_from_slice(&d.data);
                }
            }
        }
        (objs, params)
    }

    async fn frame(&mut self, sequence: u64, data: &[u8]) {
        self.tx
            .send(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Frame(pb::Frame {
                    sequence,
                    data: Bytes::copy_from_slice(data),
                    ..Default::default()
                })),
            })
            .await
            .unwrap();
        while let Some(msg) = self.rx.message().await.unwrap() {
            if let Some(pb::attempt_down::Msg::Ack(a)) = msg.msg
                && a.up_to_sequence >= sequence
            {
                return;
            }
        }
    }

    async fn finish(&mut self, result: &[u8], outcome: pb::finish::Outcome) -> pb::AttemptFinished {
        if matches!(outcome, pb::finish::Outcome::Succeeded(_)) {
            self.tx
                .send(pb::AttemptUp {
                    msg: Some(pb::attempt_up::Msg::Result(pb::ResultChunk {
                        index: 0,
                        data: Bytes::copy_from_slice(result),
                        last: true,
                        ..Default::default()
                    })),
                })
                .await
                .unwrap();
        }
        self.tx
            .send(pb::AttemptUp {
                msg: Some(pb::attempt_up::Msg::Finish(pb::Finish {
                    outcome: Some(outcome),
                    handler_duration_ms: None,
                })),
            })
            .await
            .unwrap();
        while let Some(msg) = self.rx.message().await.unwrap() {
            if let Some(pb::attempt_down::Msg::Finished(f)) = msg.msg {
                return f;
            }
        }
        panic!("attempt ended without Finished")
    }
}

#[tokio::test]
async fn invoke_streaming_inputs_outputs_and_cancel_on_drop() {
    let mut cfg = test_config();
    cfg.limits.assign_inline_limit = 8;
    let server = serve(cfg).await;
    let mut worker = Worker::connect(
        &server.url,
        pb::Hello {
            worker_id: "w1".into(),
            interfaces: vec!["chat".into()],
            max_concurrency: 2,
            ..Default::default()
        },
    )
    .await;

    // 1. Streaming input + large params + streaming output.
    let mut spec = job_spec("chat", b"hello-world-big");
    spec.params = Bytes::from_static(b"p=1234567890");
    let mut exec = server
        .runtime
        .invoke(InvokeRequest {
            spec,
            input: InputMode::Streaming,
            ..Default::default()
        })
        .await
        .unwrap();
    let sink = exec.take_input().unwrap();
    let assign = worker.next_assign().await;
    assert!(assign.inputs_via_attempt && assign.streaming_input);
    let mut att = worker.attempt(&assign.lease_id, assign.generation).await;
    sink.send(Bytes::from_static(b"streamed"), Default::default())
        .await
        .unwrap();
    sink.finish().await.unwrap();
    let (objs, params) = att.read_inputs().await;
    assert_eq!(
        objs,
        vec![b"hello-world-big".to_vec(), b"streamed".to_vec()]
    );
    assert_eq!(params, b"p=1234567890");

    att.frame(1, b"tok1").await;
    let done = att
        .finish(b"final", pb::finish::Outcome::Succeeded(pb::Succeeded {}))
        .await;
    assert_eq!(done.status, pb::attempt_finished::Status::Committed as i32);

    let mut saw_tok = false;
    let mut saw_finish = false;
    while let Some(ev) = exec.next().await {
        match ev.unwrap().kind {
            EventKind::Output { data, .. } if data == "tok1" => saw_tok = true,
            EventKind::Finished { state, outputs, .. } => {
                assert_eq!(state, JobState::Succeeded);
                assert_eq!(outputs, vec![Object::inline("final")]);
                saw_finish = true;
            }
            _ => {}
        }
    }
    assert!(saw_tok && saw_finish);

    // 2. Dropping an Invoke execution cancels the worker's lease.
    let exec2 = server
        .runtime
        .invoke(InvokeRequest {
            spec: job_spec("chat", b"cancel-me"),
            ..Default::default()
        })
        .await
        .unwrap();
    let a2 = worker.next_assign().await;
    drop(exec2);
    match worker.next_msg().await {
        pb::server_message::Msg::Cancel(c) => assert_eq!(c.lease_id, a2.lease_id),
        other => panic!("expected Cancel, got {other:?}"),
    }
    server.runtime.shutdown().await;
}

#[tokio::test]
async fn retry_never_splices_exposed_output_and_avoids_flaky_worker() {
    let server = serve(test_config()).await;
    let mut flaky = Worker::connect(
        &server.url,
        pb::Hello {
            worker_id: "w-flaky".into(),
            interfaces: vec!["work".into()],
            max_concurrency: 1,
            ..Default::default()
        },
    )
    .await;

    // 1. Unexposed retryable failure retries onto a healthy worker.
    let mut spec = job_spec("work", b"retry");
    spec.policy.max_attempts = Some(2);
    let job = server
        .runtime
        .submit(SubmitRequest {
            spec,
            ..Default::default()
        })
        .await
        .unwrap()
        .job;
    let a1 = flaky.next_assign().await;
    let mut att1 = flaky.attempt(&a1.lease_id, a1.generation).await;
    att1.finish(
        &[],
        pb::finish::Outcome::Failed(pb::ErrorInfo {
            code: "boom".into(),
            message: "transient".into(),
            retryable: true,
        }),
    )
    .await;

    let mut healthy = Worker::connect(
        &server.url,
        pb::Hello {
            worker_id: "w-healthy".into(),
            interfaces: vec!["work".into()],
            max_concurrency: 2,
            ..Default::default()
        },
    )
    .await;
    let a2 = healthy.next_assign().await;
    assert_eq!(a2.attempt_number, 2);
    let mut att2 = healthy.attempt(&a2.lease_id, a2.generation).await;
    att2.finish(b"ok", pb::finish::Outcome::Succeeded(pb::Succeeded {}))
        .await;
    assert_eq!(
        server
            .runtime
            .get_job(&job.job_id, false)
            .await
            .unwrap()
            .state,
        JobState::Succeeded
    );

    // 2. Exposed streaming output fails with OUTPUT_INTERRUPTED without retrying.
    let mut stream_spec = job_spec("work", b"stream");
    stream_spec.policy.max_attempts = Some(3);
    let mut exec = server
        .runtime
        .invoke(InvokeRequest {
            spec: stream_spec,
            ..Default::default()
        })
        .await
        .unwrap();
    let a3 = healthy.next_assign().await;
    let mut att3 = healthy.attempt(&a3.lease_id, a3.generation).await;
    att3.frame(1, b"partial").await;
    att3.finish(
        &[],
        pb::finish::Outcome::Failed(pb::ErrorInfo {
            code: "crash".into(),
            message: "mid-stream".into(),
            retryable: true,
        }),
    )
    .await;
    while let Some(ev) = exec.next().await {
        if let EventKind::Finished { state, error, .. } = ev.unwrap().kind {
            assert_eq!(state, JobState::Failed);
            assert_eq!(error.unwrap().code, codes::OUTPUT_INTERRUPTED);
        }
    }
    server.runtime.shutdown().await;
}

#[tokio::test]
async fn durable_idempotency_restart_recovery_receipt_replay_and_cold_preview() {
    let dir = std::env::temp_dir().join(format!("anyserve-e2e-{}", uuid::Uuid::new_v4()));
    let path: PathBuf = dir.join("journal.sqlite");
    let make_cfg = || RuntimeConfig {
        journal: Some(JournalConfig::new(&path)),
        max_terminal_jobs: 0,
        ..test_config()
    };

    let s1 = serve(make_cfg()).await;
    let mut spec = job_spec("durable", b"in");
    spec.policy.durability = Some(Durability::Durable);
    let first = s1
        .runtime
        .submit(SubmitRequest {
            job_id: Some("idem-1".into()),
            spec: spec.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(first.created);
    let dup = s1
        .runtime
        .submit(SubmitRequest {
            job_id: Some("idem-1".into()),
            spec: spec.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!dup.created);
    let conflict = s1
        .runtime
        .submit(SubmitRequest {
            job_id: Some("idem-1".into()),
            conflict: ConflictPolicy::Fail,
            spec: spec.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(conflict.kind, ErrorKind::Conflict);
    s1.runtime.shutdown().await;

    // Restart recovers the queued durable job.
    let s2 = serve(make_cfg()).await;
    let mut w = Worker::connect(
        &s2.url,
        pb::Hello {
            worker_id: "w1".into(),
            interfaces: vec!["durable".into()],
            max_concurrency: 1,
            ..Default::default()
        },
    )
    .await;
    let a = w.next_assign().await;
    assert_eq!(a.job_id, "idem-1");
    let mut att = w.attempt(&a.lease_id, a.generation).await;
    let payload = vec![b'a'; api::INSPECTION_PREVIEW_BYTES + 64];
    let f = att
        .finish(&payload, pb::finish::Outcome::Succeeded(pb::Succeeded {}))
        .await;
    assert_eq!(f.status, pb::attempt_finished::Status::Committed as i32);

    // Cold job evicted immediately (max_terminal_jobs=0): preview, full read, and receipt replay work.
    let preview = s2.runtime.inspect_job_preview("idem-1").await.unwrap();
    assert_eq!(preview.outputs[0].size_bytes, Some(payload.len()));
    assert_eq!(
        preview.outputs[0].prefix.inline_len(),
        api::INSPECTION_PREVIEW_BYTES
    );
    let cold = s2.runtime.get_job("idem-1", true).await.unwrap();
    assert_eq!(cold.outputs.unwrap()[0].inline_len(), payload.len());

    // Replaying same outcome commits; different outcome is rejected.
    let mut replay_ok = w.attempt(&a.lease_id, a.generation).await;
    assert_eq!(
        replay_ok
            .finish(&payload, pb::finish::Outcome::Succeeded(pb::Succeeded {}))
            .await
            .status,
        pb::attempt_finished::Status::Committed as i32
    );
    let mut replay_bad = w.attempt(&a.lease_id, a.generation).await;
    assert_eq!(
        replay_bad
            .finish(b"other", pb::finish::Outcome::Succeeded(pb::Succeeded {}))
            .await
            .status,
        pb::attempt_finished::Status::Rejected as i32
    );

    s2.runtime.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn pool_tiers_concurrency_cap_reconnect_grace_and_queue_timeout() {
    let mut cfg = test_config();
    cfg.interfaces.insert(
        "tiered".into(),
        InterfacePolicy {
            max_in_flight_per_key: Some(1),
            pool_tiers: vec![
                PoolTier {
                    pool: "edge".into(),
                    spillover_after: Duration::ZERO,
                    reconnect_grace: None,
                },
                PoolTier {
                    pool: "cloud".into(),
                    spillover_after: Duration::from_millis(40),
                    reconnect_grace: None,
                },
            ],
            ..Default::default()
        },
    );
    let server = serve(cfg).await;

    // Cloud worker connects alone -> job waits spillover_after then routes to cloud.
    let mut cloud = Worker::connect(
        &server.url,
        pb::Hello {
            worker_id: "w-cloud".into(),
            pool: "cloud".into(),
            interfaces: vec!["tiered".into()],
            max_concurrency: 2,
            ..Default::default()
        },
    )
    .await;
    let mut s1 = job_spec("tiered", b"1");
    s1.policy.concurrency_key = "k1".into();
    let j1 = server
        .runtime
        .submit(SubmitRequest {
            spec: s1.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .job
        .job_id;
    let j2 = server
        .runtime
        .submit(SubmitRequest {
            spec: s1,
            ..Default::default()
        })
        .await
        .unwrap()
        .job
        .job_id;
    let a1 = cloud.next_assign().await;
    assert_eq!(a1.job_id, j1);
    // Second job with same concurrency_key stays queued while j1 is in flight.
    assert_eq!(
        server.runtime.get_job(&j2, false).await.unwrap().state,
        JobState::Queued
    );

    // Worker reconnects within grace holding its lease and completes j1, unlocking j2.
    let session_id = cloud.welcome.session_id.clone();
    drop(cloud);
    let mut cloud2 = Worker::connect(
        &server.url,
        pb::Hello {
            worker_id: "w-cloud".into(),
            resume_session_id: session_id,
            pool: "cloud".into(),
            interfaces: vec!["tiered".into()],
            max_concurrency: 2,
            held_lease_ids: vec![a1.lease_id.clone()],
            ..Default::default()
        },
    )
    .await;
    assert_eq!(cloud2.welcome.resumed_lease_ids, vec![a1.lease_id.clone()]);
    let mut att1 = cloud2.attempt(&a1.lease_id, a1.generation).await;
    att1.finish(b"ok", pb::finish::Outcome::Succeeded(pb::Succeeded {}))
        .await;
    let a2 = cloud2.next_assign().await;
    assert_eq!(a2.job_id, j2);

    // Queue timeout fails unmatchable job.
    let mut qt = job_spec("nobody", b"x");
    qt.policy.queue_timeout = Some(Duration::from_millis(40));
    let j_qt = server
        .runtime
        .submit(SubmitRequest {
            spec: qt,
            ..Default::default()
        })
        .await
        .unwrap()
        .job
        .job_id;
    let mut watch = server.runtime.watch(&j_qt, 0).unwrap();
    while let Some(ev) = watch.next().await {
        if let EventKind::Finished { state, error, .. } = ev.unwrap().kind {
            assert_eq!(state, JobState::Failed);
            assert_eq!(error.unwrap().code, codes::QUEUE_TIMEOUT);
            break;
        }
    }
    server.runtime.shutdown().await;
}
