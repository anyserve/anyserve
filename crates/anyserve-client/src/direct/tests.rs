use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Code, Request, Response, Status, Streaming};

use super::*;
use crate::execution::{Attempt, DirectWorkerSession, ExecutionClient, v2};
use crate::{
    DIRECT_CAPABILITY_KEY, DIRECT_STREAM_CAPABILITY_KEY, ERROR_CODE_DIRECT_PUBLIC_RELAY_THROTTLED,
    ERROR_CODE_DIRECT_UNSUPPORTED, OBJECT_SHA256_METADATA_KEY, OBJECT_SIZE_METADATA_KEY,
    is_direct_uri, redact_direct_uri,
};

#[derive(Debug)]
struct AlwaysPublicRelay;

impl PathClassifier for AlwaysPublicRelay {
    fn classify(&self, _: &iroh::endpoint::Connection, _: bool) -> ObservedPath {
        ObservedPath::PublicRelayOnly
    }
}

fn local_cfg() -> DirectConfig {
    DirectConfig {
        disable_relays: true,
        bind_addr: Some(([127, 0, 0, 1], 0).into()),
        relay_url: None,
        secret_key_path: None,
        threshold_bytes: 1024,
        inline_fallback_limit_bytes: 64 * 1024,
        upgrade_window: Duration::from_millis(50),
        idle_timeout: Duration::from_secs(5),
        input_token_ttl: Duration::from_secs(30),
        output_cache_max_bytes: 16 * 1024 * 1024,
        output_cache_ttl: Duration::from_secs(30),
        ..Default::default()
    }
}

fn obj_meta(sha: String, sz: u64) -> HashMap<String, String> {
    HashMap::from([
        (OBJECT_SHA256_METADATA_KEY.into(), sha),
        (OBJECT_SIZE_METADATA_KEY.into(), sz.to_string()),
    ])
}

#[tokio::test]
async fn direct_uri_redaction_secret_key_and_allowed_peers() {
    let dir = std::env::temp_dir().join(format!("anyserve-p2p-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let key_path = dir.join("peer.key");

    assert!(load_endpoint_id(&key_path).is_err());
    let expected_id = generate_or_load_endpoint_id(&key_path).unwrap();
    assert_eq!(load_endpoint_id(&key_path).unwrap(), expected_id);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(
            std::fs::metadata(&key_path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    let mut cfg = local_cfg();
    cfg.secret_key_path = Some(key_path);
    cfg.advertise_direct_addrs = false;
    let ep = DirectEndpoint::bind(cfg).await.unwrap();
    assert_eq!(ep.id(), expected_id);

    let (hidden, _, _, _g) = ep.stage_input(Bytes::from_static(b"hi"), 2).unwrap();
    assert!(is_direct_uri(&hidden) && !hidden.contains("addr="));

    let full = format!(
        "anyserve+iroh://{}/secret-tok?relay=https://r.example/&addr=1.2.3.4:9#f",
        ep.id()
    );
    let red = redact_direct_uri(&full);
    assert!(!red.contains("secret-tok") && !red.contains("1.2.3.4"));
    assert!(red.contains("/[redacted]") && red.contains("addr=[redacted]#f"));
    assert!(!format!("{:?}", decode_direct_uri(&full).unwrap()).contains("secret-tok"));

    let ep_ok = DirectEndpoint::bind(local_cfg()).await.unwrap();
    let ep_bad = DirectEndpoint::bind(local_cfg()).await.unwrap();
    let mut strict_cfg = local_cfg();
    strict_cfg.allowed_peers = Some(vec![ep_ok.id()]);
    let ep_strict = DirectEndpoint::bind(strict_cfg).await.unwrap();

    let (uri, sha, sz, _g) = ep_strict
        .stage_input(Bytes::from_static(b"secret"), 4)
        .unwrap();
    let meta = obj_meta(sha, sz);
    let cancel = DirectCancel::new();
    let (got, rep) = ep_ok.fetch_object(&uri, &meta, &cancel).await.unwrap();
    assert_eq!(
        (got.as_ref(), rep.path),
        (b"secret".as_slice(), DirectPath::Direct)
    );
    assert!(ep_bad.fetch_object(&uri, &meta, &cancel).await.is_err());

    let (bad_uri, _, _, _bg) = ep_bad.stage_input(Bytes::from_static(b"x"), 2).unwrap();
    assert!(
        ep_strict
            .fetch_object(&bad_uri, &HashMap::new(), &cancel)
            .await
            .is_err()
    );

    for e in [ep, ep_ok, ep_bad, ep_strict] {
        e.close().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn direct_objects_sha256_limits_ack_eviction_cancel_and_ping() {
    let srv = DirectEndpoint::bind(local_cfg()).await.unwrap();
    let cli = DirectEndpoint::bind(local_cfg()).await.unwrap();
    let cancel = DirectCancel::new();

    let payload = Bytes::from(vec![0x5a; 4096]);
    let (uri, sha, sz, mut guard) = srv.stage_input(payload.clone(), 2).unwrap();
    let meta = obj_meta(sha, sz);
    assert_eq!(
        cli.fetch_object(&uri, &meta, &cancel).await.unwrap().0,
        payload
    );
    assert!(cli.status().pooled_connections >= 1);

    let bad_meta = HashMap::from([(OBJECT_SHA256_METADATA_KEY.into(), "0".repeat(64))]);
    assert!(matches!(
        cli.fetch_object(&uri, &bad_meta, &cancel)
            .await
            .unwrap_err(),
        DirectError::Sha256Mismatch { .. }
    ));
    assert!(matches!(
        cli.fetch_object(&uri, &meta, &cancel).await.unwrap_err(),
        DirectError::FetchLimitExceeded
    ));
    guard.revoke_now();
    assert_eq!(srv.store().stats().0, 0);

    let (out_uri, out_sha, out_sz) = srv.stage_output(Bytes::from(vec![7u8; 2048])).unwrap();
    let out_meta = obj_meta(out_sha, out_sz);
    assert_eq!(
        cli.fetch_object(&out_uri, &out_meta, &cancel)
            .await
            .unwrap()
            .0
            .len(),
        2048
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(srv.store().stats().1, 0);

    let c2 = DirectCancel::new();
    c2.cancel();
    assert!(matches!(
        cli.fetch_object(&out_uri, &out_meta, &c2)
            .await
            .unwrap_err(),
        DirectError::Cancelled
    ));

    // File-backed staging + fetch_object_to_writer (tokio::fs::File flush) + LazyDirectEndpoint.
    let fpath =
        std::env::temp_dir().join(format!("anyserve-p2p-file-{}.bin", uuid::Uuid::new_v4()));
    let fdest =
        std::env::temp_dir().join(format!("anyserve-p2p-dest-{}.bin", uuid::Uuid::new_v4()));
    let fbytes = vec![0x33u8; 32 * 1024];
    std::fs::write(&fpath, &fbytes).unwrap();
    let (furi, fsha, fsz, _fg) = srv.stage_input_file(&fpath, 2).await.unwrap();
    let mut dest_file = tokio::fs::File::create(&fdest).await.unwrap();
    let rep = cli
        .fetch_object_to_writer(&furi, &obj_meta(fsha, fsz), &cancel, &mut dest_file)
        .await
        .unwrap();
    drop(dest_file);
    assert_eq!(
        (std::fs::read(&fdest).unwrap().as_slice(), rep.bytes),
        (fbytes.as_slice(), fsz)
    );
    let _ = std::fs::remove_file(&fdest);

    let (fout_uri, fout_sha, fout_sz) = srv.stage_output_file(&fpath).await.unwrap();
    let (got_fout, _) = cli
        .fetch_object(&fout_uri, &obj_meta(fout_sha, fout_sz), &cancel)
        .await
        .unwrap();
    assert_eq!(got_fout.as_ref(), fbytes.as_slice());
    let _ = std::fs::remove_file(&fpath);

    let lazy = LazyDirectEndpoint::from_existing(Arc::clone(&cli));
    assert_eq!(lazy.get_if_initialized().unwrap().id(), cli.id());
    assert_eq!(lazy.config().threshold_bytes, cli.config().threshold_bytes);

    let ping = cli.ping_peer(srv.addr(), &cancel).await.unwrap();
    assert_eq!((ping.peer_id, ping.path), (srv.id(), DirectPath::Direct));

    // Failing local AsyncWrite must fail immediately without triggering offset-resume retry or double-writing.
    struct FailAfterBytes {
        written: usize,
        limit: usize,
    }
    impl tokio::io::AsyncWrite for FailAfterBytes {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            let rem = self.limit.saturating_sub(self.written);
            if rem == 0 {
                return std::task::Poll::Ready(Err(std::io::Error::other("disk full")));
            }
            let n = buf.len().min(rem);
            self.written += n;
            std::task::Poll::Ready(Ok(n))
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }
    let big = Bytes::from(vec![0x5Au8; 256 * 1024]);
    let (w_uri, w_sha, w_sz, _wg) = srv.stage_input(big.clone(), 2).unwrap();
    let mut bad_writer = FailAfterBytes {
        written: 0,
        limit: 16 * 1024,
    };
    let w_err = cli
        .fetch_object_to_writer(
            &w_uri,
            &obj_meta(w_sha.clone(), w_sz),
            &cancel,
            &mut bad_writer,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&w_err, DirectError::Protocol(m) if m.contains("disk full")),
        "unexpected error: {w_err:?}"
    );
    assert_eq!(bad_writer.written, 16 * 1024);
    // Remaining fetch #2 must still be available (proves failing write consumed only 1 fetch, 0 retries).
    let (verified, _) = cli
        .fetch_object(&w_uri, &obj_meta(w_sha, w_sz), &cancel)
        .await
        .unwrap();
    assert_eq!(verified, big);

    srv.close().await;
    cli.close().await;
}

#[tokio::test]
async fn duplex_p2p_stream_and_output_exposed_guard() {
    let cli_ep = DirectEndpoint::bind(local_cfg()).await.unwrap();
    let wrk_ep = DirectEndpoint::bind(local_cfg()).await.unwrap();
    let cancel = DirectCancel::new();

    let (uri, mut rx, guard) = cli_ep.register_stream_rendezvous(2).unwrap();
    let dial = {
        let (ep, uri, c) = (Arc::clone(&wrk_ep), uri.clone(), cancel.clone());
        tokio::spawn(async move { ep.dial_stream(&uri, "att-1", &c).await.unwrap() })
    };
    let cs = rx.recv().await.unwrap();
    assert_eq!((cs.peer_id(), cs.attempt_id()), (wrk_ep.id(), "att-1"));
    let mut ws = dial.await.unwrap();
    assert_eq!(ws.peer_id(), cli_ep.id());
    let (mut c_tx, mut c_rx) = cs.split();

    c_tx.send_input(Bytes::from_static(b"hello"), &HashMap::new(), &cancel)
        .await
        .unwrap();
    let m = HashMap::from([("k".into(), "v".into())]);
    c_tx.send_input(Bytes::from_static(b"world"), &m, &cancel)
        .await
        .unwrap();
    c_tx.send_input_end(&cancel).await.unwrap();

    assert!(matches!(
        ws.recv_input(&cancel).await.unwrap(),
        Some(DirectStreamInput::Chunk { data, metadata }) if data.as_ref() == b"hello" && metadata.is_empty()
    ));
    assert!(matches!(
        ws.recv_input(&cancel).await.unwrap(),
        Some(DirectStreamInput::Chunk { data, metadata }) if data.as_ref() == b"world" && metadata.get("k").map(String::as_str) == Some("v")
    ));
    assert!(matches!(
        ws.recv_input(&cancel).await.unwrap(),
        Some(DirectStreamInput::End)
    ));

    ws.send_output(
        Bytes::from_static(b"out-1"),
        &HashMap::new(),
        false,
        &cancel,
    )
    .await
    .unwrap();
    guard.mark_output_exposed();
    assert!(wrk_ep.dial_stream(&uri, "att-2", &cancel).await.is_err());

    let fin = {
        let c = cancel.clone();
        tokio::spawn(async move {
            ws.finish_and_wait_ack(&c).await.unwrap();
            ws.report()
        })
    };
    assert!(matches!(
        c_rx.recv_frame(&cancel).await.unwrap(),
        Some(DirectStreamFrame::Output { data, progress: false, .. }) if data.as_ref() == b"out-1"
    ));
    assert!(matches!(
        c_rx.recv_frame(&cancel).await.unwrap(),
        Some(DirectStreamFrame::Done {
            bytes_in: 10,
            bytes_out: 5
        })
    ));
    c_tx.send_ack_done(&cancel).await.unwrap();
    let report = fin.await.unwrap();
    assert_eq!(
        (report.peer_id, report.bytes_in, report.bytes_out),
        (cli_ep.id(), 10, 5)
    );

    cli_ep.close().await;
    wrk_ep.close().await;
}

#[derive(Clone)]
struct TinyControl {
    tx: mpsc::Sender<(
        v2::JobSpec,
        mpsc::Sender<Result<v2::ExecutionEvent, Status>>,
    )>,
}

#[tonic::async_trait]
impl v2::client_server::Client for TinyControl {
    type InvokeStream = ReceiverStream<Result<v2::ExecutionEvent, Status>>;
    type WatchStream = Self::InvokeStream;
    async fn invoke(
        &self,
        req: Request<Streaming<v2::InvokeRequest>>,
    ) -> Result<Response<Self::InvokeStream>, Status> {
        let Some(v2::InvokeRequest {
            msg: Some(v2::invoke_request::Msg::Start(s)),
        }) = req.into_inner().message().await?
        else {
            return Err(Status::invalid_argument("missing start"));
        };
        let (tx, rx) = mpsc::channel(4);
        self.tx
            .send((s.spec.unwrap_or_default(), tx))
            .await
            .unwrap();
        Ok(Response::new(ReceiverStream::new(rx)))
    }
    async fn watch(
        &self,
        _: Request<v2::WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn submit(
        &self,
        _: Request<v2::SubmitRequest>,
    ) -> Result<Response<v2::SubmitResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn get_job(&self, _: Request<v2::GetJobRequest>) -> Result<Response<v2::Job>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn cancel(&self, _: Request<v2::CancelRequest>) -> Result<Response<v2::Job>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn list_jobs(
        &self,
        _: Request<v2::ListJobsRequest>,
    ) -> Result<Response<v2::ListJobsResponse>, Status> {
        Err(Status::unimplemented(""))
    }
}

#[tonic::async_trait]
impl v2::worker_server::Worker for TinyControl {
    type SessionStream = ReceiverStream<Result<v2::ServerMessage, Status>>;
    type AttemptStream = ReceiverStream<Result<v2::AttemptDown, Status>>;
    async fn session(
        &self,
        req: Request<Streaming<v2::WorkerMessage>>,
    ) -> Result<Response<Self::SessionStream>, Status> {
        let Some(v2::worker_message::Msg::Hello(h)) =
            req.into_inner().message().await?.and_then(|m| m.msg)
        else {
            return Err(Status::invalid_argument("missing hello"));
        };
        assert_eq!(
            h.attributes.get(DIRECT_CAPABILITY_KEY).map(String::as_str),
            Some("1")
        );
        assert_eq!(
            h.attributes
                .get(DIRECT_STREAM_CAPABILITY_KEY)
                .map(String::as_str),
            Some("1")
        );
        let (tx, rx) = mpsc::channel(2);
        let _ = tx
            .send(Ok(v2::ServerMessage {
                msg: Some(v2::server_message::Msg::Welcome(v2::Welcome {
                    session_id: "s".into(),
                    generation: 1,
                    ..Default::default()
                })),
            }))
            .await;
        Ok(Response::new(ReceiverStream::new(rx)))
    }
    async fn attempt(
        &self,
        req: Request<Streaming<v2::AttemptUp>>,
    ) -> Result<Response<Self::AttemptStream>, Status> {
        let mut s = req.into_inner();
        let _ = s.message().await?;
        let (tx, rx) = mpsc::channel(4);
        let _ = tx
            .send(Ok(v2::AttemptDown {
                msg: Some(v2::attempt_down::Msg::Opened(v2::AttemptOpened {
                    resume_from_sequence: 0,
                    terminal_replay: false,
                })),
            }))
            .await;
        tokio::spawn(async move {
            while let Ok(Some(m)) = s.message().await {
                if let Some(v2::attempt_up::Msg::Finish(f)) = m.msg {
                    assert!(
                        matches!(f.outcome, Some(v2::finish::Outcome::Failed(ref e)) if e.code == ERROR_CODE_DIRECT_UNSUPPORTED)
                    );
                    let _ = tx
                        .send(Ok(v2::AttemptDown {
                            msg: Some(v2::attempt_down::Msg::Finished(v2::AttemptFinished {
                                status: v2::attempt_finished::Status::Committed as i32,
                                reason: String::new(),
                            })),
                        }))
                        .await;
                    break;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[tokio::test]
async fn invoke_direct_fallback_and_non_direct_worker_rejection() {
    let (tx, mut rx) = mpsc::channel(4);
    let ctrl = TinyControl { tx };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let srv = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(v2::client_server::ClientServer::new(ctrl.clone()))
            .add_service(v2::worker_server::WorkerServer::new(ctrl))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });

    let w_ep = DirectEndpoint::bind(local_cfg()).await.unwrap();
    let mut dws = DirectWorkerSession::connect(&url, None, v2::Hello::default(), Arc::clone(&w_ep))
        .await
        .unwrap();
    let assign = v2::Assign {
        inline_inputs: vec![v2::Object {
            body: Some(v2::object::Body::Uri(format!(
                "anyserve+iroh://{}/tok",
                w_ep.id()
            ))),
            ..Default::default()
        }],
        ..Default::default()
    };
    let limits = v2::Limits {
        max_chunk_bytes: 1024,
        attempt_window_bytes: 4096,
        ..Default::default()
    };
    assert_eq!(
        Attempt::open(
            &mut dws.session.data,
            &assign,
            &limits,
            Duration::from_secs(1)
        )
        .await
        .err()
        .unwrap()
        .code(),
        Code::FailedPrecondition
    );

    let mut cfg = local_cfg();
    cfg.path_classifier = Arc::new(AlwaysPublicRelay);
    let mut client = ExecutionClient::connect_with_token(&url, None)
        .await
        .unwrap()
        .with_direct(cfg);
    let big = Bytes::from(vec![0xab; 4096]);
    let mut evs = client
        .invoke_direct(v2::JobSpec {
            inputs: vec![v2::Object {
                body: Some(v2::object::Body::Inline(big.clone())),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap();

    let (spec1, tx1) = rx.recv().await.unwrap();
    assert!(matches!(&spec1.inputs[0].body, Some(v2::object::Body::Uri(u)) if is_direct_uri(u)));
    tx1.send(Ok(v2::ExecutionEvent {
        job_id: "j-direct".into(),
        event: Some(v2::execution_event::Event::Finished(
            v2::ExecutionFinished {
                state: v2::JobState::Failed as i32,
                outputs: Vec::new(),
                error: Some(v2::ErrorInfo {
                    code: ERROR_CODE_DIRECT_PUBLIC_RELAY_THROTTLED.into(),
                    message: "throttled".into(),
                    retryable: false,
                }),
            },
        )),
        ..Default::default()
    }))
    .await
    .unwrap();
    drop(tx1);

    let fb = tokio::spawn(async move {
        let (spec2, tx2) = rx.recv().await.unwrap();
        assert!(!spec2.metadata.contains_key(DIRECT_CAPABILITY_KEY));
        assert!(matches!(&spec2.inputs[0].body, Some(v2::object::Body::Inline(b)) if b == &big));
        tx2.send(Ok(v2::ExecutionEvent {
            job_id: "j-inline".into(),
            event: Some(v2::execution_event::Event::Finished(
                v2::ExecutionFinished {
                    state: v2::JobState::Succeeded as i32,
                    outputs: vec![v2::Object {
                        body: Some(v2::object::Body::Inline(Bytes::from_static(b"ok"))),
                        ..Default::default()
                    }],
                    error: None,
                },
            )),
            ..Default::default()
        }))
        .await
        .unwrap();
    });

    let terminal = evs.message().await.unwrap().unwrap();
    assert_eq!(terminal.job_id, "j-inline");
    assert!(evs.fell_back_inline() && evs.fallback_from_job_id() == Some("j-direct"));
    fb.await.unwrap();
    w_ep.close().await;
    srv.abort();
}
