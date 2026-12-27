use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyserve_client::execution::{ExecutionClient, WorkerSession, v2};
use anyserve_core::auth::{AuthPolicy, SignedTokenClaims, internal_revocation_bearer, sign_token};
use anyserve_core::router::RuntimeRouter;
use anyserve_core::runtime::Runtime;
use anyserve_core::runtime::api::{JournalConfig, RuntimeConfig};
use axum::{
    Json, Router,
    http::{HeaderMap, StatusCode},
    routing::get,
};
use clap::Parser;
use tonic::Code;

use super::{
    ServeArgs, StartupSummary, emit_startup_ready, format_startup_summary, next_revocation_delay,
    poll_revocations_once_all, validate_listeners,
};
use crate::serve_config::{AuthRevocationConfig, AutoTokens, ResolvedServeConfig, ServeOverrides};
use crate::test_support::{Server, temporary_path};

#[derive(Parser)]
struct TestServeCli {
    #[command(flatten)]
    serve: ServeArgs,
}

#[tokio::test]
async fn grpc_auth_roles_and_durable_restart_smoke() {
    let server = Server::start(
        RuntimeConfig::default(),
        AuthPolicy::new(vec!["c-tok".into()], vec!["w-tok".into()]),
    )
    .await;
    assert_eq!(
        ExecutionClient::connect(&server.endpoint)
            .await
            .unwrap()
            .list(Default::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert_eq!(
        ExecutionClient::connect_with_token(&server.endpoint, Some("w-tok"))
            .await
            .unwrap()
            .list(Default::default())
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert!(
        ExecutionClient::connect_with_token(&server.endpoint, Some("c-tok"))
            .await
            .unwrap()
            .list(Default::default())
            .await
            .is_ok()
    );
    assert!(
        WorkerSession::connect(
            &server.endpoint,
            Some("c-tok"),
            v2::Hello {
                worker_id: "w".into(),
                ..Default::default()
            }
        )
        .await
        .is_err()
    );
    server.stop().await;

    let path = temporary_path("serve-durable").with_extension("sqlite");
    let cfg = RuntimeConfig {
        journal: Some(JournalConfig::new(path.clone())),
        ..Default::default()
    };
    let s1 = Server::start(cfg.clone(), AuthPolicy::default()).await;
    let mut c1 = ExecutionClient::connect(&s1.endpoint).await.unwrap();
    let job_id = c1
        .submit(
            None,
            v2::JobSpec {
                demand: Some(v2::Demand {
                    interface: "dur.v1".into(),
                    ..Default::default()
                }),
                policy: Some(v2::ExecutionPolicy {
                    durability: v2::Durability::Durable as i32,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .job
        .unwrap()
        .job_id;
    s1.stop().await;

    let s2 = Server::start(cfg, AuthPolicy::default()).await;
    let mut c2 = ExecutionClient::connect(&s2.endpoint).await.unwrap();
    assert_eq!(
        c2.get(&job_id, false).await.unwrap().state,
        v2::JobState::Queued as i32
    );
    s2.stop().await;
    let _ = std::fs::remove_file(path);
}

#[test]
fn validate_listeners_startup_summary_and_json_log_redaction() {
    let bad = ResolvedServeConfig::load_with_env(
        ServeOverrides {
            no_grpc: true,
            ..Default::default()
        },
        |_| None,
    )
    .unwrap();
    assert!(validate_listeners(&bad).is_err());
    let ok = ResolvedServeConfig::load_with_env(
        ServeOverrides {
            no_grpc: true,
            console_listen: Some("127.0.0.1:3001".into()),
            ..Default::default()
        },
        |_| None,
    )
    .unwrap();
    assert!(validate_listeners(&ok).is_ok());

    let parsed = TestServeCli::try_parse_from([
        "serve",
        "--no-grpc",
        "--auto-token",
        "--shards",
        "3",
        "--console-listen",
        "0.0.0.0:3001",
    ])
    .unwrap();
    assert!(
        parsed.serve.overrides.no_grpc
            && parsed.serve.overrides.auto_token
            && parsed.serve.shards == Some(3)
    );

    let auto = AutoTokens {
        client_token: "as_c_a+b/c".into(),
        worker_token: "as_w_secret".into(),
        persisted_path: Some(PathBuf::from(".anyserve/tokens.env")),
        reused_existing: false,
    };
    let summary = StartupSummary {
        grpc_addr: None,
        grpc_tls_enabled: false,
        console_addr: Some("[::]:3001".parse().unwrap()),
        embedded_console_ui: true,
        public_endpoint: Some("wss://demo.example.com/"),
        p2p_relay_url: Some("https://demo.example.com/p2p"),
        auth_enabled: true,
        auto_tokens: Some(&auto),
    };
    let text = format_startup_summary(&summary);
    assert!(
        text.contains("Console login: https://demo.example.com/#token=as_c_a%2Bb%2Fc"),
        "{text}"
    );
    assert!(
        text.contains("P2P relay: https://demo.example.com/p2p"),
        "{text}"
    );

    #[derive(Clone, Default)]
    struct Buf(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let buf = Buf::default();
    let w = buf.clone();
    let sub = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(move || w.clone())
        .finish();
    tracing::subscriber::with_default(sub, || emit_startup_ready(&summary, true));
    let logged = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
    assert!(
        logged.contains("anyserve relay ready")
            && !logged.contains("as_c_a+b/c")
            && !logged.contains("#token=")
    );

    assert_eq!(
        next_revocation_delay(Duration::from_secs(2), 0),
        Duration::from_secs(2)
    );
    assert_eq!(
        next_revocation_delay(Duration::from_secs(2), 10),
        Duration::from_secs(30)
    );
}

#[tokio::test]
async fn revocation_poller_handles_200_304_key_rotation_and_errors() {
    let key1 = b"signing-key-1-0123456789abcdef".to_vec();
    let key2 = b"signing-key-2-fedcba9876543210".to_vec();
    let expected = Arc::new(Mutex::new((
        internal_revocation_bearer(&key2),
        StatusCode::OK,
    )));
    let state = Arc::clone(&expected);
    let app = Router::new().route(
        "/rev",
        get(move |headers: HeaderMap| {
            let (tok, code) = state.lock().unwrap().clone();
            async move {
                let got = headers
                    .get(axum::http::header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("Bearer "));
                if code == StatusCode::INTERNAL_SERVER_ERROR {
                    return (code, Json(serde_json::json!({})));
                }
                if got != Some(tok.as_str()) {
                    return (StatusCode::UNAUTHORIZED, Json(serde_json::json!({})));
                }
                if code == StatusCode::NOT_MODIFIED {
                    return (code, Json(serde_json::json!({})));
                }
                (
                    StatusCode::OK,
                    Json(serde_json::json!({ "version": 5, "revoked_jtis": ["j-rev"] })),
                )
            }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/rev", l.local_addr().unwrap());
    let h = tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

    let auth = AuthPolicy::default().with_signing_keys(vec![key1.clone(), key2.clone()]);
    let rt = Runtime::start(RuntimeConfig::default()).await.unwrap();
    let router = RuntimeRouter::single(rt.clone());
    let cfg = AuthRevocationConfig {
        url,
        bearer_token: internal_revocation_bearer(&key1),
        poll_interval: Duration::from_secs(1),
    };
    let client = reqwest::Client::new();
    let ok = AtomicBool::new(false);

    // 401 on key1 falls back to key2 and applies revocations.
    poll_revocations_once_all(&client, &cfg, &auth, &router, &ok)
        .await
        .unwrap();
    assert!(ok.load(Ordering::Relaxed) && auth.revocation_version() == 5);
    let tok = sign_token(
        &key1,
        &SignedTokenClaims {
            jti: "j-rev".into(),
            ns: "default".into(),
            role: "client".into(),
            sub: "u".into(),
            iat: 1,
            exp: None,
            fp: None,
        },
    )
    .unwrap();
    assert!(auth.principal_for_token(&tok).is_none());

    // 304 Not Modified keeps sync ok.
    expected.lock().unwrap().1 = StatusCode::NOT_MODIFIED;
    poll_revocations_once_all(&client, &cfg, &auth, &router, &ok)
        .await
        .unwrap();
    assert!(ok.load(Ordering::Relaxed));

    // 500 flips sync_ok to false.
    expected.lock().unwrap().1 = StatusCode::INTERNAL_SERVER_ERROR;
    assert!(
        poll_revocations_once_all(&client, &cfg, &auth, &router, &ok)
            .await
            .is_err()
    );
    assert!(!ok.load(Ordering::Relaxed));

    h.abort();
    rt.shutdown().await;
}
