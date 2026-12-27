use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use anyserve_client::execution::{WorkerSession, v2};
use anyserve_core::auth::{AuthPolicy, Role, ScopedToken};
use anyserve_core::router::RuntimeRouter;
use anyserve_core::runtime::Runtime;
use anyserve_core::runtime::api::{
    ConflictPolicy, Demand, Durability, ExecutionPolicy, JobSpec, Object, RuntimeConfig,
    SubmitRequest,
};
use reqwest::{Client, Method, Response};
use serde_json::{Value, json};

use super::handlers::{parse_states, router};
use super::snapshot::{AppState, ControlPlaneStatic, runtime_mode_summary};
use super::{ControlPlaneMetadata, format_host_port, run_server_with_router};
use crate::serve_config::{RuntimeMode, ServeConsoleConfig};

struct Console {
    http: Client,
    base: String,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for Console {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl Console {
    async fn spawn(
        runtime: Runtime,
        auth: AuthPolicy,
        meta: ControlPlaneMetadata,
        origins: Vec<String>,
    ) -> Self {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let state = AppState {
            router: RuntimeRouter::single(runtime),
            auth: Arc::new(auth),
            revocation_sync_ok: meta.revocation_sync_ok,
            allowed_origins: Arc::new(origins.into_iter().collect::<BTreeSet<_>>()),
            mode: runtime_mode_summary(RuntimeMode::Memory),
            control_plane: Arc::new(ControlPlaneStatic {
                grpc_enabled: meta.grpc_enabled,
                grpc_listen: meta.grpc_listen,
                grpc_tls_enabled: meta.grpc_tls_enabled,
                console_listen: addr.to_string(),
                public_endpoint: meta.public_endpoint,
                auth_portal_url: meta.auth_portal_url,
                public_demo_namespace: meta.public_demo_namespace,
                p2p_relay_enabled: meta.p2p_relay_enabled,
                p2p_relay_url: meta.p2p_relay_url,
            }),
            #[cfg(feature = "direct")]
            p2p_relay: meta.p2p_relay,
            settings: super::settings::SettingsStore::new(meta.settings_path),
        };
        let handle = tokio::spawn(async move { axum::serve(l, router(state)).await.unwrap() });
        Self {
            http: Client::new(),
            base: format!("http://{addr}"),
            handle,
        }
    }

    async fn send(&self, method: Method, path: &str, token: Option<&str>) -> Response {
        let mut req = self.http.request(method, format!("{}{path}", self.base));
        if let Some(tok) = token {
            req = req.bearer_auth(tok);
        }
        req.send().await.unwrap()
    }

    async fn status(&self, method: Method, path: &str, token: Option<&str>) -> u16 {
        self.send(method, path, token).await.status().as_u16()
    }

    async fn json(&self, method: Method, path: &str, token: Option<&str>) -> Value {
        let resp = self.send(method, path, token).await;
        assert_eq!(resp.status().as_u16(), 200, "{path}");
        resp.json().await.unwrap()
    }
}

fn spec(iface: &str) -> JobSpec {
    JobSpec {
        demand: Demand {
            interface: iface.into(),
            ..Default::default()
        },
        inputs: vec![Object::Inline {
            data: b"hello".to_vec().into(),
            metadata: BTreeMap::new(),
        }],
        policy: ExecutionPolicy {
            durability: Some(Durability::Ephemeral),
            ..Default::default()
        },
        ..Default::default()
    }
}

async fn submit_in(rt: &Runtime, ns: &str, spec: JobSpec) -> String {
    rt.submit(SubmitRequest {
        namespace: Some(ns.into()),
        job_id: None,
        conflict: ConflictPolicy::default(),
        spec,
    })
    .await
    .unwrap()
    .job
    .job_id
}

fn assert_valid_prometheus(body: &str) {
    let mut finished = BTreeSet::new();
    let mut active: Option<String> = None;
    for line in body.lines().filter(|l| !l.is_empty()) {
        let name = if let Some(rest) = line
            .strip_prefix("# HELP ")
            .or_else(|| line.strip_prefix("# TYPE "))
        {
            rest.split_whitespace().next().unwrap().to_owned()
        } else {
            line.split(['{', ' ']).next().unwrap().to_owned()
        };
        if active.as_deref() != Some(name.as_str()) {
            if let Some(prev) = active.replace(name.clone()) {
                finished.insert(prev);
            }
            assert!(
                !finished.contains(&name),
                "non-contiguous Prometheus family {name}\n{body}"
            );
        }
    }
}

async fn wait_until(mut cond: impl FnMut() -> bool) {
    for _ in 0..80 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("condition not met in time");
}

#[test]
fn parse_states_and_format_host_port() {
    assert!(parse_states(Some("queued,running")).is_ok());
    assert!(parse_states(Some("bogus")).is_err());
    assert_eq!(format_host_port("127.0.0.1", 50052), "127.0.0.1:50052");
    assert_eq!(format_host_port("::1", 50052), "[::1]:50052");
    assert_eq!(
        runtime_mode_summary(RuntimeMode::MemoryPlusPostgres).journal,
        "postgres"
    );
    assert_eq!(
        runtime_mode_summary(RuntimeMode::MemoryPlusCloudflare).journal,
        "cloudflare"
    );
}

#[tokio::test]
async fn console_auth_tenant_isolation_redaction_jobs_workers_metrics_and_settings() {
    let rt = Runtime::start(RuntimeConfig::default()).await.unwrap();
    let job_a = submit_in(&rt, "tenant-a", spec("echo.v1")).await;
    let job_b = submit_in(&rt, "tenant-b", spec("echo.v1")).await;

    let auth =
        AuthPolicy::new(vec!["op-tok".into()], vec!["wk-tok".into()]).with_scoped_tokens(vec![
            ScopedToken {
                token: "ta-tok".into(),
                role: Role::Client,
                namespace: "tenant-a".into(),
                subject: "alice".into(),
                forced_pool: None,
            },
        ]);
    let settings_path =
        crate::test_support::temporary_path("console-settings").with_extension("json");
    let rev_ok = Arc::new(AtomicBool::new(true));
    let c = Console::spawn(
        rt.clone(),
        auth,
        ControlPlaneMetadata {
            grpc_enabled: true,
            grpc_listen: "127.0.0.1:50052".into(),
            revocation_sync_ok: Some(rev_ok),
            settings_path: Some(settings_path.clone()),
            ..Default::default()
        },
        vec!["https://ui.example.com".into()],
    )
    .await;

    // 1. Probes + unauthenticated /api/info + auth gates.
    assert_eq!(c.status(Method::GET, "/healthz", None).await, 204);
    assert_eq!(c.status(Method::GET, "/readyz", None).await, 204);
    assert_eq!(c.status(Method::GET, "/leaderz", None).await, 401);
    assert_eq!(c.status(Method::GET, "/leaderz", Some("op-tok")).await, 204);
    assert_eq!(
        c.json(Method::GET, "/api/info", None).await["auth_enabled"],
        true
    );
    assert_eq!(c.status(Method::GET, "/api/overview", None).await, 401);
    assert_eq!(
        c.status(Method::GET, "/api/overview", Some("wk-tok")).await,
        403
    );
    assert_eq!(c.status(Method::GET, "/metrics", Some("ta-tok")).await, 403);
    assert_eq!(
        c.status(Method::GET, "/api/settings", Some("ta-tok")).await,
        403
    );

    // 2. Tenant scoping + overview redaction vs operator view.
    let ta_ov = c.json(Method::GET, "/api/overview", Some("ta-tok")).await;
    assert_eq!(ta_ov["queue"]["queued"], 1);
    assert_eq!(ta_ov["control_plane"]["grpc_listen"], "");
    assert_eq!(ta_ov["budgets"]["max_pending_bytes"], 0);
    assert_eq!(
        c.status(
            Method::GET,
            &format!("/api/jobs/{job_b}?namespace=tenant-b"),
            Some("ta-tok")
        )
        .await,
        403
    );

    let op_ov = c.json(Method::GET, "/api/overview", Some("op-tok")).await;
    assert_eq!(op_ov["queue"]["queued"], 2);
    assert_eq!(op_ov["control_plane"]["grpc_listen"], "127.0.0.1:50052");

    // 3. Jobs list (window/histogram/filter), detail, analytics, and cancel.
    let jobs = c
        .json(
            Method::GET,
            "/api/jobs?states=queued&window_ms=60000&buckets=8&limit=10",
            Some("op-tok"),
        )
        .await;
    assert_eq!(jobs["total"], 2);
    assert!(jobs["histogram"].is_object());
    let detail = c
        .json(
            Method::GET,
            &format!("/api/jobs/{job_a}?namespace=tenant-a"),
            Some("ta-tok"),
        )
        .await;
    assert_eq!(detail["job"]["job_id"], job_a);
    assert_eq!(detail["job"]["demand"]["interface"], "echo.v1");
    assert_eq!(detail["job"]["inputs"][0]["preview"], "hello");
    assert_eq!(detail["events"][0]["kind"], "accepted");
    let now = anyserve_core::now_ms();
    let analytics = c
        .json(
            Method::GET,
            &format!(
                "/api/analytics/jobs?source=retained&from_ms={}&to_ms={}",
                now.saturating_sub(60_000),
                now + 60_000
            ),
            Some("ta-tok"),
        )
        .await;
    assert_eq!(analytics["jobs"].as_array().unwrap().len(), 1);
    let cancelled = c
        .json(
            Method::POST,
            &format!("/api/jobs/{job_a}/cancel?namespace=tenant-a"),
            Some("ta-tok"),
        )
        .await;
    assert_eq!(cancelled["job"]["state"], "cancelled");

    // 3b. Server-side redaction of anyserve+iroh:// URIs across /api/jobs, /api/analytics/jobs, /api/jobs/:id, and /cancel.
    let raw_iroh = "anyserve+iroh://ep123node/secret_cap_tok?relay=https://r.example.com/p2p&addr=10.0.0.5:9999";
    let expected_iroh =
        "anyserve+iroh://ep123node/[redacted]?relay=https://r.example.com/p2p&addr=[redacted]";
    let raw_s3 = "s3://bucket/path?sig=keepme";
    let mut p2p_spec = spec("echo.v1");
    p2p_spec
        .metadata
        .insert("anyserve.direct_stream_uri".into(), raw_iroh.into());
    p2p_spec
        .metadata
        .insert("artifact_url".into(), raw_s3.into());
    p2p_spec.inputs = vec![
        Object::Uri {
            uri: raw_iroh.into(),
            metadata: BTreeMap::from([("ref".into(), raw_iroh.into())]),
        },
        Object::Uri {
            uri: raw_s3.into(),
            metadata: BTreeMap::new(),
        },
    ];
    let p2p_job = submit_in(&rt, "tenant-a", p2p_spec).await;
    let p2p_detail = c
        .json(
            Method::GET,
            &format!("/api/jobs/{p2p_job}?namespace=tenant-a"),
            Some("ta-tok"),
        )
        .await;
    assert_eq!(
        p2p_detail["job"]["metadata"]["anyserve.direct_stream_uri"],
        expected_iroh
    );
    assert_eq!(p2p_detail["job"]["metadata"]["artifact_url"], raw_s3);
    assert_eq!(p2p_detail["job"]["inputs"][0]["uri"], expected_iroh);
    assert_eq!(
        p2p_detail["job"]["inputs"][0]["metadata"]["ref"],
        expected_iroh
    );
    assert_eq!(p2p_detail["job"]["inputs"][1]["uri"], raw_s3);
    let analytics_path = format!(
        "/api/analytics/jobs?namespace=tenant-a&source=retained&from_ms={}&to_ms={}&limit=10",
        now.saturating_sub(60_000),
        now + 60_000
    );
    for path in [
        "/api/jobs?namespace=tenant-a&limit=10",
        analytics_path.as_str(),
    ] {
        let body = c
            .send(Method::GET, path, Some("ta-tok"))
            .await
            .text()
            .await
            .unwrap();
        assert!(
            body.contains(expected_iroh)
                && body.contains(raw_s3)
                && !body.contains("secret_cap_tok")
                && !body.contains("10.0.0.5:9999"),
            "redaction failed on {path}: {body}"
        );
    }
    let p2p_cancelled = c
        .json(
            Method::POST,
            &format!("/api/jobs/{p2p_job}/cancel?namespace=tenant-a"),
            Some("ta-tok"),
        )
        .await;
    assert_eq!(
        p2p_cancelled["job"]["metadata"]["anyserve.direct_stream_uri"],
        expected_iroh
    );

    // 4. Workers + drain + forget via mounted WS transport.
    let ws_url = c.base.replace("http://", "ws://");
    let mut w = WorkerSession::connect(
        &ws_url,
        Some("wk-tok"),
        v2::Hello {
            worker_id: "w-1".into(),
            interfaces: vec!["echo.v1".into()],
            max_concurrency: 1,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let sid = match w.messages.message().await.unwrap().unwrap().msg {
        Some(v2::server_message::Msg::Welcome(wl)) => wl.session_id,
        other => panic!("expected welcome, got {other:?}"),
    };
    let workers = c.json(Method::GET, "/api/workers", Some("op-tok")).await;
    assert_eq!(workers["healthy"], 1);
    let drained = c
        .json(
            Method::POST,
            &format!("/api/workers/{sid}/drain"),
            Some("op-tok"),
        )
        .await;
    assert_eq!(drained["draining"], true);
    drop(w);
    wait_until(|| {
        rt.list_workers()
            .iter()
            .any(|w| w.worker_id == "w-1" && w.offline_since_ms.is_some())
    })
    .await;
    let forgotten = c
        .json(Method::POST, "/api/workers/w-1/forget", Some("op-tok"))
        .await;
    assert_eq!(forgotten["forgotten"], true);

    // 5. Settings GET / PUT / persist / reset + invalid If-Match.
    let mut settings =
        c.json(Method::GET, "/api/settings", Some("op-tok")).await["settings"].clone();
    settings["default_max_attempts"] = json!(6);
    let put = c
        .http
        .put(format!("{}/api/settings", c.base))
        .bearer_auth("op-tok")
        .json(&settings)
        .send()
        .await
        .unwrap();
    assert_eq!(put.status().as_u16(), 200);
    assert_eq!(
        put.json::<Value>().await.unwrap()["settings"]["default_max_attempts"],
        6
    );
    assert!(settings_path.is_file());
    let bad_if_match = c
        .http
        .post(format!("{}/api/settings/reset", c.base))
        .bearer_auth("op-tok")
        .header("if-match", "not-a-num")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_if_match.status().as_u16(), 400);
    assert_eq!(
        c.json(Method::POST, "/api/settings/reset", Some("op-tok"))
            .await["modified"],
        false
    );

    // 6. CORS preflight & origin allowlist + Prometheus /metrics contiguity.
    let cors = c
        .http
        .request(Method::OPTIONS, format!("{}/api/overview", c.base))
        .header("origin", "https://ui.example.com")
        .send()
        .await
        .unwrap();
    assert_eq!(cors.status().as_u16(), 204);
    assert_eq!(
        cors.headers()["access-control-allow-origin"],
        "https://ui.example.com"
    );
    let prom = c
        .send(Method::GET, "/metrics", Some("op-tok"))
        .await
        .text()
        .await
        .unwrap();
    assert_valid_prometheus(&prom);
    assert!(prom.contains("anyserve_auth_revocation_sync_ok 1\n"));

    let _ = std::fs::remove_file(&settings_path);
    drop(c);
    rt.shutdown().await;
}

#[tokio::test]
async fn public_demo_namespace_is_read_only_cached_and_server_shuts_down() {
    let rt = Runtime::start(RuntimeConfig::default()).await.unwrap();
    let demo_job = submit_in(&rt, "demo", spec("demo.v1")).await;
    let _priv_job = submit_in(&rt, "private", spec("priv.v1")).await;
    let (tx, rx) = tokio::sync::watch::channel(false);
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    let srv = tokio::spawn(run_server_with_router(
        l,
        RuntimeRouter::single(rt.clone()),
        ServeConsoleConfig {
            listen: "127.0.0.1:0".into(),
            ..Default::default()
        },
        ControlPlaneMetadata {
            public_demo_namespace: Some("demo".into()),
            ..Default::default()
        },
        RuntimeMode::Memory,
        Arc::new(AuthPolicy::new(vec!["op".into()], vec!["wk".into()])),
        rx,
    ));

    let http = Client::new();
    let r1 = http
        .get(format!("{base}/api/overview"))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status().as_u16(), 200);
    assert_eq!(r1.headers()["cache-control"], "public, max-age=2");
    assert!(
        r1.headers()["vary"]
            .to_str()
            .unwrap()
            .contains("Authorization")
    );
    let ov: Value = r1.json().await.unwrap();
    assert_eq!(ov["scope"]["read_only"], true);
    assert_eq!(ov["queue"]["queued"], 1);
    assert_eq!(ov["control_plane"]["recommended_poll_ms"], 5000);
    assert_eq!(
        http.post(format!("{base}/api/jobs/{demo_job}/cancel"))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        401
    );

    let _ = tx.send(true);
    srv.await.unwrap().unwrap();
    rt.shutdown().await;
}

#[cfg(feature = "embed-console")]
#[tokio::test]
async fn embedded_console_serves_ui_assets_and_preserves_api_auth() {
    let rt = Runtime::start(RuntimeConfig::default()).await.unwrap();
    let c = Console::spawn(
        rt.clone(),
        AuthPolicy::new(vec!["op".into()], vec!["wk".into()]),
        ControlPlaneMetadata::default(),
        Vec::new(),
    )
    .await;

    for path in ["/", "/jobs", "/explore"] {
        let r = c.send(Method::GET, path, None).await;
        assert_eq!(r.status().as_u16(), 200, "GET {path}");
        assert_eq!(r.headers()["content-type"], "text/html; charset=utf-8");
        assert_eq!(r.headers()["cache-control"], "no-cache");
        assert_eq!(r.headers()["x-content-type-options"], "nosniff");
        assert!(r.text().await.unwrap().contains("<div id=\"root\">"));
    }
    if let Some(asset) = super::embedded_ui::EMBEDDED_CONSOLE_ASSETS
        .iter()
        .find(|a| a.immutable)
    {
        let r = c.send(Method::GET, asset.path, None).await;
        assert_eq!(r.status().as_u16(), 200);
        assert_eq!(
            r.headers()["cache-control"],
            "public, max-age=31536000, immutable"
        );
    }
    // Embedded DuckDB-WASM .wasm.bin asset must serve as application/octet-stream without Content-Encoding: gzip.
    if let Some(wasm) = super::embedded_ui::EMBEDDED_CONSOLE_ASSETS
        .iter()
        .find(|a| a.path.ends_with(".wasm.bin"))
    {
        let r = c.send(Method::GET, wasm.path, None).await;
        assert_eq!(r.status().as_u16(), 200);
        assert_eq!(r.headers()["content-type"], "application/octet-stream");
        assert_eq!(
            r.headers()["cache-control"],
            "public, max-age=31536000, immutable"
        );
        assert!(r.headers().get(reqwest::header::CONTENT_ENCODING).is_none());
    }
    assert_eq!(c.status(Method::GET, "/api/overview", None).await, 401);
    assert_eq!(c.status(Method::GET, "/api/unknown", Some("op")).await, 404);
    for reserved in ["/metrics/", "/healthz/", "/readyz/"] {
        assert_eq!(c.status(Method::GET, reserved, Some("op")).await, 404);
    }
    drop(c);
    rt.shutdown().await;
}

#[cfg(feature = "direct")]
#[tokio::test]
async fn embedded_p2p_relay_authenticates_forwards_and_reports_metrics() {
    use anyserve_client::direct::{DirectCancel, DirectConfig, DirectEndpoint};
    use anyserve_client::execution::{DirectWorkerSession, ExecutionClient};
    use bytes::Bytes;
    use std::collections::HashMap;

    let rt = Runtime::start(RuntimeConfig::default()).await.unwrap();
    let auth = Arc::new(AuthPolicy::new(
        vec!["cli-p2p".into()],
        vec!["wrk-p2p".into()],
    ));
    let relay = crate::p2p_relay::EmbeddedP2pRelay::new(Arc::clone(&auth), None, 64);
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let relay_url = format!("http://{addr}/p2p");
    let state = AppState {
        router: RuntimeRouter::single(rt.clone()),
        auth: Arc::clone(&auth),
        revocation_sync_ok: None,
        allowed_origins: Arc::new(BTreeSet::new()),
        mode: runtime_mode_summary(RuntimeMode::Memory),
        control_plane: Arc::new(ControlPlaneStatic {
            grpc_enabled: false,
            grpc_listen: "127.0.0.1:50052".into(),
            grpc_tls_enabled: false,
            console_listen: addr.to_string(),
            public_endpoint: None,
            auth_portal_url: None,
            public_demo_namespace: None,
            p2p_relay_enabled: true,
            p2p_relay_url: Some(relay_url.clone()),
        }),
        p2p_relay: Some(relay),
        settings: super::settings::SettingsStore::default(),
    };
    let handle = tokio::spawn(async move { axum::serve(l, router(state)).await.unwrap() });
    let c = Console {
        http: Client::new(),
        base: format!("http://{addr}"),
        handle,
    };

    assert_eq!(
        c.json(Method::GET, "/api/info", None).await["p2p_relay_url"],
        relay_url
    );
    assert_eq!(c.status(Method::GET, "/p2p/ping", None).await, 200);
    let g204 = c
        .http
        .get(format!("{}/p2p/generate_204", c.base))
        .header("X-Iroh-Challenge", "c1")
        .send()
        .await
        .unwrap();
    assert_eq!(g204.status().as_u16(), 204);
    assert_eq!(g204.headers()["x-iroh-response"], "response c1");

    // Unauthorized peer increments rejection counter.
    let before = auth.auth_rejections_total();
    let bad = DirectEndpoint::bind(DirectConfig {
        relay_url: Some(relay_url.clone()),
        relay_auth_token: Some("bad".into()),
        bind_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 0))),
        advertise_direct_addrs: false,
        ..Default::default()
    })
    .await
    .unwrap();
    wait_until(|| auth.auth_rejections_total() > before).await;
    bad.close().await;

    // Authorized worker + client exchange a 32 KiB object through the embedded relay.
    let w_ep = DirectEndpoint::bind(DirectConfig {
        relay_url: Some(relay_url.clone()),
        relay_auth_token: Some("wrk-p2p".into()),
        bind_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 0))),
        advertise_direct_addrs: false,
        threshold_bytes: 1024,
        ..Default::default()
    })
    .await
    .unwrap();
    let ws_url = format!("ws://{addr}");
    let mut ws = DirectWorkerSession::connect(
        &ws_url,
        Some("wrk-p2p"),
        v2::Hello {
            worker_id: "w-rel".into(),
            interfaces: vec!["rel.obj".into()],
            max_concurrency: 1,
            ..Default::default()
        },
        Arc::clone(&w_ep),
    )
    .await
    .unwrap();
    let limits = match ws.session.messages.message().await.unwrap().unwrap().msg {
        Some(v2::server_message::Msg::Welcome(w)) => w.limits.unwrap(),
        other => panic!("expected welcome, got {other:?}"),
    };
    ws.session
        .control
        .send(v2::WorkerMessage {
            msg: Some(v2::worker_message::Msg::Credit(v2::Credit {
                free_slots: 1,
            })),
        })
        .await
        .unwrap();
    let w_task = tokio::spawn(async move {
        if let Some(Ok(v2::ServerMessage {
            msg: Some(v2::server_message::Msg::Assign(a)),
        })) = ws.session.messages.message().await.transpose()
        {
            ws.session
                .control
                .send(v2::WorkerMessage {
                    msg: Some(v2::worker_message::Msg::AssignReply(v2::AssignReply {
                        lease_id: a.lease_id.clone(),
                        accepted: true,
                        reject_reason: String::new(),
                    })),
                })
                .await
                .unwrap();
            let mut att = ws
                .open_attempt(&a, &limits, Duration::from_secs(5), &DirectCancel::new())
                .await
                .unwrap();
            let Some(v2::object::Body::Inline(b)) = &att.inputs()[0].body else {
                panic!("expected inline")
            };
            att.finish_succeeded(vec![(b.clone(), HashMap::new())])
                .await
                .unwrap();
        }
    });

    let mut client = ExecutionClient::connect_with_token(&ws_url, Some("cli-p2p"))
        .await
        .unwrap()
        .with_direct(DirectConfig {
            relay_url: Some(relay_url),
            relay_auth_token: Some("cli-p2p".into()),
            bind_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 0))),
            advertise_direct_addrs: false,
            threshold_bytes: 1024,
            ..Default::default()
        });
    let payload = Bytes::from(vec![0x5Au8; 32 * 1024]);
    let mut evs = client
        .invoke_direct(v2::JobSpec {
            demand: Some(v2::Demand {
                interface: "rel.obj".into(),
                ..Default::default()
            }),
            inputs: vec![v2::Object {
                body: Some(v2::object::Body::Inline(payload.clone())),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap();
    while let Some(ev) = evs.message().await.unwrap() {
        if let Some(v2::execution_event::Event::Finished(fin)) = ev.event {
            assert!(
                matches!(&fin.outputs[0].body, Some(v2::object::Body::Inline(b)) if b == &payload)
            );
            break;
        }
    }
    let prom = c
        .send(Method::GET, "/metrics", Some("cli-p2p"))
        .await
        .text()
        .await
        .unwrap();
    assert_valid_prometheus(&prom);
    assert!(prom.contains("anyserve_p2p_relay_accepts_total "));

    w_task.await.unwrap();
    w_ep.close().await;
    client
        .direct_endpoint()
        .await
        .unwrap()
        .unwrap()
        .close()
        .await;
    drop(c);
    rt.shutdown().await;
}
