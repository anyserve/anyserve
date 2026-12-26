use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::serve_config::{RuntimeMode, ServeConsoleConfig};
use crate::test_support::{Server, Worker, temporary_path};
use anyserve_client::execution::{Attempt, ExecutionClient, WorkerSession, v2};
use anyserve_core::auth::{AuthPolicy, Role, ScopedToken};
use anyserve_core::runtime::{
    Runtime,
    api::{
        Demand, Durability, ExecutionPolicy, InterfacePolicy, JobSpec, JobState, JournalConfig,
        Metadata, Object, PoolTier, RuntimeConfig, SubmitRequest,
    },
};
use reqwest::{Client, Method, Response};
use serde_json::{Value, json};

use super::api::{AppState, ControlPlaneStatic, ControlPlaneSummary, runtime_mode_summary};
use super::handlers::{parse_states, router};
use super::{ControlPlaneMetadata, format_host_port, run_server};

struct ConsoleClient {
    http: Client,
    base: String,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for ConsoleClient {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl ConsoleClient {
    async fn spawn(runtime: Runtime, auth: AuthPolicy, meta: ControlPlaneMetadata) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mode = match runtime.config().journal.as_ref() {
            Some(j) if j.cloudflare.is_some() => RuntimeMode::MemoryPlusCloudflare,
            Some(j) if j.postgres.is_some() => RuntimeMode::MemoryPlusPostgres,
            Some(_) => RuntimeMode::MemoryPlusSqlite,
            None => RuntimeMode::Memory,
        };
        let state = AppState {
            router: anyserve_core::router::RuntimeRouter::single(runtime),
            auth: Arc::new(auth),
            revocation_sync_ok: meta.revocation_sync_ok,
            allowed_origins: Arc::new(BTreeSet::from(["http://console.test".to_string()])),
            mode: runtime_mode_summary(mode),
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
        let app = router(state);
        let handle = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            http: Client::new(),
            base: format!("http://{addr}"),
            handle,
        }
    }

    async fn send(&self, method: Method, path: &str, token: Option<&str>) -> Response {
        let mut req = self.http.request(method, format!("{}{}", self.base, path));
        if let Some(t) = token {
            req = req.bearer_auth(t);
        }
        req.send().await.unwrap()
    }

    async fn status(&self, method: Method, path: &str, token: Option<&str>) -> u16 {
        self.send(method, path, token).await.status().as_u16()
    }

    async fn json(&self, method: Method, path: &str, token: Option<&str>) -> Value {
        let resp = self.send(method, path, token).await;
        assert_eq!(resp.status().as_u16(), 200);
        resp.json().await.unwrap()
    }

    async fn text(&self, path: &str, token: Option<&str>) -> String {
        let resp = self.send(Method::GET, path, token).await;
        assert_eq!(resp.status().as_u16(), 200);
        resp.text().await.unwrap()
    }
}

async fn test_runtime() -> Runtime {
    Runtime::start(RuntimeConfig::default()).await.unwrap()
}

async fn spawn_console(runtime: Runtime) -> ConsoleClient {
    spawn_console_auth(runtime, AuthPolicy::default()).await
}

async fn spawn_console_auth(runtime: Runtime, auth: AuthPolicy) -> ConsoleClient {
    let meta = ControlPlaneMetadata {
        grpc_enabled: true,
        grpc_listen: "127.0.0.1:50052".into(),
        ..ControlPlaneMetadata::default()
    };
    ConsoleClient::spawn(runtime, auth, meta).await
}

fn spec(interface: &str, durability: Durability) -> JobSpec {
    JobSpec {
        demand: Demand {
            interface: interface.into(),
            ..Default::default()
        },
        policy: ExecutionPolicy {
            durability: Some(durability),
            ..Default::default()
        },
        inputs: vec![Object::inline(b"hello".as_slice())],
        params: b"world".as_slice().into(),
        metadata: Metadata::from([("source".to_string(), "runtime".to_string())]),
    }
}

async fn submit(runtime: &Runtime, ns: Option<&str>, spec: JobSpec) -> String {
    let req = SubmitRequest {
        namespace: ns.map(str::to_owned),
        spec,
        ..Default::default()
    };
    runtime.submit(req).await.unwrap().job.job_id
}

async fn send_msg(session: &mut WorkerSession, msg: v2::worker_message::Msg) {
    session
        .control
        .send(v2::WorkerMessage { msg: Some(msg) })
        .await
        .unwrap();
}

async fn connect_session(
    endpoint: &str,
    ns: Option<&str>,
    hello: v2::Hello,
    credits: Option<u32>,
) -> (WorkerSession, v2::Limits, Duration) {
    let mut s = WorkerSession::connect_with_namespace(endpoint, None, ns, hello)
        .await
        .unwrap();
    let Some(v2::server_message::Msg::Welcome(w)) =
        s.messages.message().await.unwrap().unwrap().msg
    else {
        panic!("missing Welcome");
    };
    let (limits, hb) = (
        w.limits.unwrap(),
        Duration::from_millis(u64::from(w.heartbeat_timeout_ms)),
    );
    if let Some(free_slots) = credits {
        send_msg(
            &mut s,
            v2::worker_message::Msg::Credit(v2::Credit { free_slots }),
        )
        .await;
    }
    (s, limits, hb)
}

async fn accept_assign(session: &mut WorkerSession) -> v2::Assign {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(v2::server_message::Msg::Assign(a)) =
                session.messages.message().await.unwrap().unwrap().msg
            {
                let reply = v2::AssignReply {
                    lease_id: a.lease_id.clone(),
                    accepted: true,
                    reject_reason: String::new(),
                };
                send_msg(session, v2::worker_message::Msg::AssignReply(reply)).await;
                return a;
            }
        }
    })
    .await
    .unwrap()
}

async fn wait_until(mut cond: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !cond() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

fn cleanup_sqlite(path: &Path) {
    for suffix in ["", "-wal", "-shm", ".lock"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
}

#[test]
fn parse_states_rejects_invalid_values() {
    let error = parse_states(Some("queued,nope")).expect_err("should reject invalid state");
    assert_eq!(error.status, axum::http::StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn console_requires_client_auth_for_reads_and_cancellation() {
    let runtime = test_runtime().await;
    let job_id = submit(&runtime, None, spec("demo.auth.v1", Durability::Ephemeral)).await;
    let c = spawn_console_auth(
        runtime.clone(),
        AuthPolicy::new(["client-secret".into()], ["worker-secret".into()]),
    )
    .await;
    let detail = format!("/api/jobs/{job_id}");
    let cancel = format!("/api/jobs/{job_id}/cancel");
    let paths = [
        "/metrics",
        "/api/overview",
        "/api/jobs",
        "/api/workers",
        "/api/analytics/jobs?source=retained&from_ms=0&to_ms=1",
        &detail,
    ];

    for (token, expected) in [
        (None, 401),
        (Some("wrong"), 401),
        (Some("worker-secret"), 403),
    ] {
        for path in paths {
            assert_eq!(c.status(Method::GET, path, token).await, expected);
        }
        assert_eq!(c.status(Method::POST, &cancel, token).await, expected);
        assert_eq!(
            runtime.get_job(&job_id, false).await.unwrap().state,
            JobState::Queued
        );
    }
    assert_eq!(c.status(Method::GET, "/healthz", None).await, 204);
    let preflight = c
        .http
        .request(Method::OPTIONS, format!("{}/api/jobs", c.base))
        .header("origin", "http://console.test")
        .header("access-control-request-headers", "authorization")
        .send()
        .await
        .unwrap();
    assert_eq!(preflight.status().as_u16(), 204);
    assert_eq!(
        preflight.headers()["access-control-allow-origin"],
        "http://console.test"
    );
    assert!(
        preflight.headers()["access-control-allow-headers"]
            .to_str()
            .unwrap()
            .contains("Authorization")
    );
    assert_eq!(
        c.status(Method::GET, "/api/jobs", Some("client-secret"))
            .await,
        200
    );
    assert_eq!(
        c.status(Method::POST, &cancel, Some("client-secret")).await,
        200
    );
    assert_eq!(
        runtime.get_job(&job_id, false).await.unwrap().state,
        JobState::Cancelled
    );
}

#[tokio::test]
async fn console_scopes_tenant_tokens_to_own_namespace_and_keeps_metrics_operator_only() {
    let runtime = test_runtime().await;
    let job_a = submit(
        &runtime,
        Some("tenant-a"),
        spec("demo.auth.v1", Durability::Ephemeral),
    )
    .await;
    let _job_b = submit(
        &runtime,
        Some("tenant-b"),
        spec("demo.auth.v1", Durability::Ephemeral),
    )
    .await;
    let policy = AuthPolicy::new(["operator-client".into()], ["operator-worker".into()])
        .with_scoped_tokens([
            ScopedToken {
                token: "scoped-a-client".into(),
                role: Role::Client,
                namespace: "tenant-a".into(),
                subject: "tenant-a".into(),
                forced_pool: None,
            },
            ScopedToken {
                token: "scoped-default-client".into(),
                role: Role::Client,
                namespace: "default".into(),
                subject: "default".into(),
                forced_pool: None,
            },
        ]);
    let c = spawn_console_auth(runtime, policy).await;
    let detail_a = format!("/api/jobs/{job_a}");
    let cancel_a = format!("/api/jobs/{job_a}/cancel");

    // Workers remain forbidden from /metrics and all /api/* routes.
    for path in [
        "/metrics",
        "/api/overview",
        "/api/jobs",
        "/api/workers",
        &detail_a,
    ] {
        assert_eq!(
            c.status(Method::GET, path, Some("operator-worker")).await,
            403,
            "worker on {path}"
        );
    }
    assert_eq!(
        c.status(Method::POST, &cancel_a, Some("operator-worker"))
            .await,
        403
    );

    // Tenant client tokens stay 403 on /metrics and explicit cross-namespace queries.
    for token in ["scoped-a-client", "scoped-default-client"] {
        assert_eq!(c.status(Method::GET, "/metrics", Some(token)).await, 403);
        assert_eq!(
            c.status(Method::GET, "/api/jobs?namespace=tenant-b", Some(token))
                .await,
            403
        );
        assert_eq!(
            c.status(
                Method::GET,
                "/api/analytics/jobs?source=retained&from_ms=0&to_ms=1&namespace=tenant-b",
                Some(token)
            )
            .await,
            403
        );
        assert_eq!(
            c.status(
                Method::GET,
                &format!("{detail_a}?namespace=tenant-b"),
                Some(token)
            )
            .await,
            403
        );
        assert_eq!(
            c.status(
                Method::POST,
                &format!("{cancel_a}?namespace=tenant-b"),
                Some(token)
            )
            .await,
            403
        );
    }

    // `scoped-default-client` cannot inspect or cancel tenant-a's job (404 in own namespace).
    assert_eq!(
        c.status(Method::GET, &detail_a, Some("scoped-default-client"))
            .await,
        404
    );
    assert_eq!(
        c.status(Method::POST, &cancel_a, Some("scoped-default-client"))
            .await,
        404
    );

    // `scoped-a-client` sees only tenant-a on /api/overview, /api/jobs, /api/workers, /api/jobs/:id, and can cancel its own job.
    let ov_a = c
        .json(Method::GET, "/api/overview", Some("scoped-a-client"))
        .await;
    assert_eq!(ov_a["scope"]["is_operator"], false);
    assert_eq!(ov_a["scope"]["namespace"], "tenant-a");
    assert_eq!(ov_a["queue"]["queued"], 1);
    assert_eq!(ov_a["budgets"]["max_pending_bytes"], 0);
    assert!(ov_a["journal_stats"].is_null());

    let jobs_a = c
        .json(
            Method::GET,
            "/api/jobs?namespace=all",
            Some("scoped-a-client"),
        )
        .await;
    assert_eq!(jobs_a["total"], 1);
    assert_eq!(jobs_a["jobs"][0]["job_id"], job_a);
    assert_eq!(jobs_a["jobs"][0]["namespace"], "tenant-a");

    assert_eq!(
        c.status(Method::GET, &detail_a, Some("scoped-a-client"))
            .await,
        200
    );
    assert_eq!(
        c.status(Method::POST, &cancel_a, Some("scoped-a-client"))
            .await,
        200
    );

    // Operator token keeps global access to /metrics, /api/jobs, and all namespaces.
    assert_eq!(
        c.status(Method::GET, "/metrics", Some("operator-client"))
            .await,
        200
    );
    let jobs_all = c
        .json(Method::GET, "/api/jobs", Some("operator-client"))
        .await;
    assert_eq!(jobs_all["total"], 2);
}

#[tokio::test]
async fn analytics_pages_metadata_and_validates_ranges_and_sources() {
    let runtime = test_runtime().await;
    let before = anyserve_core::now_ms().saturating_sub(1000);
    let mut expected = Vec::new();
    for i in 0..5 {
        let mut s = spec("analytics.v1", Durability::Ephemeral);
        s.metadata.insert("tag".into(), format!("value-{i}"));
        s.params = b"private request body".to_vec().into();
        expected.push(submit(&runtime, None, s).await);
    }
    runtime
        .cancel(&expected[0], "failed selection".into())
        .await
        .unwrap();
    let end = anyserve_core::now_ms() + 1;
    let c = spawn_console(runtime).await;
    let (mut cursor, mut received) = (None::<String>, Vec::new());
    loop {
        let mut path =
            format!("/api/analytics/jobs?source=retained&from_ms={before}&to_ms={end}&limit=2");
        if let Some(cur) = cursor {
            path.push_str(&format!("&cursor={cur}"));
        }
        let body = c.json(Method::GET, &path, None).await;
        let rows = body["jobs"].as_array().unwrap();
        assert!(rows.len() <= 2);
        for row in rows {
            assert_eq!(row["interface_name"], "analytics.v1");
            assert_eq!(row["durability"], "ephemeral");
            assert!(row["metadata"]["tag"].is_string());
            assert!(row.get("params").is_none() && row.get("outputs").is_none());
            received.push(row["job_id"].as_str().unwrap().to_owned());
        }
        cursor = body["next_cursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    expected.sort();
    received.sort();
    assert_eq!(received, expected);
    for q in [
        "source=archive&from_ms=0&to_ms=100",
        "source=unknown&from_ms=0&to_ms=100",
        "from_ms=0&to_ms=100",
        "source=retained&from_ms=10&to_ms=10",
        "source=retained&from_ms=0&to_ms=9999999999",
        "source=retained&from_ms=0&to_ms=100&cursor=invalid",
    ] {
        assert_eq!(
            c.status(Method::GET, &format!("/api/analytics/jobs?{q}"), None)
                .await,
            400
        );
    }
}

#[tokio::test]
async fn overview_reports_runtime_queue_history_and_workers() {
    let server = Server::start(RuntimeConfig::default(), AuthPolicy::default()).await;
    let runtime = server.runtime.clone();
    let _worker =
        Worker::connect(&server, "worker-overview", vec!["demo.worker.v1".into()], 4).await;
    submit(&runtime, None, spec("demo.queue.v1", Durability::Ephemeral)).await;
    let cancelled = submit(
        &runtime,
        None,
        spec("demo.history.v1", Durability::Ephemeral),
    )
    .await;
    runtime
        .cancel(&cancelled, "test cancellation".into())
        .await
        .unwrap();

    let c = spawn_console(runtime).await;
    let body = c.json(Method::GET, "/api/overview", None).await;
    assert_eq!(body["runtime"]["code"], "memory");
    assert_eq!(body["queue"]["queued"], 1);
    assert_eq!(body["history"]["cancelled"], 1);
    assert_eq!(body["workers"]["healthy"], 1);
    assert_eq!(body["workers"]["draining"], 0);
    let interfaces = body["interfaces"].as_array().unwrap();
    let find = |name: &str| interfaces.iter().find(|i| i["name"] == name).unwrap();
    assert_eq!(find("demo.queue.v1")["queued"], 1);
    assert_eq!(find("demo.worker.v1")["sessions"], 1);
    assert_eq!(find("demo.worker.v1")["free_slots"], 4);
}

#[tokio::test]
async fn jobs_endpoint_filters_and_paginates() {
    let runtime = test_runtime().await;
    let first_id = submit(&runtime, None, spec("demo.first.v1", Durability::Ephemeral)).await;
    let second_id = submit(
        &runtime,
        None,
        spec("demo.second.v1", Durability::Ephemeral),
    )
    .await;
    runtime
        .cancel(&second_id, "test cancellation".into())
        .await
        .unwrap();
    submit(&runtime, None, spec("demo.third.v1", Durability::Ephemeral)).await;

    let c = spawn_console(runtime).await;
    let body = c
        .json(
            Method::GET,
            "/api/jobs?states=cancelled&limit=1&offset=0",
            None,
        )
        .await;
    assert_eq!(body["total"], 1);
    assert!(body["next_page_token"].is_null());
    assert_eq!(body["jobs"].as_array().unwrap().len(), 1);
    assert_eq!(body["jobs"][0]["state"], "cancelled");
    assert_eq!(body["jobs"][0]["job_id"], second_id);
    assert_ne!(body["jobs"][0]["job_id"], first_id);
}

#[tokio::test]
async fn jobs_endpoint_supports_search_worker_time_window_total_and_histogram() {
    let server = Server::start(RuntimeConfig::default(), AuthPolicy::default()).await;
    let (mut worker_alpha, limits_a, hb_a) = connect_session(
        &server.endpoint,
        None,
        v2::Hello {
            worker_id: "worker-alpha".into(),
            interfaces: vec!["embed.v1".into()],
            max_concurrency: 2,
            ..Default::default()
        },
        Some(2),
    )
    .await;
    let (mut worker_beta, limits_b, hb_b) = connect_session(
        &server.endpoint,
        None,
        v2::Hello {
            worker_id: "worker-beta".into(),
            interfaces: vec!["chat.v1".into()],
            max_concurrency: 2,
            ..Default::default()
        },
        Some(2),
    )
    .await;

    let mut s1 = spec("embed.v1", Durability::Ephemeral);
    s1.metadata.insert("source".into(), "mobile-ios".into());
    s1.metadata.insert("trace".into(), "tr-ALPHA-99".into());
    let id1 = submit(&server.runtime, None, s1).await;
    let a1 = accept_assign(&mut worker_alpha).await;
    Attempt::open(&mut worker_alpha.data, &a1, &limits_a, hb_a)
        .await
        .unwrap()
        .finish(&[], v2::finish::Outcome::Succeeded(v2::Succeeded {}))
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(25)).await;
    let split_ts = anyserve_core::now_ms();
    tokio::time::sleep(Duration::from_millis(5)).await;

    let mut s2 = spec("chat.v1", Durability::Ephemeral);
    s2.metadata.insert("source".into(), "web-console".into());
    let id2 = submit(&server.runtime, None, s2).await;
    let a2 = accept_assign(&mut worker_beta).await;
    Attempt::open(&mut worker_beta.data, &a2, &limits_b, hb_b)
        .await
        .unwrap()
        .finish(
            &[],
            v2::finish::Outcome::Failed(v2::ErrorInfo {
                code: "rate_limited".into(),
                message: "Quota Exceeded on GPU".into(),
                retryable: false,
            }),
        )
        .await
        .unwrap();

    let mut s3 = spec("embed.v1", Durability::Ephemeral);
    s3.metadata.insert("source".into(), "cli-batch".into());
    let id3 = submit(&server.runtime, None, s3).await;
    let a3 = accept_assign(&mut worker_alpha).await;
    Attempt::open(&mut worker_alpha.data, &a3, &limits_a, hb_a)
        .await
        .unwrap()
        .finish(&[], v2::finish::Outcome::Succeeded(v2::Succeeded {}))
        .await
        .unwrap();

    let c = spawn_console(server.runtime.clone()).await;

    // Exact total persists across paginated requests.
    let page1 = c
        .json(Method::GET, "/api/jobs?limit=2&offset=0&buckets=16", None)
        .await;
    assert_eq!(page1["total"], 3);
    assert_eq!(page1["next_page_token"], "2");
    assert_eq!(page1["jobs"].as_array().unwrap().len(), 2);

    let histogram = &page1["histogram"];
    let buckets = histogram["buckets"].as_array().unwrap();
    assert_eq!(buckets.len(), 16);
    let mut bucket_sum = 0u64;
    let mut non_empty_bucket: Option<(u64, u64, u64)> = None;
    for b in buckets {
        let count = b["active"].as_u64().unwrap()
            + b["succeeded"].as_u64().unwrap()
            + b["failed"].as_u64().unwrap()
            + b["cancelled"].as_u64().unwrap();
        bucket_sum += count;
        if count > 0 && non_empty_bucket.is_none() {
            non_empty_bucket = Some((
                b["start_ms"].as_u64().unwrap(),
                b["end_ms"].as_u64().unwrap(),
                count,
            ));
        }
    }
    assert_eq!(bucket_sum, 3);

    // Clicking a single bucket yields the exact same matching count via from_ms/to_ms.
    let (b_start, b_end, b_count) = non_empty_bucket.unwrap();
    let clicked = c
        .json(
            Method::GET,
            &format!("/api/jobs?from_ms={b_start}&to_ms={b_end}&buckets=16"),
            None,
        )
        .await;
    assert_eq!(clicked["total"].as_u64().unwrap(), b_count);

    // Worker filter narrows results accurately.
    let by_worker = c
        .json(Method::GET, "/api/jobs?worker=worker-beta", None)
        .await;
    assert_eq!(by_worker["total"], 1);
    assert_eq!(by_worker["jobs"][0]["job_id"], id2);

    // Server-side search matches metadata value, error message, and job_id (case-insensitive).
    let by_meta = c.json(Method::GET, "/api/jobs?q=alpha-99", None).await;
    assert_eq!(by_meta["total"], 1);
    assert_eq!(by_meta["jobs"][0]["job_id"], id1);

    let by_error = c
        .json(Method::GET, "/api/jobs?q=quota%20exceeded", None)
        .await;
    assert_eq!(by_error["total"], 1);
    assert_eq!(by_error["jobs"][0]["job_id"], id2);

    // Time window filter + search compose together cleanly.
    let after_split = c
        .json(
            Method::GET,
            &format!("/api/jobs?from_ms={split_ts}&worker=worker-alpha"),
            None,
        )
        .await;
    assert_eq!(after_split["total"], 1);
    assert_eq!(after_split["jobs"][0]["job_id"], id3);

    let recent = c
        .json(Method::GET, "/api/jobs?window_ms=60000&buckets=8", None)
        .await;
    assert_eq!(recent["total"], 3);

    // Consecutive rolling window_ms queries share snapped bucket bounds within a step interval.
    let recent_2 = c
        .json(Method::GET, "/api/jobs?window_ms=900000&buckets=32", None)
        .await;
    let recent_3 = c
        .json(Method::GET, "/api/jobs?window_ms=900000&buckets=32", None)
        .await;
    assert_eq!(
        recent_2["histogram"]["start_ms"],
        recent_3["histogram"]["start_ms"]
    );
    assert_eq!(
        recent_2["histogram"]["end_ms"],
        recent_3["histogram"]["end_ms"]
    );

    // Invalid ranges/queries return 400.
    assert_eq!(
        c.status(Method::GET, "/api/jobs?from_ms=100&to_ms=100", None)
            .await,
        400
    );
    assert_eq!(
        c.status(Method::GET, "/api/jobs?window_ms=0", None).await,
        400
    );
    let long_q = "x".repeat(257);
    assert_eq!(
        c.status(Method::GET, &format!("/api/jobs?q={long_q}"), None)
            .await,
        400
    );

    drop(c);
    drop(worker_alpha);
    drop(worker_beta);
    server.stop().await;
}

#[tokio::test]
async fn job_detail_and_cancel_endpoint_return_payloads() {
    let runtime = test_runtime().await;
    let job_id = submit(
        &runtime,
        None,
        spec("demo.detail.v1", Durability::Ephemeral),
    )
    .await;
    let c = spawn_console(runtime).await;
    let body = c
        .json(Method::GET, &format!("/api/jobs/{job_id}"), None)
        .await;
    assert!(!body["events"].as_array().unwrap().is_empty());
    assert_eq!(body["history_incomplete"], false);
    assert!(body.get("streams").is_none());
    assert_eq!(body["job"]["params_size_bytes"], 5);
    assert_eq!(body["job"]["inputs"][0]["kind"], "inline");
    assert!(body["job"]["inputs"][0].get("content").is_none());

    let cancel_body = c
        .json(Method::POST, &format!("/api/jobs/{job_id}/cancel"), None)
        .await;
    assert_eq!(cancel_body["job"]["state"], "cancelled");
}

#[tokio::test]
async fn workers_endpoint_reports_health() {
    let server = Server::start(RuntimeConfig::default(), AuthPolicy::default()).await;
    let _worker = Worker::connect(&server, "worker-health", vec!["demo.worker.v1".into()], 4).await;
    let c = spawn_console(server.runtime.clone()).await;
    let body = c.json(Method::GET, "/api/workers", None).await;
    assert_eq!(body["total"], 1);
    assert_eq!(body["healthy"], 1);
    assert_eq!(body["workers"][0]["worker_id"], "worker-health");
    assert_eq!(body["workers"][0]["healthy"], true);
}

#[tokio::test]
async fn evicted_durable_details_show_missing_spec_and_incomplete_history() {
    let path = temporary_path("console-journal.sqlite");
    let cfg = RuntimeConfig {
        journal: Some(JournalConfig::new(&path)),
        max_terminal_jobs: 0,
        ..Default::default()
    };
    let server = Server::start(cfg, AuthPolicy::default()).await;
    let mut worker = Worker::connect(&server, "cold-console", vec!["demo.cold.v1".into()], 1).await;
    let job_id = submit(
        &server.runtime,
        None,
        spec("demo.cold.v1", Durability::Durable),
    )
    .await;
    let _assignment = worker.assignment().await;
    server.runtime.cancel(&job_id, "test".into()).await.unwrap();
    wait_until(|| server.runtime.spec(&job_id).is_err()).await;

    let c = spawn_console(server.runtime.clone()).await;
    let listed = c.json(Method::GET, "/api/jobs", None).await;
    assert!(listed["jobs"].as_array().unwrap().is_empty());
    assert!(listed["next_page_token"].is_null());

    let body = c
        .json(Method::GET, &format!("/api/jobs/{job_id}"), None)
        .await;
    assert_eq!(body["job"]["state"], "cancelled");
    assert!(body["job"]["demand"].is_null());
    assert!(body["job"]["policy"].is_null());
    assert!(body["job"]["inputs"].as_array().unwrap().is_empty());
    assert_eq!(body["history_incomplete"], true);
    assert!(body["attempts"].as_array().unwrap().is_empty());
    assert!(body.get("streams").is_none());
    drop(c);
    server.stop().await;
    cleanup_sqlite(&path);
}

#[tokio::test]
async fn cold_result_preview_is_bounded_and_works_with_an_exhausted_result_budget() {
    const SIZE: usize = 5 * 1024 * 1024;
    const BINARY_SIZE: usize = 8192;
    let path = temporary_path("console-result.sqlite");
    let cfg = RuntimeConfig {
        journal: Some(JournalConfig::new(&path)),
        max_terminal_jobs: 0,
        max_result_bytes: (SIZE + BINARY_SIZE + 128) as u64,
        ..Default::default()
    };
    let server = Server::start(cfg, AuthPolicy::default()).await;
    let mut worker = Worker::connect(&server, "cold-result", vec!["demo.cold.v1".into()], 1).await;
    let job_id = submit(
        &server.runtime,
        None,
        spec("demo.cold.v1", Durability::Durable),
    )
    .await;
    let assignment = worker.assignment().await;
    let mut attempt = Attempt::open(
        &mut worker.session.data,
        &assignment,
        &worker.limits,
        worker.heartbeat_timeout,
    )
    .await
    .unwrap();
    attempt
        .finish(
            &[
                v2::Object {
                    body: Some(v2::object::Body::Inline(vec![b'a'; SIZE].into())),
                    metadata: [("content_type".into(), "text/plain".into())].into(),
                },
                v2::Object {
                    body: Some(v2::object::Body::Inline(vec![0; BINARY_SIZE].into())),
                    ..Default::default()
                },
                v2::Object {
                    body: Some(v2::object::Body::Uri("s3://media/video.mp4".into())),
                    metadata: [("content_type".into(), "video/mp4".into())].into(),
                },
                v2::Object {
                    body: Some(v2::object::Body::Inline(Vec::new().into())),
                    ..Default::default()
                },
            ],
            v2::finish::Outcome::Succeeded(v2::Succeeded {}),
        )
        .await
        .unwrap();
    drop(attempt);
    wait_until(|| server.runtime.stats().result_bytes == 0).await;

    // A business reader holds the full result. Another full read must fail,
    // but concurrent management previews must still work and leave that budget alone.
    let held = server.runtime.get_job(&job_id, true).await.unwrap();
    assert_eq!(held.outputs.as_ref().unwrap()[0].inline_len(), SIZE);
    assert_eq!(
        server.runtime.stats().result_bytes,
        (SIZE + BINARY_SIZE) as u64
    );
    assert_eq!(
        server
            .runtime
            .get_job(&job_id, true)
            .await
            .unwrap_err()
            .kind,
        anyserve_core::error::ErrorKind::ResourceExhausted
    );

    let c = spawn_console(server.runtime.clone()).await;
    let detail_path = format!("/api/jobs/{job_id}");
    for body in
        futures::future::join_all((0..8).map(|_| c.json(Method::GET, &detail_path, None))).await
    {
        assert_eq!(body["job"]["output_preview"]["preview"], "a".repeat(4096));
        assert_eq!(
            body["job"]["output_preview"]["size_bytes"],
            SIZE + BINARY_SIZE
        );
        assert_eq!(body["job"]["output_preview"]["truncated"], true);
        assert_eq!(body["job"]["output_preview"]["content_type"], "text/plain");
        let outputs = &body["job"]["outputs"];
        assert_eq!(outputs[0]["size_bytes"], SIZE);
        assert_eq!(outputs[0]["preview"], "a".repeat(4096));
        assert_eq!(outputs[0]["truncated"], true);
        assert_eq!(outputs[1]["size_bytes"], BINARY_SIZE);
        assert!(outputs[1]["preview"].is_null());
        assert_eq!(outputs[2]["uri"], "s3://media/video.mp4");
        assert_eq!(outputs[2]["content_type"], "video/mp4");
        assert!(outputs[2]["size_bytes"].is_null());
        assert_eq!(outputs[3]["size_bytes"], 0);
        assert_eq!(outputs[3]["truncated"], false);
        assert!(outputs[3]["preview"].is_null());
        assert_eq!(
            server.runtime.stats().result_bytes,
            (SIZE + BINARY_SIZE) as u64
        );
    }
    drop(held);
    assert_eq!(server.runtime.stats().result_bytes, 0);
    drop(c);
    server.stop().await;
    cleanup_sqlite(&path);
}

#[tokio::test]
async fn management_metrics_follow_native_jobs_and_worker_reservations() {
    let path = temporary_path("metrics.sqlite");
    let cfg = RuntimeConfig {
        journal: Some(JournalConfig::new(&path)),
        ..Default::default()
    };
    let server = Server::start(cfg, AuthPolicy::default()).await;
    let c = spawn_console(server.runtime.clone()).await;
    let mut client = ExecutionClient::connect_with_token(&server.endpoint, None)
        .await
        .unwrap();
    client
        .submit(
            None,
            v2::JobSpec {
                demand: Some(v2::Demand {
                    interface: "demo.metrics.v1".into(),
                    ..Default::default()
                }),
                inputs: vec![v2::Object {
                    body: Some(v2::object::Body::Inline(b"payload".to_vec().into())),
                    ..Default::default()
                }],
                policy: Some(v2::ExecutionPolicy {
                    durability: v2::Durability::Durable as i32,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let resp = c.send(Method::GET, "/metrics", None).await;
    assert_eq!(resp.headers()["content-type"], "text/plain; version=0.0.4");
    let queued = resp.text().await.unwrap();
    for line in [
        "anyserve_jobs{state=\"queued\"} 1\n",
        "anyserve_live_workers 0\n",
        "anyserve_budget_bytes{budget=\"input\"} 7\n",
        "anyserve_interface_jobs{interface=\"demo.metrics.v1\",state=\"queued\"} 1\n",
    ] {
        assert!(queued.contains(line), "missing {line}");
    }

    let mut worker =
        Worker::connect(&server, "metrics-worker", vec!["demo.metrics.v1".into()], 2).await;
    let assignment = worker.assignment().await;
    let running = c.text("/metrics", None).await;
    for line in [
        "anyserve_jobs{state=\"running\"} 1\n",
        "anyserve_live_workers 1\n",
        "anyserve_active_leases 1\n",
        "anyserve_interface_free_slots{interface=\"demo.metrics.v1\"} 1\n",
    ] {
        assert!(running.contains(line), "missing {line}");
    }

    let mut attempt = Attempt::open(
        &mut worker.session.data,
        &assignment,
        &worker.limits,
        worker.heartbeat_timeout,
    )
    .await
    .unwrap();
    attempt
        .finish(&[], v2::finish::Outcome::Succeeded(v2::Succeeded {}))
        .await
        .unwrap();
    let terminal = c.text("/metrics", None).await;
    for line in [
        "anyserve_jobs{state=\"succeeded\"} 1\n",
        "anyserve_active_leases 0\n",
        "anyserve_budget_bytes{budget=\"input\"} 0\n",
        "# TYPE anyserve_journal_committed_ops_total counter\n",
        "anyserve_journal_committed_ops_total 4\n",
        "# TYPE anyserve_journal_committed_batches_total counter\n",
        "# TYPE anyserve_journal_last_commit_duration_seconds gauge\n",
    ] {
        assert!(terminal.contains(line), "missing {line}");
    }
    assert!(!terminal.contains("anyserve_journal_last_commit_seconds"));
    for line in terminal.lines().filter(|l| l.starts_with("# TYPE ")) {
        let family = line.split_whitespace().nth(2).unwrap();
        assert!(
            terminal
                .lines()
                .any(|l| l.starts_with(&format!("# HELP {family} "))),
            "missing HELP for {family}"
        );
    }
    drop(c);
    server.stop().await;
    cleanup_sqlite(&path);
}

#[tokio::test]
async fn management_liveness_and_readiness_are_separate() {
    let runtime = test_runtime().await;
    let c = spawn_console_auth(
        runtime.clone(),
        AuthPolicy::new(["client".into()], ["worker".into()]),
    )
    .await;
    assert_eq!(c.status(Method::GET, "/readyz", None).await, 204);
    runtime.shutdown().await;
    assert_eq!(c.status(Method::GET, "/healthz", None).await, 204);
    assert_eq!(c.status(Method::GET, "/readyz", None).await, 503);
    assert!(
        c.text("/metrics", Some("client"))
            .await
            .contains("anyserve_runtime_ready 0\n")
    );
}

#[test]
fn format_host_port_handles_ipv4_hostnames_and_ipv6() {
    assert_eq!(format_host_port("127.0.0.1", 50052), "127.0.0.1:50052");
    assert_eq!(format_host_port("localhost", 50052), "localhost:50052");
    assert_eq!(format_host_port("::1", 50052), "[::1]:50052");
    assert_eq!(format_host_port("[::1]", 50052), "[::1]:50052");
}

#[tokio::test]
async fn overview_exposes_health_control_plane_budgets_journal_policies_and_pools() {
    let path = temporary_path("overview-enriched.sqlite");
    let cfg = RuntimeConfig {
        journal: Some(JournalConfig::new(&path)),
        max_sessions: 128,
        priority_levels: 8,
        default_max_attempts: 5,
        heartbeat_interval: Duration::from_secs(2),
        heartbeat_timeout: Duration::from_secs(9),
        reconnect_grace: Some(Duration::from_secs(4)),
        max_pending_bytes: 1_000_000,
        max_result_bytes: 2_000_000,
        max_event_bytes: 3_000_000,
        interfaces: BTreeMap::from([
            (
                "alpha.idle.v1".into(),
                InterfacePolicy {
                    max_queue: Some(50),
                    queue_timeout: Some(Duration::from_millis(1200)),
                    max_in_flight_per_key: Some(4),
                    pool_tiers: vec![PoolTier {
                        pool: "gpu-primary".into(),
                        spillover_after: Duration::from_millis(500),
                        reconnect_grace: Some(Duration::from_secs(2)),
                    }],
                },
            ),
            (
                "zebra.active.v1".into(),
                InterfacePolicy {
                    max_queue: Some(10),
                    pool_tiers: vec![PoolTier {
                        pool: "gpu-primary".into(),
                        spillover_after: Duration::from_millis(0),
                        reconnect_grace: None,
                    }],
                    ..Default::default()
                },
            ),
        ]),
        ..Default::default()
    };
    let server = Server::start(cfg, AuthPolicy::default()).await;
    let hello = v2::Hello {
        worker_id: "pool-worker".into(),
        pool: "gpu-primary".into(),
        interfaces: vec!["zebra.active.v1".into(), "dynamic.unconfigured.v1".into()],
        max_concurrency: 3,
        total_capacity: [("gpu".into(), 1)].into(),
        ..Default::default()
    };
    let (mut session, _, _) = connect_session(&server.endpoint, None, hello, Some(3)).await;
    wait_until(|| !server.runtime.list_workers().is_empty()).await;

    let mut first = spec("zebra.active.v1", Durability::Durable);
    first.inputs = vec![Object::inline(b"hello world".as_slice())];
    submit(&server.runtime, None, first).await;
    accept_assign(&mut session).await;

    // Exhaust free slots and create queued demand for desired_additional_slots > 0.
    for _ in 0..4 {
        let mut s = spec("zebra.active.v1", Durability::Durable);
        s.inputs = vec![Object::inline(b"hello world".as_slice())];
        s.demand
            .required_attributes
            .insert("region".into(), "unreachable".into());
        submit(&server.runtime, None, s).await;
    }

    let c = ConsoleClient::spawn(
        server.runtime.clone(),
        AuthPolicy::new(["op-secret".into()], []),
        ControlPlaneMetadata {
            grpc_enabled: true,
            grpc_listen: "0.0.0.0:50062".into(),
            grpc_tls_enabled: true,
            public_endpoint: Some("wss://anyserve.example.com".into()),
            ..ControlPlaneMetadata::default()
        },
    )
    .await;
    let body = c
        .json(Method::GET, "/api/overview", Some("op-secret"))
        .await;

    assert_eq!(body["runtime"]["code"], "memory_plus_sqlite");
    assert_eq!(body["runtime"]["journal"], "sqlite");
    assert_eq!(
        body["health"],
        json!({"live": true, "ready": true, "journal": {"status": "healthy", "message": null}})
    );

    let cp = &body["control_plane"];
    assert_eq!(cp["grpc_listen"], "0.0.0.0:50062");
    assert_eq!(cp["grpc_tls_enabled"], true);
    assert_eq!(cp["public_endpoint"], "wss://anyserve.example.com");
    assert!(
        cp["console_listen"]
            .as_str()
            .unwrap()
            .starts_with("127.0.0.1:")
    );
    assert_eq!(cp["auth_enabled"], true);
    assert!(cp["generation"].as_u64().unwrap() >= 1);
    for (k, v) in [
        ("retained_jobs", 0),
        ("sessions", 1),
        ("max_sessions", 128),
        ("priority_levels", 8),
        ("default_max_attempts", 5),
        ("heartbeat_interval_ms", 2000),
        ("heartbeat_timeout_ms", 9000),
        ("reconnect_grace_ms", 4000),
    ] {
        assert_eq!(cp[k], v, "cp.{k}");
    }

    let budgets = &body["budgets"];
    for (k, v) in [
        ("input_bytes", 80),
        ("max_pending_bytes", 1_000_000),
        ("result_bytes", 0),
        ("max_result_bytes", 2_000_000),
        ("max_event_bytes", 3_000_000),
    ] {
        assert_eq!(budgets[k], v, "budgets.{k}");
    }
    assert!(budgets["event_bytes"].as_u64().unwrap() > 0);
    assert!(body["journal_stats"]["committed_batches"].as_u64().unwrap() >= 1);
    assert!(body["journal_stats"]["committed_ops"].as_u64().unwrap() >= 5);

    let ifaces = body["interfaces"].as_array().unwrap();
    let names: Vec<&str> = ifaces.iter().map(|i| i["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        [
            "alpha.idle.v1",
            "dynamic.unconfigured.v1",
            "zebra.active.v1"
        ]
    );
    assert_eq!(ifaces[0]["queued"], 0);
    assert_eq!(ifaces[0]["sessions"], 0);
    assert_eq!(ifaces[0]["policy"]["max_queue"], 50);
    assert_eq!(ifaces[0]["policy"]["queue_timeout_ms"], 1200);
    assert_eq!(ifaces[0]["policy"]["max_in_flight_per_key"], 4);
    assert_eq!(
        ifaces[0]["policy"]["pool_tiers"][0],
        json!({"pool": "gpu-primary", "spillover_after_ms": 500, "reconnect_grace_ms": 2000})
    );
    assert!(ifaces[1]["policy"].is_null());
    assert_eq!(ifaces[1]["sessions"], 1);
    assert_eq!(ifaces[1]["free_slots"], 2);
    assert_eq!(ifaces[2]["queued"], 4);
    assert_eq!(ifaces[2]["running"], 1);
    assert_eq!(ifaces[2]["policy"]["max_queue"], 10);

    let pool = body["pools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["interface"] == "zebra.active.v1" && p["pool"] == "gpu-primary")
        .unwrap();
    assert_eq!(
        pool,
        &json!({"namespace": "default", "interface": "zebra.active.v1", "pool": "gpu-primary", "sessions": 1, "free_slots": 2, "active_leases": 1, "desired_additional_slots": 2})
    );

    drop(c);
    drop(session);
    server.stop().await;
    cleanup_sqlite(&path);
}

#[tokio::test]
async fn overview_memory_mode_reports_disabled_journal_and_null_journal_stats() {
    let c = spawn_console(test_runtime().await).await;
    let body = c.json(Method::GET, "/api/overview", None).await;
    assert_eq!(
        body["health"],
        json!({"live": true, "ready": true, "journal": {"status": "disabled", "message": null}})
    );
    assert!(body["journal_stats"].is_null());
    assert_eq!(body["control_plane"]["auth_enabled"], false);
    assert!(body["control_plane"]["reconnect_grace_ms"].is_null());
    assert!(body["pools"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn run_server_serves_control_plane_metadata_and_shuts_down_cleanly() {
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let cfg = ServeConsoleConfig {
        listen: "127.0.0.1:0".into(),
        allowed_origins: vec![" http://console.test ".into(), "".into()],
        public_endpoint: None,
        auth_portal_url: None,
        public_demo_namespace: None,
    };
    let meta = ControlPlaneMetadata {
        grpc_enabled: true,
        grpc_listen: "127.0.0.1:50099".into(),
        grpc_tls_enabled: true,
        ..ControlPlaneMetadata::default()
    };
    let task = tokio::spawn(run_server(
        addr,
        test_runtime().await,
        cfg,
        meta,
        RuntimeMode::Memory,
        Arc::new(AuthPolicy::default()),
        shutdown_rx,
    ));
    let _ = shutdown_tx.send(true);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn workers_endpoint_reports_session_pool_namespace_load_draining_and_disconnected() {
    let cfg = RuntimeConfig {
        reconnect_grace: Some(Duration::from_secs(30)),
        ..Default::default()
    };
    let server = Server::start(cfg, AuthPolicy::default()).await;

    let (mut healthy, _, _) = connect_session(
        &server.endpoint,
        Some("team-alpha"),
        v2::Hello {
            worker_id: "w-healthy".into(),
            pool: "spot".into(),
            interfaces: vec!["demo.v1".into()],
            max_concurrency: 4,
            ..Default::default()
        },
        Some(4),
    )
    .await;
    send_msg(
        &mut healthy,
        v2::worker_message::Msg::Heartbeat(v2::Heartbeat {
            load: Some(v2::Load {
                queued: 2,
                running: 1,
                utilization: 0.75,
                custom: [("vram_used_mb".into(), 4096.0)].into(),
            }),
        }),
    )
    .await;

    let (mut draining, _, _) = connect_session(
        &server.endpoint,
        None,
        v2::Hello {
            worker_id: "w-draining".into(),
            pool: "ondemand".into(),
            interfaces: vec!["demo.v1".into()],
            max_concurrency: 2,
            ..Default::default()
        },
        None,
    )
    .await;
    send_msg(
        &mut draining,
        v2::worker_message::Msg::Draining(v2::Draining { preempting: false }),
    )
    .await;

    let (mut disconnected, _, _) = connect_session(
        &server.endpoint,
        None,
        v2::Hello {
            worker_id: "w-disconnected".into(),
            pool: "edge".into(),
            interfaces: vec!["demo.disconnect.v1".into()],
            max_concurrency: 1,
            ..Default::default()
        },
        Some(1),
    )
    .await;
    wait_until(|| {
        server
            .runtime
            .list_workers()
            .iter()
            .any(|w| w.worker_id == "w-disconnected")
    })
    .await;
    submit(
        &server.runtime,
        None,
        spec("demo.disconnect.v1", Durability::Ephemeral),
    )
    .await;
    accept_assign(&mut disconnected).await;
    wait_until(|| {
        server
            .runtime
            .list_workers()
            .iter()
            .any(|w| w.worker_id == "w-disconnected" && w.active_leases == 1)
    })
    .await;
    drop(disconnected);

    wait_until(|| {
        let ws = server.runtime.list_workers();
        ws.len() == 3
            && ws
                .iter()
                .any(|w| w.worker_id == "w-healthy" && w.load.queued == 2)
            && ws.iter().any(|w| w.worker_id == "w-draining" && w.draining)
            && ws
                .iter()
                .any(|w| w.worker_id == "w-disconnected" && !w.connected)
    })
    .await;

    let c = spawn_console(server.runtime.clone()).await;
    let body = c.json(Method::GET, "/api/workers", None).await;
    assert_eq!(body["total"], 3);
    assert_eq!(body["healthy"], 1);
    assert_eq!(body["draining"], 1);
    assert_eq!(body["disconnected"], 1);

    let w_h = body["workers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["worker_id"] == "w-healthy")
        .unwrap();
    assert!(!w_h["session_id"].as_str().unwrap().is_empty());
    assert_eq!(w_h["namespace"], "team-alpha");
    assert_eq!(w_h["pool"], "spot");
    assert!(w_h["connected_at_ms"].as_u64().unwrap() > 0);
    assert_eq!(w_h["utilization"], 0.75);
    assert_eq!(
        w_h["load"],
        json!({"queued": 2, "running": 1, "utilization": 0.75, "custom": {"vram_used_mb": 4096.0}})
    );

    let overview = c.json(Method::GET, "/api/overview", None).await;
    assert_eq!(overview["workers"]["total"], 3);
    assert_eq!(overview["workers"]["healthy"], 1);
    assert_eq!(overview["workers"]["draining"], 1);
    assert_eq!(overview["workers"]["unavailable"], 2);

    drop(c);
    drop(healthy);
    drop(draining);
    server.stop().await;
}

#[tokio::test]
async fn jobs_endpoints_filter_and_expose_enriched_summary_and_detail_fields() {
    let server = Server::start(RuntimeConfig::default(), AuthPolicy::default()).await;
    let (mut worker_beta, limits, hb) = connect_session(
        &server.endpoint,
        Some("team-beta"),
        v2::Hello {
            worker_id: "shared-worker-id".into(),
            pool: "beta-pool".into(),
            interfaces: vec!["iface.a".into()],
            max_concurrency: 2,
            ..Default::default()
        },
        Some(2),
    )
    .await;
    // Also connect a default-namespace worker with the SAME worker_id to verify namespace isolation.
    let _worker_default =
        Worker::connect(&server, "shared-worker-id", vec!["iface.b".into()], 1).await;

    let before = anyserve_core::now_ms().saturating_sub(1000);
    let mut beta_spec = spec("iface.a", Durability::Ephemeral);
    beta_spec.demand.affinity_key = "aff-1".into();
    beta_spec.policy.fairness_key = "fair-1".into();
    beta_spec.policy.concurrency_key = "conc-1".into();
    let beta_failed_id = submit(&server.runtime, Some("team-beta"), beta_spec).await;

    let assign = accept_assign(&mut worker_beta).await;
    let mut attempt = Attempt::open(&mut worker_beta.data, &assign, &limits, hb)
        .await
        .unwrap();
    attempt
        .finish(
            &[],
            v2::finish::Outcome::Failed(v2::ErrorInfo {
                code: "bad_input".into(),
                message: "bad payload".into(),
                retryable: false,
            }),
        )
        .await
        .unwrap();

    let mut unreach_a = spec("iface.a", Durability::Ephemeral);
    unreach_a
        .demand
        .required_attributes
        .insert("unreachable".into(), "true".into());
    let beta_cancel_id = submit(&server.runtime, Some("team-beta"), unreach_a).await;

    let mut unreach_b = spec("iface.b", Durability::Ephemeral);
    unreach_b
        .demand
        .required_attributes
        .insert("unreachable".into(), "true".into());
    let default_id = submit(&server.runtime, None, unreach_b).await;

    let end = anyserve_core::now_ms() + 1;
    let c = spawn_console(server.runtime.clone()).await;

    assert_eq!(
        c.json(Method::GET, "/api/jobs?interface=iface.a", None)
            .await["jobs"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let by_ns = c
        .json(
            Method::GET,
            "/api/jobs?namespace=team-beta&states=failed",
            None,
        )
        .await;
    let row = &by_ns["jobs"].as_array().unwrap()[0];
    assert_eq!(by_ns["jobs"].as_array().unwrap().len(), 1);
    assert_eq!(row["job_id"], beta_failed_id);
    assert_eq!(row["namespace"], "team-beta");
    assert_eq!(row["durability"], "ephemeral");
    assert_eq!(row["last_error"], "bad payload");
    assert_eq!(row["error_code"], "bad_input");
    assert_eq!(row["error_retryable"], false);

    assert_eq!(
        c.json(Method::GET, "/api/jobs?interface=%20%20&namespace=", None)
            .await["jobs"]
            .as_array()
            .unwrap()
            .len(),
        3
    );

    let detail = c
        .json(
            Method::GET,
            &format!("/api/jobs/{beta_failed_id}?namespace=team-beta"),
            None,
        )
        .await;
    assert_eq!(detail["job"]["namespace"], "team-beta");
    assert_eq!(detail["job"]["durability"], "ephemeral");
    assert_eq!(detail["job"]["error_code"], "bad_input");
    assert_eq!(detail["job"]["error_retryable"], false);
    assert_eq!(detail["job"]["demand"]["affinity_key"], "aff-1");
    assert_eq!(detail["job"]["policy"]["fairness_key"], "fair-1");
    assert_eq!(detail["job"]["policy"]["concurrency_key"], "conc-1");
    assert_eq!(detail["latest_worker"]["namespace"], "team-beta");
    assert_eq!(detail["latest_worker"]["pool"], "beta-pool");

    assert_eq!(
        c.status(Method::GET, &format!("/api/jobs/{beta_failed_id}"), None)
            .await,
        404
    );
    assert_eq!(
        c.status(Method::GET, &format!("/api/jobs/{default_id}"), None)
            .await,
        200
    );

    let cancelled = c
        .json(
            Method::POST,
            &format!("/api/jobs/{beta_cancel_id}/cancel?namespace=team-beta"),
            None,
        )
        .await;
    assert_eq!(cancelled["job"]["state"], "cancelled");
    assert_eq!(cancelled["job"]["namespace"], "team-beta");
    assert_eq!(cancelled["job"]["error_code"], "cancelled");

    let analytics = c.json(Method::GET, &format!("/api/analytics/jobs?source=retained&from_ms={before}&to_ms={end}&namespace=team-beta"), None).await;
    let rows = analytics["jobs"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(
        rows.iter()
            .all(|j| j["namespace"] == "team-beta" && j["durability"] == "ephemeral")
    );

    drop(c);
    drop(worker_beta);
    server.stop().await;
}

#[tokio::test]
async fn cors_middleware_allows_only_configured_origins() {
    let c = spawn_console(test_runtime().await).await;
    let allowed = c
        .http
        .get(format!("{}/api/overview", c.base))
        .header("origin", "http://console.test")
        .send()
        .await
        .unwrap();
    assert_eq!(
        allowed.headers()["access-control-allow-origin"],
        "http://console.test"
    );
    assert_eq!(
        allowed.headers()["access-control-expose-headers"],
        "x-anyserve-grpc-code"
    );
    let disallowed = c
        .http
        .get(format!("{}/api/overview", c.base))
        .header("origin", "http://evil.test")
        .send()
        .await
        .unwrap();
    assert!(
        disallowed
            .headers()
            .get("access-control-allow-origin")
            .is_none()
    );
    assert!(
        disallowed
            .headers()
            .get("access-control-expose-headers")
            .is_none()
    );

    // Empty allowed_origins emits zero Vary / Access-Control-* headers.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let runtime = test_runtime().await;
    let state = AppState {
        router: anyserve_core::router::RuntimeRouter::single(runtime),
        auth: Arc::new(AuthPolicy::default()),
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
            p2p_relay_enabled: false,
            p2p_relay_url: None,
        }),
        #[cfg(feature = "direct")]
        p2p_relay: None,
        settings: super::settings::SettingsStore::default(),
    };
    let handle = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let empty_resp = c
        .http
        .get(format!("http://{addr}/api/overview"))
        .header("origin", "http://console.test")
        .send()
        .await
        .unwrap();
    assert_eq!(empty_resp.status().as_u16(), 200);
    assert!(empty_resp.headers().get("vary").is_none());
    assert!(
        empty_resp
            .headers()
            .get("access-control-allow-origin")
            .is_none()
    );
    assert!(
        empty_resp
            .headers()
            .get("access-control-expose-headers")
            .is_none()
    );
    handle.abort();
}

#[tokio::test]
async fn console_mounts_http_ws_outside_operator_middleware_and_allows_namespace_cors() {
    let runtime = test_runtime().await;
    let policy = AuthPolicy::new(["op-client".into()], ["op-worker".into()]).with_scoped_tokens([
        ScopedToken {
            token: "tenant-client".into(),
            role: Role::Client,
            namespace: "tenant-a".into(),
            subject: "tenant-a".into(),
            forced_pool: None,
        },
        ScopedToken {
            token: "tenant-worker".into(),
            role: Role::Worker,
            namespace: "tenant-a".into(),
            subject: "worker-a".into(),
            forced_pool: None,
        },
    ]);
    let c = spawn_console_auth(runtime, policy).await;

    // CORS preflight advertises x-anyserve-namespace.
    let preflight = c
        .http
        .request(
            Method::OPTIONS,
            format!("{}/rpc/v2/client/list_jobs", c.base),
        )
        .header("origin", "http://console.test")
        .header(
            "access-control-request-headers",
            "authorization,x-anyserve-namespace",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(preflight.status().as_u16(), 204);
    assert!(
        preflight.headers()["access-control-allow-headers"]
            .to_str()
            .unwrap()
            .contains("x-anyserve-namespace")
    );

    // Operator-only /metrics rejects scoped tenant & worker tokens; Console /api/overview allows tenant client (scoped) and rejects worker (403).
    assert_eq!(
        c.status(Method::GET, "/metrics", Some("tenant-client"))
            .await,
        403
    );
    assert_eq!(
        c.status(Method::GET, "/api/overview", Some("tenant-client"))
            .await,
        200
    );
    assert_eq!(
        c.status(Method::GET, "/api/overview", Some("tenant-worker"))
            .await,
        403
    );

    // Scoped client token succeeds on mounted /rpc/v2/client/list_jobs (empty protobuf ListJobsRequest).
    let rpc_ok = c
        .http
        .post(format!("{}/rpc/v2/client/list_jobs", c.base))
        .bearer_auth("tenant-client")
        .header("origin", "http://console.test")
        .header("content-type", "application/x-protobuf")
        .body(Vec::<u8>::new())
        .send()
        .await
        .unwrap();
    assert_eq!(rpc_ok.status().as_u16(), 200);
    assert_eq!(rpc_ok.headers()["content-type"], "application/x-protobuf");
    assert_eq!(
        rpc_ok.headers()["access-control-allow-origin"],
        "http://console.test"
    );
    assert_eq!(
        rpc_ok.headers()["access-control-expose-headers"],
        "x-anyserve-grpc-code"
    );

    // Worker token is rejected on /rpc/v2/client/list_jobs with 403 + x-anyserve-grpc-code: 7 + CORS expose.
    let rpc_denied = c
        .http
        .post(format!("{}/rpc/v2/client/list_jobs", c.base))
        .bearer_auth("tenant-worker")
        .header("origin", "http://console.test")
        .header("content-type", "application/x-protobuf")
        .body(Vec::<u8>::new())
        .send()
        .await
        .unwrap();
    assert_eq!(rpc_denied.status().as_u16(), 403);
    assert_eq!(rpc_denied.headers()["x-anyserve-grpc-code"], "7");
    assert_eq!(
        rpc_denied.headers()["access-control-allow-origin"],
        "http://console.test"
    );
    assert_eq!(
        rpc_denied.headers()["access-control-expose-headers"],
        "x-anyserve-grpc-code"
    );

    // Mounted WS route upgrades cleanly for worker token and rejects client token pre-upgrade.
    let ws_denied = c
        .http
        .get(format!("{}/ws/v2/worker/session", c.base))
        .bearer_auth("tenant-client")
        .header("connection", "Upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .send()
        .await
        .unwrap();
    assert_eq!(ws_denied.status().as_u16(), 403);
    assert_eq!(ws_denied.headers()["x-anyserve-grpc-code"], "7");

    // Use HTTP/1.1 raw socket to verify 101 Switching Protocols on /ws/v2/worker/session.
    let addr = c.base.strip_prefix("http://").unwrap();
    let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let req = format!(
        "GET /ws/v2/worker/session HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer tenant-worker\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    );
    tcp.write_all(req.as_bytes()).await.unwrap();
    let mut buf = [0u8; 512];
    let n = tcp.read(&mut buf).await.unwrap();
    let head = String::from_utf8_lossy(&buf[..n]);
    assert!(head.starts_with("HTTP/1.1 101"), "{head}");

    // Mounted unary route preserves > 2 MiB DefaultBodyLimit (invalid protobuf > 2 MiB returns 400, not 413).
    let large_invalid = vec![0xFFu8; 3 * 1024 * 1024];
    let large_resp = c
        .http
        .post(format!("{}/rpc/v2/client/submit", c.base))
        .bearer_auth("tenant-client")
        .header("content-type", "application/x-protobuf")
        .body(large_invalid)
        .send()
        .await
        .unwrap();
    assert_eq!(large_resp.status().as_u16(), 400);
    assert_eq!(large_resp.headers()["x-anyserve-grpc-code"], "3");
}

#[test]
fn runtime_mode_summary_covers_cloudflare_journal() {
    let summary = runtime_mode_summary(RuntimeMode::MemoryPlusCloudflare);
    assert_eq!(summary.code, "memory_plus_cloudflare");
    assert_eq!(summary.label, "Memory + Cloudflare journal");
    assert_eq!(summary.journal, "cloudflare");
}

#[tokio::test]
async fn overview_omits_recommended_poll_ms_when_none_and_serializes_when_some() {
    let runtime = test_runtime().await;
    let c = spawn_console(runtime).await;
    let body = c.json(Method::GET, "/api/overview", None).await;
    let cp = body["control_plane"].as_object().unwrap();
    assert!(
        !cp.contains_key("recommended_poll_ms"),
        "expected /api/overview control_plane to omit recommended_poll_ms when None: {body}"
    );

    let make_summary = |recommended_poll_ms: Option<u64>| ControlPlaneSummary {
        grpc_enabled: true,
        grpc_listen: "127.0.0.1:50052".into(),
        grpc_tls_enabled: false,
        console_listen: "127.0.0.1:3001".into(),
        public_endpoint: None,
        auth_portal_url: None,
        p2p_relay_enabled: false,
        p2p_relay_url: None,
        auth_enabled: false,
        generation: 1,
        retained_jobs: 0,
        sessions: 0,
        max_sessions: 64,
        priority_levels: 4,
        default_max_attempts: 3,
        heartbeat_interval_ms: 5_000,
        heartbeat_timeout_ms: 15_000,
        reconnect_grace_ms: Some(3_000),
        recommended_poll_ms,
    };

    let none_val = serde_json::to_value(make_summary(None)).unwrap();
    assert!(
        !none_val
            .as_object()
            .unwrap()
            .contains_key("recommended_poll_ms")
    );

    let some_val = serde_json::to_value(make_summary(Some(10_000))).unwrap();
    assert_eq!(some_val["recommended_poll_ms"], json!(10_000));
}

#[cfg(feature = "embed-console")]
#[tokio::test]
async fn embedded_console_serves_ui_and_assets_while_preserving_auth_and_api_404s() {
    let runtime = test_runtime().await;
    let auth = AuthPolicy::new(vec!["op-token".into()], vec!["wk-token".into()]);
    let c = spawn_console_auth(runtime, auth).await;

    // Public UI entry points serve index.html without requiring an auth token.
    for path in ["/", "/jobs", "/explore"] {
        let resp = c.send(Method::GET, path, None).await;
        assert_eq!(resp.status().as_u16(), 200, "GET {path}");
        assert_eq!(
            resp.headers()["content-type"],
            "text/html; charset=utf-8",
            "GET {path}"
        );
        assert_eq!(resp.headers()["cache-control"], "no-cache");
        assert_eq!(resp.headers()["x-content-type-options"], "nosniff");
        let html = resp.text().await.unwrap();
        assert!(html.contains("<div id=\"root\">"), "GET {path}: {html}");
    }

    // Embedded DuckDB-WASM .wasm.bin asset must NOT carry Content-Encoding: gzip.
    let wasm_asset = super::embedded_ui::EMBEDDED_CONSOLE_ASSETS
        .iter()
        .find(|asset| asset.path.ends_with(".wasm.bin"))
        .expect("embedded .wasm.bin asset");
    let wasm_resp = c.send(Method::GET, wasm_asset.path, None).await;
    assert_eq!(wasm_resp.status().as_u16(), 200);
    assert_eq!(
        wasm_resp.headers()["content-type"],
        "application/octet-stream"
    );
    assert_eq!(
        wasm_resp.headers()["cache-control"],
        "public, max-age=31536000, immutable"
    );
    assert!(
        wasm_resp
            .headers()
            .get(reqwest::header::CONTENT_ENCODING)
            .is_none(),
        ".wasm.bin must not send Content-Encoding: gzip"
    );

    // Control-plane API remains protected and unknown /api/* paths return 404 (not HTML).
    assert_eq!(c.status(Method::GET, "/api/overview", None).await, 401);
    assert_eq!(
        c.status(Method::GET, "/api/overview", Some("op-token"))
            .await,
        200
    );
    assert_eq!(
        c.status(Method::GET, "/api/unknown", Some("op-token"))
            .await,
        404
    );
    // Trailing slashes on reserved control-plane endpoints return 404 (not SPA index.html).
    for reserved in ["/metrics/", "/healthz/", "/readyz/"] {
        assert_eq!(
            c.status(Method::GET, reserved, Some("op-token")).await,
            404,
            "GET {reserved}"
        );
    }
}

#[tokio::test]
async fn console_info_worker_drain_tenant_overview_redaction_and_metrics_work() {
    let runtime = test_runtime().await;
    let mut echo_spec = spec("echo.v1", Durability::Ephemeral);
    echo_spec.policy.max_attempts = Some(1);
    let auth = AuthPolicy::new(vec!["op-tok".into()], Vec::new()).with_scoped_tokens([
        ScopedToken {
            token: "c-alpha".into(),
            role: Role::Client,
            namespace: "alpha".into(),
            subject: "alice".into(),
            forced_pool: None,
        },
        ScopedToken {
            token: "w-alpha".into(),
            role: Role::Worker,
            namespace: "alpha".into(),
            subject: "w-a".into(),
            forced_pool: None,
        },
        ScopedToken {
            token: "w-beta".into(),
            role: Role::Worker,
            namespace: "beta".into(),
            subject: "w-b".into(),
            forced_pool: None,
        },
    ]);

    // Generate 1 cancelled job and >100 interfaces in queued jobs to test metrics cardinality cap + lifecycle counters.
    let cancel_id = submit(&runtime, Some("alpha"), echo_spec).await;
    runtime
        .cancel_in("alpha", &cancel_id, "test cancel".into())
        .await
        .unwrap();
    for i in 0..105 {
        submit(
            &runtime,
            Some("alpha"),
            spec(&format!("cap.iface.{i:03}"), Durability::Ephemeral),
        )
        .await;
    }

    let c = ConsoleClient::spawn(
        runtime.clone(),
        auth.clone(),
        ControlPlaneMetadata {
            grpc_enabled: false,
            grpc_listen: "10.0.0.1:50052".into(),
            grpc_tls_enabled: false,
            public_endpoint: Some("https://relay.example.com".into()),
            auth_portal_url: Some("https://relay.example.com/tokens".into()),
            ..ControlPlaneMetadata::default()
        },
    )
    .await;

    // Connect WebSocket workers directly to ConsoleClient's mounted /ws/v2/worker/session in alpha & beta.
    let ws_ep = c.base.replacen("http://", "ws://", 1);
    let mut wa = WorkerSession::connect_with_namespace(
        &ws_ep,
        Some("w-alpha"),
        None,
        v2::Hello {
            worker_id: "wa-1".into(),
            interfaces: vec!["echo.v1".into()],
            max_concurrency: 2,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let wa_session_id = match wa.messages.message().await.unwrap().unwrap().msg {
        Some(v2::server_message::Msg::Welcome(w)) => w.session_id,
        other => panic!("expected welcome for wa, got {other:?}"),
    };
    let mut wb = WorkerSession::connect_with_namespace(
        &ws_ep,
        Some("w-beta"),
        None,
        v2::Hello {
            worker_id: "wb-1".into(),
            interfaces: vec!["echo.v1".into()],
            max_concurrency: 2,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let wb_session_id = match wb.messages.message().await.unwrap().unwrap().msg {
        Some(v2::server_message::Msg::Welcome(w)) => w.session_id,
        other => panic!("expected welcome for wb, got {other:?}"),
    };

    // /api/info is unauthenticated and returns auth_portal_url + grpc_enabled.
    let info = c.json(Method::GET, "/api/info", None).await;
    assert_eq!(info["auth_enabled"], true);
    assert_eq!(info["grpc_enabled"], false);
    assert_eq!(info["auth_portal_url"], "https://relay.example.com/tokens");
    assert_eq!(info["public_endpoint"], "https://relay.example.com");

    // Tenant overview redacts internal topology/max_sessions while keeping public fields.
    let tenant_ov = c.json(Method::GET, "/api/overview", Some("c-alpha")).await;
    assert_eq!(tenant_ov["control_plane"]["grpc_listen"], "");
    assert_eq!(tenant_ov["control_plane"]["console_listen"], "");
    assert_eq!(tenant_ov["control_plane"]["max_sessions"], 0);
    assert_eq!(tenant_ov["control_plane"]["grpc_enabled"], false);
    assert_eq!(
        tenant_ov["control_plane"]["auth_portal_url"],
        "https://relay.example.com/tokens"
    );

    // Operator overview retains full internal listeners.
    let op_ov = c.json(Method::GET, "/api/overview", Some("op-tok")).await;
    assert_eq!(op_ov["control_plane"]["grpc_listen"], "10.0.0.1:50052");
    assert!(
        !op_ov["control_plane"]["console_listen"]
            .as_str()
            .unwrap()
            .is_empty()
    );

    // Cross-tenant drain returns 404; own-namespace drain returns 200; operator drains any.
    assert_eq!(
        c.status(
            Method::POST,
            &format!("/api/workers/{wb_session_id}/drain"),
            Some("c-alpha"),
        )
        .await,
        404
    );
    let drained = c
        .json(
            Method::POST,
            &format!("/api/workers/{wa_session_id}/drain"),
            Some("c-alpha"),
        )
        .await;
    assert_eq!(drained["draining"], true);
    assert_eq!(
        c.status(
            Method::POST,
            &format!("/api/workers/{wb_session_id}/drain"),
            Some("op-tok"),
        )
        .await,
        200
    );

    // Trigger an auth rejection and inspect /metrics.
    assert_eq!(c.status(Method::GET, "/api/overview", None).await, 401);
    let prom = c.text("/metrics", Some("op-tok")).await;
    assert!(prom.contains("anyserve_jobs_submitted_total 106"), "{prom}");
    assert!(
        prom.contains("anyserve_jobs_completed_total{state=\"cancelled\"} 1"),
        "{prom}"
    );
    assert!(prom.contains("anyserve_attempts_started_total "), "{prom}");
    assert!(prom.contains("anyserve_auth_rejections_total 1"), "{prom}");
    assert!(
        prom.contains("anyserve_interface_jobs{interface=\"_other\",state=\"queued\"}"),
        "{prom}"
    );
    let iface_series = prom
        .lines()
        .filter(|l| l.starts_with("anyserve_interface_free_slots{"))
        .count();
    assert_eq!(iface_series, 101, "expected 100 explicit + 1 _other series");
}

fn assert_valid_prometheus_grouping(body: &str) {
    let mut seen_families: BTreeSet<String> = BTreeSet::new();
    let mut active_family: Option<String> = None;
    let mut active_has_help = false;
    let mut active_has_type = false;
    let mut active_samples = 0usize;

    let close_family = |family: Option<String>, has_help: bool, has_type: bool, samples: usize| {
        if let Some(name) = family {
            assert!(has_help, "metric family {name} missing # HELP");
            assert!(has_type, "metric family {name} missing # TYPE");
            assert!(samples > 0, "metric family {name} emitted no samples");
        }
    };

    for raw_line in body.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let name = rest.split_whitespace().next().unwrap().to_owned();
            if active_family.as_deref() != Some(name.as_str()) {
                close_family(
                    active_family.take(),
                    active_has_help,
                    active_has_type,
                    active_samples,
                );
                assert!(
                    seen_families.insert(name.clone()),
                    "metric family {name} appeared non-contiguously:\n{body}"
                );
                active_family = Some(name);
                active_has_help = true;
                active_has_type = false;
                active_samples = 0;
            } else {
                assert!(
                    !active_has_help && active_samples == 0,
                    "duplicate/misplaced # HELP for {name}"
                );
                active_has_help = true;
            }
        } else if let Some(rest) = line.strip_prefix("# TYPE ") {
            let name = rest.split_whitespace().next().unwrap().to_owned();
            assert_eq!(
                active_family.as_deref(),
                Some(name.as_str()),
                "# TYPE {name} does not match active family {active_family:?}:\n{body}"
            );
            assert!(
                !active_has_type && active_samples == 0,
                "duplicate/misplaced # TYPE for {name}"
            );
            active_has_type = true;
        } else if !line.starts_with('#') {
            let name = line
                .split(['{', ' '])
                .next()
                .expect("sample metric name")
                .to_owned();
            assert_eq!(
                active_family.as_deref(),
                Some(name.as_str()),
                "sample {line} interleaved with family {active_family:?}:\n{body}"
            );
            assert!(
                active_has_help && active_has_type,
                "sample {line} preceded # HELP/# TYPE"
            );
            active_samples += 1;
        }
    }
    close_family(
        active_family,
        active_has_help,
        active_has_type,
        active_samples,
    );
}

#[tokio::test]
async fn metrics_output_is_strictly_contiguous_avoids_other_collision_and_exposes_revocation_health()
 {
    let path = temporary_path("metrics-compliance.sqlite");
    let cfg = RuntimeConfig {
        journal: Some(JournalConfig::new(&path)),
        ..Default::default()
    };
    let runtime = Runtime::start(cfg).await.unwrap();
    let auth = AuthPolicy::new(vec!["op-tok".into()], Vec::new());
    let sync_ok = Arc::new(AtomicBool::new(false));
    let c = ConsoleClient::spawn(
        runtime.clone(),
        auth.clone(),
        ControlPlaneMetadata {
            grpc_enabled: false,
            grpc_listen: "127.0.0.1:50052".into(),
            revocation_sync_ok: Some(Arc::clone(&sync_ok)),
            ..ControlPlaneMetadata::default()
        },
    )
    .await;

    // Empty runtime: no orphan interface/pool headers, sync_ok=0, no last_sync_age yet.
    let empty_prom = c.text("/metrics", Some("op-tok")).await;
    assert_valid_prometheus_grouping(&empty_prom);
    assert!(
        !empty_prom.contains("anyserve_interface_jobs"),
        "{empty_prom}"
    );
    assert!(
        empty_prom.contains("anyserve_auth_revocation_sync_ok 0\n"),
        "{empty_prom}"
    );
    assert!(
        !empty_prom.contains("anyserve_auth_revocation_last_sync_age_seconds"),
        "{empty_prom}"
    );

    // Mark revocation synced and verify sync_ok=1 + last_sync_age_seconds.
    auth.mark_revocation_synced();
    sync_ok.store(true, Ordering::Relaxed);

    // Submit >100 interfaces including a literal "_other" interface to verify zero duplicate "_other" series.
    submit(&runtime, None, spec("_other", Durability::Ephemeral)).await;
    for i in 0..102 {
        submit(
            &runtime,
            None,
            spec(&format!("m.iface.{i:03}"), Durability::Ephemeral),
        )
        .await;
    }
    let full_prom = c.text("/metrics", Some("op-tok")).await;
    assert_valid_prometheus_grouping(&full_prom);
    assert!(
        full_prom.contains("anyserve_auth_revocation_sync_ok 1\n"),
        "{full_prom}"
    );
    assert!(
        full_prom.contains("anyserve_auth_revocation_last_sync_age_seconds "),
        "{full_prom}"
    );
    let other_free_slot_lines = full_prom
        .lines()
        .filter(|l| l.starts_with("anyserve_interface_free_slots{interface=\"_other\"} "))
        .count();
    assert_eq!(other_free_slot_lines, 1, "{full_prom}");

    drop(c);
    runtime.shutdown().await;
    cleanup_sqlite(&path);
}

#[tokio::test]
async fn tenant_overview_redacts_policy_and_journal_error_and_operator_namespace_all_works() {
    let path = temporary_path("tenant-redaction.sqlite");
    let mut journal_cfg = JournalConfig::new(&path);
    journal_cfg.max_bytes = Some(65_536);
    let cfg = RuntimeConfig {
        journal: Some(journal_cfg),
        interfaces: BTreeMap::from([(
            "secret.iface.v1".into(),
            InterfacePolicy {
                max_queue: Some(42),
                ..Default::default()
            },
        )]),
        ..Default::default()
    };
    let runtime = Runtime::start(cfg).await.unwrap();

    // Trigger SQLite max_bytes degradation so health.journal.message becomes Some(...).
    let mut oversized = spec("secret.iface.v1", Durability::Durable);
    oversized.inputs = vec![Object::inline(vec![b'x'; 256 * 1024])];
    let _ = runtime
        .submit(SubmitRequest {
            namespace: Some("alpha".into()),
            spec: oversized,
            ..Default::default()
        })
        .await;

    // Submit ephemeral jobs in two distinct namespaces (ephemeral stays writable while journal is degraded).
    submit(
        &runtime,
        Some("alpha"),
        spec("secret.iface.v1", Durability::Ephemeral),
    )
    .await;
    submit(
        &runtime,
        Some("beta"),
        spec("secret.iface.v1", Durability::Ephemeral),
    )
    .await;

    let auth =
        AuthPolicy::new(vec!["op-tok".into()], Vec::new()).with_scoped_tokens([ScopedToken {
            token: "tenant-alpha".into(),
            role: Role::Client,
            namespace: "alpha".into(),
            subject: "alice".into(),
            forced_pool: None,
        }]);
    let c = spawn_console_auth(runtime.clone(), auth.clone()).await;

    // Operator sees interface policy AND raw journal error message.
    let op_ov = c.json(Method::GET, "/api/overview", Some("op-tok")).await;
    assert_eq!(op_ov["health"]["journal"]["status"], "unavailable");
    assert!(
        op_ov["health"]["journal"]["message"].is_string(),
        "operator should see journal diagnostic: {op_ov}"
    );
    let op_iface = op_ov["interfaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["name"] == "secret.iface.v1")
        .unwrap();
    assert_eq!(op_iface["policy"]["max_queue"], 42);

    // Tenant sees neither interface policy nor raw journal error message.
    let t_ov = c
        .json(Method::GET, "/api/overview", Some("tenant-alpha"))
        .await;
    assert_eq!(t_ov["health"]["journal"]["status"], "unavailable");
    assert!(
        t_ov["health"]["journal"]["message"].is_null(),
        "tenant must not see raw journal message: {t_ov}"
    );
    let t_iface = t_ov["interfaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["name"] == "secret.iface.v1")
        .unwrap();
    assert!(
        t_iface["policy"].is_null(),
        "tenant must not see interface policy: {t_iface}"
    );

    // Operator GET /api/jobs?namespace=all returns jobs across ALL namespaces.
    let op_all = c
        .json(Method::GET, "/api/jobs?namespace=all", Some("op-tok"))
        .await;
    assert_eq!(op_all["total"], 2, "{op_all}");

    // Cross-namespace 403 rejection increments anyserve_auth_rejections_total.
    let before = auth.auth_rejections_total();
    assert_eq!(
        c.status(
            Method::GET,
            "/api/jobs?namespace=beta",
            Some("tenant-alpha")
        )
        .await,
        403
    );
    assert_eq!(auth.auth_rejections_total(), before + 1);

    drop(c);
    runtime.shutdown().await;
    cleanup_sqlite(&path);
}

#[tokio::test]
async fn drain_worker_enforces_auth_notifies_connected_and_preserves_drain_across_reconnect() {
    let cfg = RuntimeConfig {
        reconnect_grace: Some(Duration::from_secs(30)),
        ..Default::default()
    };
    let runtime = Runtime::start(cfg).await.unwrap();
    let auth =
        AuthPolicy::new(vec!["op-tok".into()], vec!["op-worker".into()]).with_scoped_tokens([
            ScopedToken {
                token: "c-alpha".into(),
                role: Role::Client,
                namespace: "alpha".into(),
                subject: "alice".into(),
                forced_pool: None,
            },
            ScopedToken {
                token: "w-alpha".into(),
                role: Role::Worker,
                namespace: "alpha".into(),
                subject: "w-a".into(),
                forced_pool: None,
            },
            ScopedToken {
                token: "w-beta".into(),
                role: Role::Worker,
                namespace: "beta".into(),
                subject: "w-b".into(),
                forced_pool: None,
            },
        ]);
    let c = spawn_console_auth(runtime.clone(), auth).await;
    let ws_ep = c.base.replacen("http://", "ws://", 1);

    // Unknown session -> 404; worker token -> 403.
    assert_eq!(
        c.status(
            Method::POST,
            "/api/workers/no-such-session/drain",
            Some("op-tok")
        )
        .await,
        404
    );
    assert_eq!(
        c.status(
            Method::POST,
            "/api/workers/no-such-session/drain",
            Some("w-alpha")
        )
        .await,
        403
    );

    // 1. Connected worker receives ServerMessage::Drain immediately on POST /drain.
    let mut w_conn = WorkerSession::connect_with_namespace(
        &ws_ep,
        Some("w-alpha"),
        None,
        v2::Hello {
            worker_id: "w-live".into(),
            interfaces: vec!["demo.drain.v1".into()],
            max_concurrency: 1,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let live_sid = match w_conn.messages.message().await.unwrap().unwrap().msg {
        Some(v2::server_message::Msg::Welcome(w)) => w.session_id,
        other => panic!("expected Welcome, got {other:?}"),
    };
    assert_eq!(
        c.status(
            Method::POST,
            &format!("/api/workers/{live_sid}/drain"),
            Some("c-alpha"),
        )
        .await,
        200
    );
    let drain_msg = tokio::time::timeout(Duration::from_secs(2), w_conn.messages.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .msg;
    assert!(
        matches!(drain_msg, Some(v2::server_message::Msg::Drain(_))),
        "expected Drain frame, got {drain_msg:?}"
    );

    // 2. Disconnected reconnect-grace worker preserves draining=true and receives Drain on reconnect.
    let mut w_beta = WorkerSession::connect_with_namespace(
        &ws_ep,
        Some("w-beta"),
        None,
        v2::Hello {
            worker_id: "w-reconn".into(),
            interfaces: vec!["demo.drain.v1".into()],
            max_concurrency: 1,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let beta_sid = match w_beta.messages.message().await.unwrap().unwrap().msg {
        Some(v2::server_message::Msg::Welcome(w)) => w.session_id,
        other => panic!("expected Welcome, got {other:?}"),
    };
    send_msg(
        &mut w_beta,
        v2::worker_message::Msg::Credit(v2::Credit { free_slots: 1 }),
    )
    .await;
    submit(
        &runtime,
        Some("beta"),
        spec("demo.drain.v1", Durability::Ephemeral),
    )
    .await;
    accept_assign(&mut w_beta).await;
    wait_until(|| {
        runtime
            .list_workers()
            .iter()
            .any(|w| w.session_id == beta_sid && w.active_leases == 1)
    })
    .await;
    drop(w_beta);
    wait_until(|| {
        runtime
            .list_workers()
            .iter()
            .any(|w| w.session_id == beta_sid && !w.connected)
    })
    .await;

    // Cross-tenant drain returns 404; operator drain succeeds while disconnected.
    assert_eq!(
        c.status(
            Method::POST,
            &format!("/api/workers/{beta_sid}/drain"),
            Some("c-alpha"),
        )
        .await,
        404
    );
    assert_eq!(
        c.status(
            Method::POST,
            &format!("/api/workers/{beta_sid}/drain"),
            Some("op-tok"),
        )
        .await,
        200
    );

    // Reconnect with the same session_id: server must preserve draining and send Drain right after Welcome.
    let mut w_reconn = WorkerSession::connect_with_namespace(
        &ws_ep,
        Some("w-beta"),
        None,
        v2::Hello {
            worker_id: "w-reconn".into(),
            resume_session_id: beta_sid.clone(),
            interfaces: vec!["demo.drain.v1".into()],
            max_concurrency: 1,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let first = w_reconn.messages.message().await.unwrap().unwrap().msg;
    assert!(matches!(first, Some(v2::server_message::Msg::Welcome(_))));
    let second = tokio::time::timeout(Duration::from_secs(2), w_reconn.messages.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .msg;
    assert!(
        matches!(second, Some(v2::server_message::Msg::Drain(_))),
        "reconnected drained worker should receive Drain after Welcome, got {second:?}"
    );
    assert!(
        runtime
            .list_workers()
            .iter()
            .any(|w| w.session_id == beta_sid && w.connected && w.draining)
    );

    drop(w_conn);
    drop(w_reconn);
    drop(c);
    runtime.shutdown().await;
}

#[tokio::test]
async fn settings_api_enforces_operator_auth_updates_live_persists_and_resets() {
    let dir = temporary_path("console-settings");
    let settings_path = dir.join("runtime-settings.json");
    let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
    let auth = AuthPolicy::new(["op-tok".into()], ["worker-tok".into()]).with_scoped_tokens([
        ScopedToken {
            token: "tenant-tok".into(),
            role: Role::Client,
            namespace: "gh-42".into(),
            subject: "alice".into(),
            forced_pool: None,
        },
    ]);
    let c = ConsoleClient::spawn(
        runtime.clone(),
        auth,
        ControlPlaneMetadata {
            grpc_enabled: true,
            grpc_listen: "127.0.0.1:50052".into(),
            settings_path: Some(settings_path.clone()),
            ..ControlPlaneMetadata::default()
        },
    )
    .await;

    // 1. Strict operator-only auth boundary (matches /metrics).
    assert_eq!(c.status(Method::GET, "/api/settings", None).await, 401);
    assert_eq!(
        c.status(Method::GET, "/api/settings", Some("tenant-tok"))
            .await,
        403
    );
    assert_eq!(
        c.status(Method::GET, "/api/settings", Some("worker-tok"))
            .await,
        403
    );
    assert_eq!(
        c.status(Method::POST, "/api/settings/reset", Some("tenant-tok"))
            .await,
        403
    );

    // 2. Operator reads defaults.
    let initial = c.json(Method::GET, "/api/settings", Some("op-tok")).await;
    assert_eq!(initial["editable"], true);
    assert_eq!(initial["persisted"], true);
    assert_eq!(initial["modified"], false);
    assert_eq!(initial["settings"]["default_max_attempts"], 3);

    // 3. Invalid update is rejected with 400 and leaves live settings untouched.
    let mut bad = initial["settings"].clone();
    bad["heartbeat_timeout_ms"] = json!(1000);
    bad["heartbeat_interval_ms"] = json!(5000);
    let bad_resp = c
        .http
        .put(format!("{}/api/settings", c.base))
        .bearer_auth("op-tok")
        .json(&bad)
        .send()
        .await
        .unwrap();
    assert_eq!(bad_resp.status().as_u16(), 400);

    // 4. Valid live update updates Runtime immediately, reflects in /api/overview, and persists to disk.
    let mut updated = initial["settings"].clone();
    updated["default_max_attempts"] = json!(5);
    updated["max_terminal_jobs"] = json!(250);
    updated["terminal_retention_secs"] = json!(86400);
    updated["reconnect_grace_ms"] = json!(2500);
    updated["interfaces"] = json!({
        "demo.fast.v1": {
            "max_queue": 64,
            "queue_timeout_ms": 5000,
            "max_in_flight_per_key": 2,
            "pool_tiers": [
                { "pool": "browser", "spillover_after_ms": 0, "reconnect_grace_ms": 1000 },
                { "pool": "", "spillover_after_ms": 500, "reconnect_grace_ms": null }
            ]
        }
    });
    let put_resp = c
        .http
        .put(format!("{}/api/settings", c.base))
        .bearer_auth("op-tok")
        .json(&updated)
        .send()
        .await
        .unwrap();
    assert_eq!(put_resp.status().as_u16(), 200);
    let body: Value = put_resp.json().await.unwrap();
    assert_eq!(body["modified"], true);
    assert_eq!(body["settings"]["default_max_attempts"], 5);
    assert_eq!(body["settings"]["max_terminal_jobs"], 250);
    assert!(
        body["server_toml"]
            .as_str()
            .unwrap()
            .contains("max_attempts = 5")
    );
    assert!(
        body["server_toml"]
            .as_str()
            .unwrap()
            .contains("demo.fast.v1")
    );

    // /api/overview immediately reflects the live settings!
    let overview = c.json(Method::GET, "/api/overview", Some("op-tok")).await;
    assert_eq!(overview["control_plane"]["default_max_attempts"], 5);
    assert_eq!(overview["control_plane"]["reconnect_grace_ms"], 2500);
    assert!(
        overview["interfaces"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["name"] == "demo.fast.v1")
    );

    // Persisted file loads cleanly back into LiveRuntimeSettings.
    assert!(settings_path.exists());
    let reloaded = super::settings::SettingsStore::load_file(&settings_path)
        .unwrap()
        .expect("saved settings");
    assert_eq!(reloaded.default_max_attempts, 5);
    assert_eq!(reloaded.max_terminal_jobs, 250);
    assert!(reloaded.interfaces.contains_key("demo.fast.v1"));

    // 5. Reset restores startup baseline and removes override file.
    let reset = c
        .json(Method::POST, "/api/settings/reset", Some("op-tok"))
        .await;
    assert_eq!(reset["modified"], false);
    assert_eq!(reset["settings"]["default_max_attempts"], 3);
    assert!(!settings_path.exists());

    drop(c);
    runtime.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn worker_registry_retains_offline_workers_exposes_interface_status_and_forgets() {
    let auth = AuthPolicy::new(["op-tok".into()], ["wk-tok".into()]).with_scoped_tokens([
        ScopedToken {
            token: "alice-cli".into(),
            role: Role::Client,
            namespace: "alice".into(),
            subject: "alice".into(),
            forced_pool: None,
        },
        ScopedToken {
            token: "bob-cli".into(),
            role: Role::Client,
            namespace: "bob".into(),
            subject: "bob".into(),
            forced_pool: None,
        },
        ScopedToken {
            token: "alice-wk".into(),
            role: Role::Worker,
            namespace: "alice".into(),
            subject: "alice-w".into(),
            forced_pool: None,
        },
    ]);
    let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
    let c = spawn_console_auth(runtime.clone(), auth).await;
    let ws_ep = c.base.replacen("http://", "ws://", 1);

    // 1. Register an alice worker, execute a job, then disconnect idle.
    let mut worker = WorkerSession::connect_with_namespace(
        &ws_ep,
        Some("alice-wk"),
        None,
        v2::Hello {
            worker_id: "jetson-alice-01".into(),
            pool: "orin".into(),
            interfaces: vec!["vision.detect.v1".into()],
            max_concurrency: 2,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let Some(v2::server_message::Msg::Welcome(w)) =
        worker.messages.message().await.unwrap().unwrap().msg
    else {
        panic!("missing Welcome");
    };
    let limits = w.limits.unwrap();
    let hb = Duration::from_millis(u64::from(w.heartbeat_timeout_ms));
    send_msg(
        &mut worker,
        v2::worker_message::Msg::Credit(v2::Credit { free_slots: 2 }),
    )
    .await;

    let job_id = submit(
        &runtime,
        Some("alice"),
        spec("vision.detect.v1", Durability::Ephemeral),
    )
    .await;
    let assign = accept_assign(&mut worker).await;
    Attempt::open(&mut worker.data, &assign, &limits, hb)
        .await
        .unwrap()
        .finish(&[], v2::finish::Outcome::Succeeded(v2::Succeeded {}))
        .await
        .unwrap();
    wait_until(|| {
        runtime
            .list_workers()
            .iter()
            .any(|w| w.worker_id == "jetson-alice-01" && w.active_leases == 0)
    })
    .await;

    // Cannot forget while online -> 409 Conflict.
    assert_eq!(
        c.status(
            Method::POST,
            "/api/workers/jetson-alice-01/forget?namespace=alice",
            Some("op-tok"),
        )
        .await,
        409
    );

    // Drop worker -> goes offline cleanly and stays registered.
    drop(worker);
    wait_until(|| {
        runtime
            .list_workers()
            .iter()
            .any(|w| w.worker_id == "jetson-alice-01" && w.offline_since_ms.is_some())
    })
    .await;

    let workers_res = c.json(Method::GET, "/api/workers", Some("alice-cli")).await;
    assert_eq!(workers_res["total"], 0);
    assert_eq!(workers_res["offline"], 1);
    assert_eq!(workers_res["disconnected"], 0);
    let w = &workers_res["workers"][0];
    assert_eq!(w["worker_id"], "jetson-alice-01");
    assert_eq!(w["state"], "offline");
    assert_eq!(w["connected"], false);
    assert_eq!(w["offline_reason"], "disconnected");
    assert!(w["offline_since_ms"].as_u64().is_some());

    // Overview shows interface with sessions=0, offline_workers=1, last_seen_at_ms set.
    let ov = c
        .json(Method::GET, "/api/overview", Some("alice-cli"))
        .await;
    assert_eq!(ov["workers"]["total"], 0);
    assert_eq!(ov["workers"]["offline"], 1);
    let iface = ov["interfaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["name"] == "vision.detect.v1")
        .expect("interface present");
    assert_eq!(iface["sessions"], 0);
    assert_eq!(iface["offline_workers"], 1);
    assert!(iface["last_seen_at_ms"].as_u64().is_some());

    let metrics_before = c.text("/metrics", Some("op-tok")).await;
    assert!(
        metrics_before.contains("anyserve_offline_workers 1\n"),
        "expected anyserve_offline_workers 1, got:\n{metrics_before}"
    );

    // Job detail still resolves latest_worker to the offline record!
    let detail = c
        .json(
            Method::GET,
            &format!("/api/jobs/{job_id}?namespace=alice"),
            Some("alice-cli"),
        )
        .await;
    assert_eq!(detail["latest_worker"]["worker_id"], "jetson-alice-01");
    assert_eq!(detail["latest_worker"]["state"], "offline");

    // Cross-namespace forget is forbidden (403).
    assert_eq!(
        c.status(
            Method::POST,
            "/api/workers/jetson-alice-01/forget?namespace=alice",
            Some("bob-cli"),
        )
        .await,
        403
    );

    // Alice can forget her own offline worker (200); repeating returns 404.
    let forgotten = c
        .json(
            Method::POST,
            "/api/workers/jetson-alice-01/forget",
            Some("alice-cli"),
        )
        .await;
    assert_eq!(forgotten["forgotten"], true);
    assert_eq!(forgotten["namespace"], "alice");

    assert_eq!(
        c.status(
            Method::POST,
            "/api/workers/jetson-alice-01/forget",
            Some("alice-cli"),
        )
        .await,
        404
    );

    let after = c.json(Method::GET, "/api/workers", Some("alice-cli")).await;
    assert_eq!(after["offline"], 0);
    assert!(after["workers"].as_array().unwrap().is_empty());

    let metrics_after = c.text("/metrics", Some("op-tok")).await;
    assert!(metrics_after.contains("anyserve_offline_workers 0\n"));

    drop(c);
    runtime.shutdown().await;
}

#[tokio::test]
async fn console_routes_multi_shard_state_and_tracks_replaced_shard_zero() {
    let rt0 = test_runtime().await;
    let rt1 = test_runtime().await;
    let router_obj =
        anyserve_core::router::RuntimeRouter::new(vec![rt0.clone(), rt1.clone()], 2).unwrap();
    let shard1_ns = (0..100)
        .map(|i| format!("tenant-{i}"))
        .find(|ns| anyserve_core::sharding::shard_of(ns, 2) == 1)
        .unwrap();

    let auth = AuthPolicy::new(["op-cli".into()], ["op-wrk".into()]).with_scoped_tokens([
        ScopedToken {
            token: "s1-cli".into(),
            role: Role::Client,
            namespace: shard1_ns.clone(),
            subject: "s1".into(),
            forced_pool: None,
        },
        ScopedToken {
            token: "s1-wrk".into(),
            role: Role::Worker,
            namespace: shard1_ns.clone(),
            subject: "s1".into(),
            forced_pool: None,
        },
    ]);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = AppState {
        router: router_obj.clone(),
        auth: Arc::new(auth),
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
            p2p_relay_enabled: false,
            p2p_relay_url: None,
        }),
        #[cfg(feature = "direct")]
        p2p_relay: None,
        settings: super::settings::SettingsStore::default(),
    };
    let handle = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let c = ConsoleClient {
        http: Client::new(),
        base: format!("http://{addr}"),
        handle,
    };

    let mut worker = WorkerSession::connect(
        &format!("ws://{addr}"),
        Some("s1-wrk"),
        v2::Hello {
            worker_id: "w-shard-1".into(),
            interfaces: vec!["demo.v1".into()],
            max_concurrency: 1,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let Some(v2::server_message::Msg::Welcome(welcome)) =
        worker.messages.message().await.unwrap().unwrap().msg
    else {
        panic!("missing Welcome");
    };
    let session_id = welcome.session_id;
    assert_eq!(rt0.list_workers().len(), 0);
    assert_eq!(rt1.list_workers().len(), 1);

    let workers = c.json(Method::GET, "/api/workers", Some("op-cli")).await;
    assert_eq!(workers["total"], 1);
    assert_eq!(workers["workers"][0]["worker_id"], "w-shard-1");

    let tenant_overview = c.json(Method::GET, "/api/overview", Some("s1-cli")).await;
    assert_eq!(tenant_overview["workers"]["total"], 1);

    let metrics_text = c.text("/metrics", Some("op-cli")).await;
    assert!(metrics_text.contains("anyserve_live_workers 1\n"));

    let drained = c
        .json(
            Method::POST,
            &format!("/api/workers/{session_id}/drain"),
            Some("op-cli"),
        )
        .await;
    assert_eq!(drained["draining"], true);
    drop(worker);
    wait_until(|| rt1.list_workers().iter().all(|w| !w.connected)).await;

    let forgotten = c
        .json(
            Method::POST,
            &format!("/api/workers/w-shard-1/forget?namespace={shard1_ns}"),
            Some("op-cli"),
        )
        .await;
    assert_eq!(forgotten["forgotten"], true);

    let rt0_new = test_runtime().await;
    let mut updated_live = rt0_new.live_settings();
    updated_live.default_max_attempts = 9;
    rt0_new.update_live_settings(updated_live).unwrap();
    router_obj.replace_shard(0, rt0_new.clone()).unwrap();
    rt0.shutdown().await;

    let settings = c.json(Method::GET, "/api/settings", Some("op-cli")).await;
    assert_eq!(settings["settings"]["default_max_attempts"], 9);

    drop(c);
    router_obj.shutdown().await;
}

#[tokio::test]
async fn public_demo_namespace_is_strictly_read_only_and_isolated() {
    let runtime = test_runtime().await;
    let demo_job_id = submit(
        &runtime,
        Some("demo-live"),
        spec("llm.vllm.chat.v1", Durability::Ephemeral),
    )
    .await;
    let private_job_id = submit(
        &runtime,
        Some("gh-alice"),
        spec("private.v1", Durability::Ephemeral),
    )
    .await;

    let auth = AuthPolicy::new(["op-tok".to_string()], ["w-op".to_string()]).with_scoped_tokens([
        ScopedToken {
            token: "c-alice".into(),
            role: Role::Client,
            namespace: "gh-alice".into(),
            subject: "gh:alice".into(),
            forced_pool: None,
        },
        ScopedToken {
            token: "w-demo".into(),
            role: Role::Worker,
            namespace: "demo-live".into(),
            subject: "demo:worker".into(),
            forced_pool: None,
        },
    ]);
    let c = ConsoleClient::spawn(
        runtime.clone(),
        auth,
        ControlPlaneMetadata {
            grpc_enabled: true,
            grpc_listen: "127.0.0.1:50052".into(),
            public_endpoint: Some("https://demo.example.com".into()),
            auth_portal_url: Some("https://demo.example.com/tokens".into()),
            public_demo_namespace: Some("demo-live".into()),
            ..ControlPlaneMetadata::default()
        },
    )
    .await;

    let info = c.json(Method::GET, "/api/info", None).await;
    assert_eq!(info["auth_enabled"], true);
    assert_eq!(info["public_demo_namespace"], "demo-live");

    let ov = c.json(Method::GET, "/api/overview", None).await;
    assert_eq!(ov["scope"]["namespace"], "demo-live");
    assert_eq!(ov["scope"]["is_operator"], false);
    assert_eq!(ov["scope"]["read_only"], true);
    assert_eq!(ov["queue"]["active"], 1);

    let jobs = c.json(Method::GET, "/api/jobs", None).await;
    let ids: Vec<&str> = jobs["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|j| j["job_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec![demo_job_id.as_str()]);

    assert_eq!(
        c.status(Method::GET, &format!("/api/jobs/{demo_job_id}"), None)
            .await,
        200
    );
    assert_eq!(
        c.status(Method::GET, &format!("/api/jobs/{private_job_id}"), None)
            .await,
        404
    );
    assert_eq!(
        c.status(Method::GET, "/api/jobs?namespace=gh-alice", None)
            .await,
        403
    );
    assert_eq!(c.status(Method::GET, "/api/workers", None).await, 200);
    assert_eq!(
        c.status(
            Method::GET,
            "/api/analytics/jobs?source=retained&from_ms=0&to_ms=1000",
            None
        )
        .await,
        200
    );
    assert_eq!(
        c.status(
            Method::GET,
            "/api/analytics/jobs?source=retained&from_ms=0&to_ms=1000&namespace=gh-alice",
            None
        )
        .await,
        403
    );

    // Every mutating, operator, or invalid-token request remains strictly 401.
    assert_eq!(
        c.status(
            Method::POST,
            &format!("/api/jobs/{demo_job_id}/cancel"),
            None
        )
        .await,
        401
    );
    assert_eq!(
        c.status(Method::POST, "/api/workers/s1/drain", None).await,
        401
    );
    assert_eq!(
        c.status(Method::POST, "/api/workers/w1/forget", None).await,
        401
    );
    assert_eq!(c.status(Method::GET, "/api/settings", None).await, 401);
    assert_eq!(
        c.status(Method::POST, "/api/settings/reset", None).await,
        401
    );
    assert_eq!(c.status(Method::GET, "/metrics", None).await, 401);
    assert_eq!(
        c.status(Method::GET, "/api/overview", Some("bad-token"))
            .await,
        401
    );

    // Authenticated tenant & operator scopes remain unaffected and not read_only.
    let alice_ov = c.json(Method::GET, "/api/overview", Some("c-alice")).await;
    assert_eq!(alice_ov["scope"]["namespace"], "gh-alice");
    assert!(alice_ov["scope"].get("read_only").is_none());

    drop(c);
    runtime.shutdown().await;
}

#[tokio::test]
async fn public_demo_caches_read_only_responses_and_sets_poll_cadence() {
    let runtime = test_runtime().await;
    submit(
        &runtime,
        Some("demo-live"),
        spec("llm.vllm.chat.v1", Durability::Ephemeral),
    )
    .await;

    let auth = AuthPolicy::new(["op-tok".to_string()], ["w-op".to_string()]).with_scoped_tokens([
        ScopedToken {
            token: "c-alice".into(),
            role: Role::Client,
            namespace: "gh-alice".into(),
            subject: "gh:alice".into(),
            forced_pool: None,
        },
    ]);
    let c = ConsoleClient::spawn(
        runtime.clone(),
        auth,
        ControlPlaneMetadata {
            grpc_enabled: true,
            grpc_listen: "127.0.0.1:50052".into(),
            public_endpoint: Some("https://demo.example.com".into()),
            auth_portal_url: Some("https://demo.example.com/tokens".into()),
            public_demo_namespace: Some("demo-live".into()),
            ..ControlPlaneMetadata::default()
        },
    )
    .await;

    let first_resp = c.send(Method::GET, "/api/overview", None).await;
    assert_eq!(first_resp.status().as_u16(), 200);
    assert_eq!(first_resp.headers()["cache-control"], "public, max-age=2");
    assert_eq!(first_resp.headers()["vary"], "Authorization, Origin");
    let first_body: Value = first_resp.json().await.unwrap();
    assert_eq!(first_body["control_plane"]["recommended_poll_ms"], 5_000);
    assert_eq!(first_body["queue"]["active"], 1);

    submit(
        &runtime,
        Some("demo-live"),
        spec("llm.vllm.chat.v1", Durability::Ephemeral),
    )
    .await;

    let cached_resp = c.send(Method::GET, "/api/overview", None).await;
    assert_eq!(cached_resp.status().as_u16(), 200);
    assert_eq!(cached_resp.headers()["cache-control"], "public, max-age=2");
    assert_eq!(cached_resp.headers()["vary"], "Authorization, Origin");
    assert!(cached_resp.headers().get("content-length").is_some());
    let cached_body: Value = cached_resp.json().await.unwrap();
    assert_eq!(cached_body["queue"]["active"], 1);
    assert_eq!(
        cached_body["refreshed_at_ms"],
        first_body["refreshed_at_ms"]
    );

    let forbidden = c
        .send(Method::GET, "/api/jobs?namespace=gh-alice", None)
        .await;
    assert_eq!(forbidden.status().as_u16(), 403);
    assert!(forbidden.headers().get("cache-control").is_none());

    let op_resp = c.send(Method::GET, "/api/overview", Some("op-tok")).await;
    assert_eq!(op_resp.status().as_u16(), 200);
    assert!(op_resp.headers().get("cache-control").is_none());
    let op_body: Value = op_resp.json().await.unwrap();
    assert!(
        op_body["control_plane"]
            .get("recommended_poll_ms")
            .is_none()
    );
    assert_eq!(op_body["queue"]["active"], 2);

    let alice_resp = c.send(Method::GET, "/api/overview", Some("c-alice")).await;
    assert_eq!(alice_resp.status().as_u16(), 200);
    assert!(alice_resp.headers().get("cache-control").is_none());
    let alice_body: Value = alice_resp.json().await.unwrap();
    assert!(
        alice_body["control_plane"]
            .get("recommended_poll_ms")
            .is_none()
    );
    assert_eq!(alice_body["queue"]["active"], 0);

    for i in 0..80 {
        let q_resp = c
            .send(Method::GET, &format!("/api/jobs?q=burst{i}"), None)
            .await;
        assert_eq!(q_resp.status().as_u16(), 200);
        let buster_resp = c.send(Method::GET, &format!("/api/jobs?_={i}"), None).await;
        assert_eq!(buster_resp.status().as_u16(), 200);
    }

    let post_flood = c.json(Method::GET, "/api/overview", None).await;
    assert_eq!(post_flood["refreshed_at_ms"], first_body["refreshed_at_ms"]);

    let empty_cors_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let empty_cors_addr = empty_cors_listener.local_addr().unwrap();
    let empty_cors_app = router(AppState {
        router: anyserve_core::router::RuntimeRouter::single(runtime.clone()),
        auth: Arc::new(AuthPolicy::new(
            ["op-tok".to_string()],
            ["w-op".to_string()],
        )),
        revocation_sync_ok: None,
        allowed_origins: Arc::new(BTreeSet::new()),
        mode: runtime_mode_summary(RuntimeMode::Memory),
        control_plane: Arc::new(ControlPlaneStatic {
            grpc_enabled: true,
            grpc_listen: "127.0.0.1:50052".into(),
            grpc_tls_enabled: false,
            console_listen: empty_cors_addr.to_string(),
            public_endpoint: None,
            auth_portal_url: None,
            public_demo_namespace: Some("demo-live".into()),
            p2p_relay_enabled: false,
            p2p_relay_url: None,
        }),
        #[cfg(feature = "direct")]
        p2p_relay: None,
        settings: super::settings::SettingsStore::new(None),
    });
    let empty_cors_task = tokio::spawn(async move {
        axum::serve(empty_cors_listener, empty_cors_app)
            .await
            .unwrap()
    });
    let empty_cors_resp = Client::new()
        .get(format!("http://{empty_cors_addr}/api/overview"))
        .send()
        .await
        .unwrap();
    assert_eq!(empty_cors_resp.status().as_u16(), 200);
    assert_eq!(
        empty_cors_resp.headers()["cache-control"],
        "public, max-age=2"
    );
    assert_eq!(empty_cors_resp.headers()["vary"], "Authorization");
    empty_cors_task.abort();

    drop(c);
    runtime.shutdown().await;
}

#[cfg(feature = "direct")]
#[tokio::test]
async fn embedded_p2p_relay_authenticates_forwards_and_reports_metrics() {
    use anyserve_client::direct::{DirectCancel, DirectConfig, DirectEndpoint, DirectPath};
    use anyserve_client::execution::DirectWorkerSession;
    use bytes::Bytes;
    use std::collections::HashMap;

    let runtime = test_runtime().await;
    let auth = Arc::new(AuthPolicy::new(
        vec!["cli-p2p-tok".into()],
        vec!["wrk-p2p-tok".into()],
    ));
    let relay = crate::p2p_relay::EmbeddedP2pRelay::new(Arc::clone(&auth), None, 64);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let relay_url = format!("http://{addr}/p2p");
    let ws_url = format!("ws://{addr}");
    let state = AppState {
        router: anyserve_core::router::RuntimeRouter::single(runtime.clone()),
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
    let handle = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let c = ConsoleClient {
        http: Client::new(),
        base: format!("http://{addr}"),
        handle,
    };

    // 1. Discovery & relay health/probe endpoints.
    let info = c.json(Method::GET, "/api/info", None).await;
    assert_eq!(info["p2p_relay_enabled"], true);
    assert_eq!(info["p2p_relay_url"], relay_url);

    let ping_resp = c.send(Method::GET, "/p2p/ping", None).await;
    assert_eq!(ping_resp.status().as_u16(), 200);
    assert_eq!(ping_resp.headers()["access-control-allow-origin"], "*");

    let gen204 = c
        .http
        .get(format!("{}/p2p/generate_204", c.base))
        .header("X-Iroh-Challenge", "probe_42")
        .send()
        .await
        .unwrap();
    assert_eq!(gen204.status().as_u16(), 204);
    assert_eq!(gen204.headers()["x-iroh-response"], "response probe_42");

    // 2. Unauthorized peer cannot register on the embedded relay (increments auth rejections).
    let rejections_before = auth.auth_rejections_total();
    let bad_ep = DirectEndpoint::bind(DirectConfig {
        relay_url: Some(relay_url.clone()),
        relay_auth_token: Some("wrong-token".into()),
        bind_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 0))),
        advertise_direct_addrs: false,
        ..DirectConfig::default()
    })
    .await
    .unwrap();
    wait_until(|| auth.auth_rejections_total() > rejections_before).await;
    bad_ep.close().await;

    // 3. Authorized direct worker + direct client connect via ws:// AND relay all P2P
    //    signaling/data through the embedded /p2p/ relay (`advertise_direct_addrs = false`).
    let worker_ep = DirectEndpoint::bind(DirectConfig {
        relay_url: Some(relay_url.clone()),
        relay_auth_token: Some("wrk-p2p-tok".into()),
        bind_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 0))),
        advertise_direct_addrs: false,
        threshold_bytes: 1024,
        ..DirectConfig::default()
    })
    .await
    .unwrap();
    let mut ws = DirectWorkerSession::connect(
        &ws_url,
        Some("wrk-p2p-tok"),
        v2::Hello {
            worker_id: "w-embedded-relay".into(),
            interfaces: vec!["p2p.relay.obj".into(), "p2p.relay.stream".into()],
            max_concurrency: 2,
            ..Default::default()
        },
        Arc::clone(&worker_ep),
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
                free_slots: 2,
            })),
        })
        .await
        .unwrap();

    let w_task = tokio::spawn(async move {
        for _ in 0..2 {
            let Some(Ok(v2::ServerMessage {
                msg: Some(v2::server_message::Msg::Assign(assign)),
            })) = ws.session.messages.message().await.transpose()
            else {
                break;
            };
            ws.session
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
            if assign.interface == "p2p.relay.obj" {
                let mut att = ws
                    .open_attempt(
                        &assign,
                        &limits,
                        Duration::from_secs(5),
                        &DirectCancel::new(),
                    )
                    .await
                    .unwrap();
                let data = match &att.inputs()[0].body {
                    Some(v2::object::Body::Inline(b)) => b.clone(),
                    other => panic!("expected resolved inline bytes, got {other:?}"),
                };
                att.finish_succeeded(vec![(data, HashMap::new())])
                    .await
                    .unwrap();
            } else {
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
                while let Some(chunk) = att.input_chunk().await.unwrap() {
                    att.frame(chunk.data, HashMap::new(), false).await.unwrap();
                }
                att.finish_succeeded(Vec::new()).await.unwrap();
            }
            ws.session
                .control
                .send(v2::WorkerMessage {
                    msg: Some(v2::worker_message::Msg::Credit(v2::Credit {
                        free_slots: 2,
                    })),
                })
                .await
                .unwrap();
        }
    });

    let mut client = ExecutionClient::connect_with_token(&ws_url, Some("cli-p2p-tok"))
        .await
        .unwrap()
        .with_direct(DirectConfig {
            relay_url: Some(relay_url.clone()),
            relay_auth_token: Some("cli-p2p-tok".into()),
            bind_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 0))),
            advertise_direct_addrs: false,
            threshold_bytes: 1024,
            ..DirectConfig::default()
        });

    // 3a. Large static object over embedded relay.
    let payload = Bytes::from(vec![0x5Au8; 64 * 1024]);
    let mut evs = client
        .invoke_direct(v2::JobSpec {
            demand: Some(v2::Demand {
                interface: "p2p.relay.obj".into(),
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
    let mut got_obj = None;
    while let Some(ev) = evs.message().await.unwrap() {
        if let Some(v2::execution_event::Event::Finished(fin)) = ev.event {
            assert_eq!(fin.state, v2::JobState::Succeeded as i32);
            got_obj = Some(fin.outputs);
            break;
        }
    }
    let outputs = got_obj.expect("expected Finished");
    assert!(matches!(&outputs[0].body, Some(v2::object::Body::Inline(b)) if b == &payload));

    // 3b. Full-duplex P2P stream over embedded relay.
    let mut stream_inv = client
        .invoke_stream_direct(v2::JobSpec {
            demand: Some(v2::Demand {
                interface: "p2p.relay.stream".into(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    stream_inv
        .send(Bytes::from_static(b"via-embedded-relay"))
        .await
        .unwrap();
    stream_inv.finish_input().await.unwrap();
    let mut stream_chunks = Vec::new();
    while let Some(ev) = stream_inv.message().await.unwrap() {
        match ev.event {
            Some(v2::execution_event::Event::Output(out)) => {
                stream_chunks.push(out.data);
            }
            Some(v2::execution_event::Event::Finished(fin)) => {
                assert_eq!(fin.state, v2::JobState::Succeeded as i32);
                break;
            }
            _ => {}
        }
    }
    assert_eq!(
        stream_chunks,
        vec![Bytes::from_static(b"via-embedded-relay")]
    );
    assert!(matches!(
        stream_inv.direct_path(),
        Some(DirectPath::Direct | DirectPath::Relay)
    ));

    // 4. Verify Prometheus /metrics includes valid P2P relay families and live accepts >= 2.
    let prom = c.text("/metrics", Some("cli-p2p-tok")).await;
    assert_valid_prometheus_grouping(&prom);
    assert!(prom.contains("anyserve_p2p_relay_clients "), "{prom}");
    assert!(prom.contains("anyserve_p2p_relay_accepts_total "), "{prom}");
    assert!(
        prom.contains("anyserve_p2p_relay_bytes_sent_total "),
        "{prom}"
    );
    let accepts: u64 = prom
        .lines()
        .find_map(|l| l.strip_prefix("anyserve_p2p_relay_accepts_total "))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0);
    assert!(
        accepts >= 2,
        "expected >= 2 relay accepts (client + worker), got {accepts}"
    );

    w_task.await.unwrap();
    worker_ep.close().await;
    client
        .direct_endpoint()
        .await
        .unwrap()
        .unwrap()
        .close()
        .await;
    drop(c);
    runtime.shutdown().await;
}
