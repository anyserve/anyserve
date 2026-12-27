use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyserve_core::auth::{AuthPolicy, DEFAULT_NAMESPACE, Principal};
use anyserve_core::error::{ErrorKind, RuntimeError};
use anyserve_core::http_ws_service::GRPC_CODE_HEADER;
use anyserve_core::now_ms;
use anyserve_core::router::RuntimeRouter;
use anyserve_core::runtime::api::{JobQuery, JobScan, JobState};
use axum::body::{Body, Bytes, HttpBody, to_bytes};
use axum::extract::{Extension, Path, Query, State};
use axum::http::header::{
    ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
    ACCESS_CONTROL_EXPOSE_HEADERS, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, ORIGIN, VARY,
};
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::json;

use super::settings::{
    RuntimeSettingsDto, SettingsLimitsMeta, SettingsResponse, render_server_toml_snippet,
};
use super::snapshot::{
    AnalyticsQuery, AnalyticsSource, ApiError, AppState, BudgetsSummary, ConsoleScopeSummary,
    ControlPlaneSummary, HistorySummary, InfoResponse, InterfaceSummary, JobsQuery, JobsResponse,
    NamespaceQuery, OverviewResponse, PoolSummary, QueueSummary, WorkersResponse, health_summary,
    job_detail_response, job_summary, json_response, worker_rollup, worker_summary,
};
use crate::serve_config::{InterfacePolicyDto, duration_ms, nonempty_trimmed};

const PUBLIC_DEMO_RECOMMENDED_POLL_MS: u64 = 5_000;
const PUBLIC_DEMO_CACHE_TTL: Duration = Duration::from_secs(2);
const PUBLIC_DEMO_CACHE_MAX_ENTRIES: usize = 64;
const PUBLIC_DEMO_CACHE_MAX_KEY_BYTES: usize = 512;
const PUBLIC_DEMO_CACHE_MAX_BODY_BYTES: usize = 1024 * 1024;

#[derive(Clone)]
struct CachedDemoResponse {
    content_type: HeaderValue,
    body: Bytes,
    expires_at: Instant,
}

#[derive(Default)]
struct PublicDemoCacheInner {
    overview: Option<CachedDemoResponse>,
    workers: Option<CachedDemoResponse>,
    queries: HashMap<String, CachedDemoResponse>,
}

#[derive(Clone, Default)]
struct PublicDemoCache(Arc<Mutex<PublicDemoCacheInner>>);

impl PublicDemoCache {
    fn get(&self, key: &str, now: Instant) -> Option<CachedDemoResponse> {
        let g = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let entry = match key {
            "/api/overview" => g.overview.as_ref(),
            "/api/workers" => g.workers.as_ref(),
            _ => g.queries.get(key),
        };
        entry.filter(|e| e.expires_at > now).cloned()
    }

    fn insert(&self, key: String, content_type: HeaderValue, body: Bytes, now: Instant) {
        let entry = CachedDemoResponse {
            content_type,
            body,
            expires_at: now + PUBLIC_DEMO_CACHE_TTL,
        };
        let mut g = self.0.lock().unwrap_or_else(|e| e.into_inner());
        match key.as_str() {
            "/api/overview" => g.overview = Some(entry),
            "/api/workers" => g.workers = Some(entry),
            _ => {
                if g.queries.len() >= PUBLIC_DEMO_CACHE_MAX_ENTRIES && !g.queries.contains_key(&key)
                {
                    g.queries.retain(|_, v| v.expires_at > now);
                    if g.queries.len() >= PUBLIC_DEMO_CACHE_MAX_ENTRIES {
                        return;
                    }
                }
                g.queries.insert(key, entry);
            }
        }
    }
}

fn is_public_demo(p: &Principal) -> bool {
    p.subject
        .starts_with(crate::serve_auth::PUBLIC_DEMO_SUBJECT_PREFIX)
}

fn public_demo_cache_key(uri: &axum::http::Uri) -> Option<String> {
    let query_ok = |allowed: &[&str]| match uri.query() {
        None | Some("") => true,
        Some(q) => q
            .split('&')
            .all(|pair| allowed.contains(&pair.split('=').next().unwrap_or(""))),
    };
    let ok = match uri.path() {
        "/api/overview" | "/api/workers" => uri.query().is_none(),
        "/api/jobs" => query_ok(&[
            "states",
            "interface",
            "namespace",
            "worker",
            "limit",
            "offset",
            "page_token",
            "window_ms",
            "from_ms",
            "to_ms",
            "buckets",
        ]),
        "/api/analytics/jobs" => {
            query_ok(&["source", "from_ms", "to_ms", "limit", "cursor", "namespace"])
        }
        p if p.starts_with("/api/jobs/") && !p.ends_with("/cancel") => query_ok(&["namespace"]),
        _ => false,
    };
    let pq = ok.then(|| uri.path_and_query()).flatten()?.as_str();
    (pq.len() <= PUBLIC_DEMO_CACHE_MAX_KEY_BYTES).then(|| pq.to_owned())
}

fn merge_vary(headers: &mut HeaderMap, token: &'static str) {
    let existing = headers
        .get(VARY)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    match existing {
        None => {
            headers.insert(VARY, HeaderValue::from_static(token));
        }
        Some(ex) if ex.split(',').any(|p| p.trim().eq_ignore_ascii_case(token)) => {}
        Some(ex) => {
            if let Ok(v) = HeaderValue::from_str(&format!("{ex}, {token}")) {
                headers.insert(VARY, v);
            }
        }
    }
}

fn apply_demo_cache_headers(headers: &mut HeaderMap) {
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("public, max-age=2"));
    merge_vary(headers, "Authorization");
}

async fn public_demo_cache_middleware(
    State(cache): State<PublicDemoCache>,
    request: Request<Body>,
    next: Next,
) -> Response {
    if request.method() != Method::GET
        || !request
            .extensions()
            .get::<Principal>()
            .is_some_and(is_public_demo)
    {
        return next.run(request).await;
    }
    let key = public_demo_cache_key(request.uri());
    if let Some(ref k) = key
        && let Some(hit) = cache.get(k, Instant::now())
    {
        let mut resp = (
            StatusCode::OK,
            [
                (CONTENT_TYPE, hit.content_type),
                (CONTENT_LENGTH, HeaderValue::from(hit.body.len())),
            ],
            Body::from(hit.body),
        )
            .into_response();
        apply_demo_cache_headers(resp.headers_mut());
        return resp;
    }
    let mut resp = next.run(request).await;
    if resp.status() != StatusCode::OK {
        return resp;
    }
    apply_demo_cache_headers(resp.headers_mut());
    let Some(k) = key else { return resp };
    if !resp
        .body()
        .size_hint()
        .exact()
        .is_some_and(|n| n <= PUBLIC_DEMO_CACHE_MAX_BODY_BYTES as u64)
    {
        return resp;
    }
    let (parts, body) = resp.into_parts();
    let Ok(bytes) = to_bytes(body, PUBLIC_DEMO_CACHE_MAX_BODY_BYTES).await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let ct = parts
        .headers
        .get(CONTENT_TYPE)
        .cloned()
        .unwrap_or_else(|| HeaderValue::from_static("application/json"));
    cache.insert(k, ct, bytes.clone(), Instant::now());
    Response::from_parts(parts, Body::from(bytes))
}

pub(crate) fn router(state: AppState) -> Router {
    let auth = Arc::clone(&state.auth);
    let console_auth = crate::serve_auth::ConsoleAuthState {
        policy: Arc::clone(&auth),
        public_demo_namespace: state
            .control_plane
            .public_demo_namespace
            .as_deref()
            .map(Arc::<str>::from),
    };
    let allowed_origins = Arc::clone(&state.allowed_origins);
    let http_ws =
        anyserve_core::http_ws_service::router_from_router(state.router.clone(), Arc::clone(&auth));
    #[cfg(feature = "direct")]
    let p2p_router = state
        .p2p_relay
        .clone()
        .map(crate::p2p_relay::EmbeddedP2pRelay::router);

    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/leaderz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/api/info", get(info))
        .route("/api/overview", get(overview))
        .route("/api/jobs", get(list_jobs))
        .route("/api/analytics/jobs", get(analytics_jobs))
        .route("/api/jobs/:job_id", get(get_job))
        .route("/api/jobs/:job_id/cancel", post(cancel_job))
        .route("/api/workers", get(list_workers))
        .route("/api/workers/:session_id/drain", post(drain_worker))
        .route("/api/workers/:worker_id/forget", post(forget_worker))
        .route("/api/settings", get(get_settings).put(update_settings))
        .route("/api/settings/reset", post(reset_settings))
        .with_state(state)
        .layer(middleware::from_fn_with_state(
            PublicDemoCache::default(),
            public_demo_cache_middleware,
        ))
        .layer(middleware::from_fn_with_state(
            console_auth,
            crate::serve_auth::require_client_token,
        ))
        .merge(http_ws);

    #[cfg(feature = "direct")]
    let app = if let Some(p2p) = p2p_router {
        app.merge(p2p)
    } else {
        app
    };
    #[cfg(feature = "embed-console")]
    let app = app.fallback(super::embedded_ui::fallback_handler);

    app.layer(middleware::from_fn_with_state(
        allowed_origins,
        cors_middleware,
    ))
}

fn ensure_any_active_leader(router: &RuntimeRouter) -> Result<(), ApiError> {
    if router
        .runtimes()
        .iter()
        .any(|rt| rt.ensure_active_leader().is_ok())
    {
        return Ok(());
    }
    router.primary().ensure_active_leader().map_err(api_error)
}

async fn healthz(State(state): State<AppState>) -> StatusCode {
    if state.router.runtimes().iter().any(|rt| rt.health().live) {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn readyz(State(state): State<AppState>) -> Response {
    let any_live = state.router.runtimes().iter().any(|rt| rt.health().live);
    let active_leader = state.router.any_ready_leader();
    let mut resp = if active_leader {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
    .into_response();
    let role = if active_leader {
        "leader"
    } else if any_live {
        "standby"
    } else {
        "fenced"
    };
    resp.headers_mut()
        .insert("x-anyserve-role", HeaderValue::from_static(role));
    if role == "standby" {
        resp.headers_mut()
            .insert("retry-after", HeaderValue::from_static("1"));
        if let Some(leader) = state.router.primary().leader_endpoint().await
            && let Ok(val) = HeaderValue::from_str(&leader)
        {
            resp.headers_mut().insert("x-anyserve-leader", val);
        }
    }
    resp
}

async fn metrics(State(state): State<AppState>) -> impl IntoResponse {
    let rev_ok = state
        .revocation_sync_ok
        .as_ref()
        .map(|ok| ok.load(Ordering::Relaxed));
    #[cfg(feature = "direct")]
    let p2p = state
        .p2p_relay
        .as_ref()
        .map(crate::p2p_relay::EmbeddedP2pRelay::metrics_snapshot);
    (
        [(CONTENT_TYPE, "text/plain; version=0.0.4")],
        super::metrics::render(
            &state.router,
            &state.auth,
            rev_ok,
            #[cfg(feature = "direct")]
            p2p,
        ),
    )
}

async fn info(State(state): State<AppState>) -> Response {
    let cp = &state.control_plane;
    json_response(&InfoResponse {
        auth_enabled: state.auth.is_enabled(),
        auth_portal_url: cp.auth_portal_url.as_deref(),
        public_endpoint: cp.public_endpoint.as_deref(),
        public_demo_namespace: cp.public_demo_namespace.as_deref(),
        grpc_enabled: cp.grpc_enabled,
        p2p_relay_enabled: cp.p2p_relay_enabled,
        p2p_relay_url: cp.p2p_relay_url.as_deref(),
    })
}

async fn overview(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
) -> Result<Response, ApiError> {
    let (snap, runtime) = if principal.is_operator {
        ensure_any_active_leader(&state.router)?;
        (state.router.snapshot(), state.router.primary())
    } else {
        let rt = state.router.runtime_for_namespace(&principal.namespace);
        rt.ensure_active_leader().map_err(api_error)?;
        (rt.snapshot_namespace(&principal.namespace), rt)
    };
    let stats = snap.stats;
    let config = runtime.config();
    let live = runtime.live_settings();

    // Single-pass interface assembly borrowing names directly without BTreeSet overhead.
    let mut interfaces: Vec<InterfaceSummary<'_>> = Vec::with_capacity(
        stats.interfaces.len()
            + if principal.is_operator {
                live.interfaces.len()
            } else {
                0
            },
    );
    for (name, s) in &stats.interfaces {
        interfaces.push(InterfaceSummary {
            name: name.as_str(),
            queued: s.queued,
            running: s.running,
            oldest_queued_age_ms: s.oldest_queued_age_ms,
            sessions: s.sessions,
            free_slots: s.free_slots,
            offline_workers: s.offline_workers,
            last_seen_at_ms: s.last_seen_at_ms,
            policy: principal
                .is_operator
                .then(|| live.interfaces.get(name).map(InterfacePolicyDto::from))
                .flatten(),
        });
    }
    if principal.is_operator {
        let before = interfaces.len();
        for (name, policy) in &live.interfaces {
            if !stats.interfaces.contains_key(name) {
                interfaces.push(InterfaceSummary {
                    name: name.as_str(),
                    queued: 0,
                    running: 0,
                    oldest_queued_age_ms: 0,
                    sessions: 0,
                    free_slots: 0,
                    offline_workers: 0,
                    last_seen_at_ms: None,
                    policy: Some(InterfacePolicyDto::from(policy)),
                });
            }
        }
        if interfaces.len() > before {
            interfaces.sort_unstable_by(|a, b| a.name.cmp(b.name));
        }
    }

    let pools = stats
        .pools
        .into_iter()
        .map(|((namespace, interface, pool), c)| PoolSummary {
            namespace,
            interface,
            pool,
            sessions: c.sessions,
            free_slots: c.free_slots,
            active_leases: c.active_leases,
            desired_additional_slots: c.desired_additional_slots,
        })
        .collect();

    let is_demo = is_public_demo(&principal);
    let scope = state.auth.is_enabled().then_some(ConsoleScopeSummary {
        is_operator: principal.is_operator,
        namespace: &principal.namespace,
        read_only: is_demo,
        subject: &principal.subject,
    });
    let budgets = if principal.is_operator {
        BudgetsSummary {
            input_bytes: stats.input_bytes,
            max_pending_bytes: config.max_pending_bytes,
            result_bytes: stats.result_bytes,
            max_result_bytes: config.max_result_bytes,
            event_bytes: stats.event_bytes,
            max_event_bytes: config.max_event_bytes,
        }
    } else {
        BudgetsSummary::default()
    };
    let cp = &state.control_plane;
    let (grpc_listen, console_listen, max_sessions) = if principal.is_operator {
        (
            cp.grpc_listen.as_str(),
            cp.console_listen.as_str(),
            live.max_sessions,
        )
    } else {
        ("", "", 0)
    };
    let mut health = health_summary(snap.health);
    if !principal.is_operator {
        health.journal.message = None;
    }

    Ok(json_response(&OverviewResponse {
        runtime: state.mode,
        health,
        control_plane: ControlPlaneSummary {
            grpc_enabled: cp.grpc_enabled,
            grpc_listen,
            grpc_tls_enabled: cp.grpc_tls_enabled,
            console_listen,
            public_endpoint: cp.public_endpoint.as_deref(),
            auth_portal_url: cp.auth_portal_url.as_deref(),
            p2p_relay_enabled: cp.p2p_relay_enabled,
            p2p_relay_url: cp.p2p_relay_url.as_deref(),
            auth_enabled: state.auth.is_enabled(),
            generation: stats.generation,
            retained_jobs: stats.retained_jobs,
            sessions: stats.sessions,
            max_sessions,
            priority_levels: config.priority_levels,
            default_max_attempts: live.default_max_attempts,
            heartbeat_interval_ms: duration_ms(live.heartbeat_interval),
            heartbeat_timeout_ms: duration_ms(live.heartbeat_timeout),
            reconnect_grace_ms: live.reconnect_grace.map(duration_ms),
            recommended_poll_ms: is_demo.then_some(PUBLIC_DEMO_RECOMMENDED_POLL_MS),
        },
        scope,
        budgets,
        journal_stats: stats.journal,
        queue: QueueSummary {
            queued: stats.queued,
            running: stats.running,
            active: stats.queued + stats.running,
        },
        history: HistorySummary {
            succeeded: stats.succeeded,
            failed: stats.failed,
            cancelled: stats.cancelled,
            total: stats.succeeded + stats.failed + stats.cancelled,
        },
        workers: worker_rollup(snap.workers),
        interfaces,
        pools,
        refreshed_at_ms: now_ms(),
    }))
}

async fn analytics_jobs(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Query(q): Query<AnalyticsQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let namespace = enforce_namespace(&state.auth, &principal, q.namespace, false)?;
    let rt = namespace
        .as_deref()
        .map(|ns| state.router.runtime_for_namespace(ns))
        .unwrap_or_else(|| state.router.primary());
    let page = rt
        .scan_job_metadata(JobScan {
            archived: matches!(q.source, AnalyticsSource::Archive),
            from_ms: q.from_ms,
            to_ms: q.to_ms,
            limit: q.limit.unwrap_or(250),
            cursor: nonempty_trimmed(q.cursor),
            namespace,
        })
        .await
        .map_err(api_error)?;
    Ok(Json(json!({
        "jobs": page.jobs.into_iter().map(job_summary).collect::<Vec<_>>(),
        "next_cursor": page.next_page_token,
    })))
}

async fn list_jobs(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Query(q): Query<JobsQuery>,
) -> Result<Json<JobsResponse>, ApiError> {
    let namespace = enforce_namespace(&state.auth, &principal, q.namespace, true)?;
    let page_token = nonempty_trimmed(q.page_token)
        .or_else(|| q.offset.filter(|o| *o > 0).map(|o| o.to_string()));
    let search = nonempty_trimmed(q.q);
    if search.as_ref().is_some_and(|s| s.len() > 256) {
        return Err(ApiError::bad_request("search query exceeds 256 bytes"));
    }
    if q.window_ms == Some(0) {
        return Err(ApiError::bad_request("window_ms must be positive"));
    }
    let (from_ms, to_ms) = if q.from_ms.is_some() || q.to_ms.is_some() {
        (q.from_ms, q.to_ms)
    } else if let Some(window) = q.window_ms {
        let buckets = q.buckets.unwrap_or(32).clamp(8, 96) as u64;
        let step = (window / buckets).clamp(1_000, 60_000);
        let end = ((now_ms() / step) + 1).saturating_mul(step);
        (Some(end.saturating_sub(window)), Some(end))
    } else {
        (None, None)
    };
    let worker_id = nonempty_trimmed(q.worker).filter(|w| !w.eq_ignore_ascii_case("all"));
    let interface = nonempty_trimmed(q.interface).filter(|i| !i.eq_ignore_ascii_case("all"));
    if let Some(ref iface) = interface
        && !anyserve_core::runtime::api::is_valid_interface_name(iface)
    {
        return Err(ApiError::bad_request(format!(
            "interface must be 1..={} bytes with no ASCII whitespace or control characters",
            anyserve_core::runtime::api::MAX_INTERFACE_BYTES
        )));
    }
    let rt = namespace
        .as_deref()
        .map(|ns| state.router.runtime_for_namespace(ns))
        .unwrap_or_else(|| state.router.primary());
    let res = rt
        .query_jobs(JobQuery {
            states: parse_states(q.states.as_deref())?,
            interface,
            namespace,
            worker_id,
            search,
            from_ms,
            to_ms,
            limit: q.limit.unwrap_or(50).clamp(1, 200),
            page_token,
            histogram_buckets: q.buckets.unwrap_or(0),
        })
        .map_err(api_error)?;
    Ok(Json(JobsResponse {
        jobs: res.jobs.into_iter().map(job_summary).collect(),
        total: res.total,
        next_page_token: res.next_page_token,
        histogram: res.histogram,
    }))
}

fn scoped_ns(
    auth: &AuthPolicy,
    principal: &Principal,
    requested: Option<String>,
) -> Result<String, ApiError> {
    Ok(enforce_namespace(auth, principal, requested, false)?
        .unwrap_or_else(|| DEFAULT_NAMESPACE.to_owned()))
}

async fn get_job(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Path(job_id): Path<String>,
    Query(q): Query<NamespaceQuery>,
) -> Result<Response, ApiError> {
    let ns = scoped_ns(&state.auth, &principal, q.namespace)?;
    let rt = state.router.runtime_for_namespace(&ns);
    let preview = rt
        .inspect_job_preview_in(&ns, &job_id)
        .await
        .map_err(api_error)?;
    Ok(job_detail_response(preview, |ns, wid| {
        rt.find_worker(ns, wid)
    }))
}

async fn cancel_job(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Path(job_id): Path<String>,
    Query(q): Query<NamespaceQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let ns = scoped_ns(&state.auth, &principal, q.namespace)?;
    let job = state
        .router
        .runtime_for_namespace(&ns)
        .cancel_in(&ns, &job_id, "cancelled from console".into())
        .await
        .map_err(api_error)?;
    Ok(Json(json!({ "job": job_summary(job) })))
}

async fn list_workers(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
) -> Result<Json<WorkersResponse>, ApiError> {
    let views: Vec<_> = if principal.is_operator {
        ensure_any_active_leader(&state.router)?;
        state
            .router
            .runtimes()
            .iter()
            .flat_map(|rt| rt.list_workers())
            .collect()
    } else {
        let rt = state.router.runtime_for_namespace(&principal.namespace);
        rt.ensure_active_leader().map_err(api_error)?;
        rt.list_workers()
    };
    let (mut total, mut healthy, mut draining, mut disconnected, mut offline) = (0, 0, 0, 0, 0);
    let mut workers = Vec::with_capacity(views.len());
    for w in views {
        if !principal.is_operator && w.namespace != principal.namespace {
            continue;
        }
        let s = worker_summary(w);
        if s.offline_since_ms.is_some() {
            offline += 1;
        } else {
            total += 1;
            healthy += usize::from(s.healthy);
            draining += usize::from(s.draining);
            disconnected += usize::from(!s.connected);
        }
        workers.push(s);
    }
    Ok(Json(WorkersResponse {
        workers,
        total,
        healthy,
        draining,
        disconnected,
        offline,
    }))
}

async fn drain_worker(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Path(session_id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    if !principal.is_operator {
        state
            .router
            .runtime_for_namespace(&principal.namespace)
            .drain_session(Some(&principal.namespace), &session_id)
            .map_err(api_error)?;
    } else {
        let mut last_nf = None;
        for rt in state.router.runtimes().iter() {
            match rt.drain_session(None, &session_id) {
                Ok(()) => {
                    last_nf = None;
                    break;
                }
                Err(e) if e.kind == ErrorKind::NotFound => last_nf = Some(e),
                Err(e) => return Err(api_error(e)),
            }
        }
        if let Some(e) = last_nf {
            return Err(api_error(e));
        }
    }
    Ok(Json(json!({ "session_id": session_id, "draining": true })))
}

async fn forget_worker(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Path(worker_id): Path<String>,
    Query(q): Query<NamespaceQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let ns = scoped_ns(&state.auth, &principal, q.namespace)?;
    let scope = (!principal.is_operator).then_some(principal.namespace.as_str());
    state
        .router
        .runtime_for_namespace(&ns)
        .forget_worker(scope, &ns, &worker_id)
        .await
        .map_err(api_error)?;
    Ok(Json(
        json!({ "worker_id": worker_id, "namespace": ns, "forgotten": true }),
    ))
}

async fn build_settings_response(state: &AppState) -> Result<SettingsResponse, ApiError> {
    let primary = state.router.primary();
    let (config, live, baseline) = (
        primary.config(),
        primary.live_settings(),
        primary.baseline_settings(),
    );
    let storage_path = state.settings.path().map(|p| p.display().to_string());
    let cluster = primary.supports_cluster_settings();
    let version = primary
        .cluster_settings_version()
        .await
        .map_err(api_error)?;
    Ok(SettingsResponse {
        version,
        editable: true,
        persisted: storage_path.is_some() || cluster,
        storage_path: storage_path
            .or_else(|| cluster.then(|| "postgresql://cluster_settings".into())),
        modified: live != baseline,
        server_toml: render_server_toml_snippet(&live),
        settings: RuntimeSettingsDto::from(&live),
        defaults: RuntimeSettingsDto::from(&baseline),
        limits: SettingsLimitsMeta {
            max_attempts_limit: config.max_attempts_limit,
            priority_levels: config.priority_levels,
        },
    })
}

async fn get_settings(State(state): State<AppState>) -> Result<Json<SettingsResponse>, ApiError> {
    state
        .router
        .primary()
        .ensure_active_leader()
        .map_err(api_error)?;
    Ok(Json(build_settings_response(&state).await?))
}

async fn update_settings(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<RuntimeSettingsDto>,
) -> Result<Json<SettingsResponse>, ApiError> {
    mutate_settings(&state, &headers, Some(payload)).await
}

async fn reset_settings(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<SettingsResponse>, ApiError> {
    mutate_settings(&state, &headers, None).await
}

async fn mutate_settings(
    state: &AppState,
    headers: &HeaderMap,
    payload: Option<RuntimeSettingsDto>,
) -> Result<Json<SettingsResponse>, ApiError> {
    let primary = state.router.primary();
    primary.ensure_active_leader().map_err(api_error)?;
    let expected = headers
        .get("if-match")
        .map(|v| {
            v.to_str()
                .ok()
                .and_then(|s| s.trim().trim_matches('"').parse::<u64>().ok())
                .ok_or_else(|| {
                    ApiError::bad_request("If-Match must be an integer settings version")
                })
        })
        .transpose()?;
    let previous = primary.live_settings();
    let applied = match payload {
        Some(dto) => Some(
            primary
                .update_live_settings(dto.into_live())
                .map_err(api_error)?,
        ),
        None => {
            let _ = primary.reset_live_settings();
            None
        }
    };
    if primary.supports_cluster_settings() {
        let res = match &applied {
            Some(next) => {
                primary
                    .persist_live_settings_if_version(next, expected)
                    .await
            }
            None => {
                primary
                    .clear_persisted_live_settings_if_version(expected)
                    .await
            }
        };
        res.map_err(|err| {
            let _ = primary.update_live_settings(previous);
            api_error(err)
        })?;
    } else if let Some(next) = &applied {
        state.settings.save(next).map_err(|e| {
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("settings applied in memory but failed to persist: {e:#}"),
            )
        })?;
    } else {
        state.settings.remove().map_err(|e| {
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("settings reset in memory but failed to remove override file: {e:#}"),
            )
        })?;
    }
    for rt in state.router.runtimes().iter().skip(1) {
        if let Some(next) = &applied {
            let _ = rt.update_live_settings(next.clone());
        } else {
            let _ = rt.reset_live_settings();
        }
    }
    Ok(Json(build_settings_response(state).await?))
}

async fn cors_middleware(
    State(allowed_origins): State<Arc<BTreeSet<String>>>,
    request: Request<Body>,
    next: Next,
) -> Response {
    if allowed_origins.is_empty() {
        return next.run(request).await;
    }
    let is_preflight = request.method() == Method::OPTIONS;
    let allowed = request
        .headers()
        .get(ORIGIN)
        .filter(|v| v.to_str().ok().is_some_and(|o| allowed_origins.contains(o)))
        .cloned();
    if !is_preflight && allowed.is_none() && request.uri().path().starts_with("/assets/") {
        return next.run(request).await;
    }
    let mut resp = if is_preflight {
        StatusCode::NO_CONTENT.into_response()
    } else {
        next.run(request).await
    };
    let h = resp.headers_mut();
    merge_vary(h, "Origin");
    if let Some(origin) = allowed {
        h.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        if is_preflight {
            h.insert(
                ACCESS_CONTROL_ALLOW_METHODS,
                HeaderValue::from_static("GET, POST, PUT, OPTIONS"),
            );
            h.insert(
                ACCESS_CONTROL_ALLOW_HEADERS,
                HeaderValue::from_static("Accept, Content-Type, Authorization, x-anyserve-namespace, traceparent, tracestate, baggage, x-request-id"),
            );
        } else {
            h.insert(
                ACCESS_CONTROL_EXPOSE_HEADERS,
                HeaderValue::from_static(GRPC_CODE_HEADER),
            );
        }
    }
    resp
}

fn enforce_namespace(
    auth: &AuthPolicy,
    principal: &Principal,
    requested: Option<String>,
    allow_all: bool,
) -> Result<Option<String>, ApiError> {
    let norm = nonempty_trimmed(requested);
    if principal.is_operator {
        return Ok(norm.filter(|ns| !(allow_all && ns.eq_ignore_ascii_case("all"))));
    }
    if let Some(ref ns) = norm
        && !(allow_all && ns.eq_ignore_ascii_case("all"))
        && ns != &principal.namespace
    {
        auth.record_rejection();
        return Err(ApiError::forbidden("token cannot access another namespace"));
    }
    Ok(Some(principal.namespace.clone()))
}

pub(super) fn parse_states(raw: Option<&str>) -> Result<Vec<JobState>, ApiError> {
    let mut states = Vec::new();
    for v in raw
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        let s = match v {
            "queued" => JobState::Queued,
            "running" => JobState::Running,
            "succeeded" => JobState::Succeeded,
            "failed" => JobState::Failed,
            "cancelled" => JobState::Cancelled,
            other => {
                return Err(ApiError::bad_request(format!(
                    "unsupported state filter '{other}'"
                )));
            }
        };
        if !states.contains(&s) {
            states.push(s);
        }
    }
    Ok(states)
}

fn api_error(error: RuntimeError) -> ApiError {
    let status = match error.kind {
        ErrorKind::InvalidArgument => StatusCode::BAD_REQUEST,
        ErrorKind::NotFound => StatusCode::NOT_FOUND,
        ErrorKind::Conflict | ErrorKind::StaleLease => StatusCode::CONFLICT,
        ErrorKind::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
        ErrorKind::PersistenceUnavailable => StatusCode::SERVICE_UNAVAILABLE,
        ErrorKind::CursorExpired { .. } => StatusCode::GONE,
    };
    ApiError::new(status, error.to_string())
}
