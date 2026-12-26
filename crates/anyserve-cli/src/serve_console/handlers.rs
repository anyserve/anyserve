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

use super::api::{
    AnalyticsQuery, AnalyticsResponse, AnalyticsSource, ApiError, AppState, BudgetsSummary,
    CancelJobResponse, ConsoleScopeSummary, ControlPlaneSummary, DrainWorkerResponse,
    ForgetWorkerResponse, HistorySummary, InfoResponse, InterfaceSummary, JobDetailResponse,
    JobsQuery, JobsResponse, NamespaceQuery, OverviewResponse, PoolSummary, QueueSummary,
    WorkersResponse,
};
use super::settings::{
    RuntimeSettingsDto, SettingsLimitsMeta, SettingsResponse, render_server_toml_snippet,
};
use super::snapshot::{
    health_summary, job_detail_response, job_summary, worker_rollup, worker_summary,
};
use crate::serve_config::{InterfacePolicyDto, duration_ms, nonempty_trimmed};

const PUBLIC_DEMO_RECOMMENDED_POLL_MS: u64 = 5_000;
const PUBLIC_DEMO_CACHE_TTL: Duration = Duration::from_secs(2);
const PUBLIC_DEMO_CACHE_MAX_ENTRIES: usize = 64;
const PUBLIC_DEMO_CACHE_MAX_KEY_BYTES: usize = 512;
const PUBLIC_DEMO_CACHE_MAX_BODY_BYTES: usize = 1024 * 1024;
const PUBLIC_DEMO_CACHE_CONTROL: &str = "public, max-age=2";

#[derive(Clone)]
struct CachedPublicDemoResponse {
    content_type: HeaderValue,
    body: Bytes,
    expires_at: Instant,
}

#[derive(Default)]
struct PublicDemoCacheInner {
    overview: Option<CachedPublicDemoResponse>,
    workers: Option<CachedPublicDemoResponse>,
    queries: HashMap<String, CachedPublicDemoResponse>,
}

#[derive(Clone, Default)]
struct PublicDemoCache {
    inner: Arc<Mutex<PublicDemoCacheInner>>,
}

enum PublicDemoCacheKey {
    Overview,
    Workers,
    Query(String),
}

impl PublicDemoCache {
    fn get(&self, key: &PublicDemoCacheKey, now: Instant) -> Option<CachedPublicDemoResponse> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let entry = match key {
            PublicDemoCacheKey::Overview => guard.overview.as_ref()?,
            PublicDemoCacheKey::Workers => guard.workers.as_ref()?,
            PublicDemoCacheKey::Query(k) => guard.queries.get(k)?,
        };
        (entry.expires_at > now).then(|| entry.clone())
    }

    fn insert(
        &self,
        key: PublicDemoCacheKey,
        content_type: HeaderValue,
        body: Bytes,
        now: Instant,
    ) {
        let entry = CachedPublicDemoResponse {
            content_type,
            body,
            expires_at: now + PUBLIC_DEMO_CACHE_TTL,
        };
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        match key {
            PublicDemoCacheKey::Overview => guard.overview = Some(entry),
            PublicDemoCacheKey::Workers => guard.workers = Some(entry),
            PublicDemoCacheKey::Query(k) => {
                if guard.queries.len() >= PUBLIC_DEMO_CACHE_MAX_ENTRIES
                    && !guard.queries.contains_key(&k)
                {
                    guard.queries.retain(|_, v| v.expires_at > now);
                    if guard.queries.len() >= PUBLIC_DEMO_CACHE_MAX_ENTRIES {
                        return;
                    }
                }
                guard.queries.insert(k, entry);
            }
        }
    }
}

fn is_public_demo_principal(principal: &Principal) -> bool {
    principal
        .subject
        .starts_with(crate::serve_auth::PUBLIC_DEMO_SUBJECT_PREFIX)
}

fn has_only_allowed_query_params(query: Option<&str>, allowed: &[&str]) -> bool {
    match query {
        None | Some("") => true,
        Some(raw) => raw.split('&').all(|pair| {
            let key = pair.split('=').next().unwrap_or("");
            allowed.contains(&key)
        }),
    }
}

fn public_demo_cache_key(uri: &axum::http::Uri) -> Option<PublicDemoCacheKey> {
    let path = uri.path();
    let query = uri.query();
    if path == "/api/overview" && query.is_none() {
        return Some(PublicDemoCacheKey::Overview);
    }
    if path == "/api/workers" && query.is_none() {
        return Some(PublicDemoCacheKey::Workers);
    }
    let cacheable = match path {
        "/api/jobs" => has_only_allowed_query_params(
            query,
            &[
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
            ],
        ),
        "/api/analytics/jobs" => has_only_allowed_query_params(
            query,
            &["source", "from_ms", "to_ms", "limit", "cursor", "namespace"],
        ),
        p if p.starts_with("/api/jobs/") && !p.ends_with("/cancel") => {
            has_only_allowed_query_params(query, &["namespace"])
        }
        _ => false,
    };
    if !cacheable {
        return None;
    }
    let pq = uri.path_and_query()?.as_str();
    (pq.len() <= PUBLIC_DEMO_CACHE_MAX_KEY_BYTES).then(|| PublicDemoCacheKey::Query(pq.to_owned()))
}

fn merge_vary(headers: &mut HeaderMap, token: &'static str) {
    let existing = headers
        .get(VARY)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let Some(existing) = existing else {
        headers.insert(VARY, HeaderValue::from_static(token));
        return;
    };
    if existing
        .split(',')
        .any(|part| part.trim().eq_ignore_ascii_case(token))
    {
        return;
    }
    let combined = format!("{existing}, {token}");
    if let Ok(value) = HeaderValue::from_str(&combined) {
        headers.insert(VARY, value);
    }
}

fn apply_public_demo_cache_headers(headers: &mut HeaderMap) {
    headers.insert(
        CACHE_CONTROL,
        HeaderValue::from_static(PUBLIC_DEMO_CACHE_CONTROL),
    );
    merge_vary(headers, "Authorization");
}

async fn public_demo_cache_middleware(
    State(cache): State<PublicDemoCache>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let is_public_demo = request.method() == Method::GET
        && request
            .extensions()
            .get::<Principal>()
            .is_some_and(is_public_demo_principal);
    if !is_public_demo {
        return next.run(request).await;
    }

    let cache_key = public_demo_cache_key(request.uri());

    if let Some(ref key) = cache_key
        && let Some(hit) = cache.get(key, Instant::now())
    {
        let len = hit.body.len();
        let mut response = (
            StatusCode::OK,
            [
                (CONTENT_TYPE, hit.content_type),
                (CONTENT_LENGTH, HeaderValue::from(len)),
            ],
            Body::from(hit.body),
        )
            .into_response();
        apply_public_demo_cache_headers(response.headers_mut());
        return response;
    }

    let mut response = next.run(request).await;
    if response.status() != StatusCode::OK {
        return response;
    }

    apply_public_demo_cache_headers(response.headers_mut());

    let Some(key) = cache_key else {
        return response;
    };
    let within_limit = response
        .body()
        .size_hint()
        .exact()
        .is_some_and(|len| len <= PUBLIC_DEMO_CACHE_MAX_BODY_BYTES as u64);
    if !within_limit {
        return response;
    }

    let (parts, body) = response.into_parts();
    let Ok(bytes) = to_bytes(body, PUBLIC_DEMO_CACHE_MAX_BODY_BYTES).await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let content_type = parts
        .headers
        .get(CONTENT_TYPE)
        .cloned()
        .unwrap_or_else(|| HeaderValue::from_static("application/json"));
    cache.insert(key, content_type, bytes.clone(), Instant::now());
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
    let public_demo_cache = PublicDemoCache::default();
    let allowed_origins = Arc::clone(&state.allowed_origins);
    let http_ws =
        anyserve_core::http_ws_service::router_from_router(state.router.clone(), Arc::clone(&auth));
    #[cfg(feature = "direct")]
    let p2p_relay_router = state
        .p2p_relay
        .clone()
        .map(crate::p2p_relay::EmbeddedP2pRelay::router);
    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/leaderz", get(leaderz))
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
            public_demo_cache,
            public_demo_cache_middleware,
        ))
        .layer(middleware::from_fn_with_state(
            console_auth,
            crate::serve_auth::require_client_token,
        ))
        .merge(http_ws);

    #[cfg(feature = "direct")]
    let app = if let Some(p2p_router) = p2p_relay_router {
        app.merge(p2p_router)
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

async fn analytics_jobs(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Query(query): Query<AnalyticsQuery>,
) -> Result<Json<AnalyticsResponse>, ApiError> {
    let namespace = enforce_namespace(&state.auth, &principal, query.namespace, false)?;
    let runtime = namespace
        .as_deref()
        .map(|namespace| state.router.runtime_for_namespace(namespace))
        .unwrap_or_else(|| state.router.primary());
    let page = runtime
        .scan_job_metadata(JobScan {
            archived: matches!(query.source, AnalyticsSource::Archive),
            from_ms: query.from_ms,
            to_ms: query.to_ms,
            limit: query.limit.unwrap_or(250),
            cursor: nonempty_trimmed(query.cursor),
            namespace,
        })
        .await
        .map_err(api_error)?;
    Ok(Json(AnalyticsResponse {
        jobs: page.jobs.into_iter().map(job_summary).collect(),
        next_cursor: page.next_page_token,
    }))
}

async fn healthz(State(state): State<AppState>) -> StatusCode {
    if state
        .router
        .runtimes()
        .iter()
        .any(|runtime| runtime.health().live)
    {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn readyz(State(state): State<AppState>) -> Response {
    let any_live = state
        .router
        .runtimes()
        .iter()
        .any(|runtime| runtime.health().live);
    let active_leader = state.router.any_ready_leader();
    let status = if active_leader {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let mut response = status.into_response();
    let role = if active_leader {
        "leader"
    } else if any_live {
        "standby"
    } else {
        "fenced"
    };
    response
        .headers_mut()
        .insert("x-anyserve-role", HeaderValue::from_static(role));
    if role == "standby" {
        response
            .headers_mut()
            .insert("retry-after", HeaderValue::from_static("1"));
        if let Some(leader) = state.router.primary().leader_endpoint().await
            && let Ok(val) = HeaderValue::from_str(&leader)
        {
            response.headers_mut().insert("x-anyserve-leader", val);
        }
    }
    response
}

async fn leaderz(State(state): State<AppState>) -> Response {
    readyz(State(state)).await
}

async fn metrics(State(state): State<AppState>) -> impl IntoResponse {
    let revocation_sync_ok = state
        .revocation_sync_ok
        .as_ref()
        .map(|ok| ok.load(Ordering::Relaxed));
    #[cfg(feature = "direct")]
    let p2p_metrics = state
        .p2p_relay
        .as_ref()
        .map(crate::p2p_relay::EmbeddedP2pRelay::metrics_snapshot);
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4",
        )],
        super::metrics::render(
            &state.router,
            &state.auth,
            revocation_sync_ok,
            #[cfg(feature = "direct")]
            p2p_metrics,
        ),
    )
}

async fn info(State(state): State<AppState>) -> Json<InfoResponse> {
    Json(InfoResponse {
        auth_enabled: state.auth.is_enabled(),
        auth_portal_url: state.control_plane.auth_portal_url.clone(),
        public_endpoint: state.control_plane.public_endpoint.clone(),
        public_demo_namespace: state.control_plane.public_demo_namespace.clone(),
        grpc_enabled: state.control_plane.grpc_enabled,
        p2p_relay_enabled: state.control_plane.p2p_relay_enabled,
        p2p_relay_url: state.control_plane.p2p_relay_url.clone(),
    })
}

async fn overview(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
) -> Result<Json<OverviewResponse>, ApiError> {
    let (snapshot, runtime) = if principal.is_operator {
        ensure_any_active_leader(&state.router)?;
        (state.router.snapshot(), state.router.primary())
    } else {
        let runtime = state.router.runtime_for_namespace(&principal.namespace);
        runtime.ensure_active_leader().map_err(api_error)?;
        let snapshot = runtime.snapshot_namespace(&principal.namespace);
        (snapshot, runtime)
    };
    let health = snapshot.health;
    let stats = snapshot.stats;
    let config = runtime.config();
    let live = runtime.live_settings();

    let interface_names: BTreeSet<&str> = if principal.is_operator {
        stats
            .interfaces
            .keys()
            .chain(live.interfaces.keys())
            .map(String::as_str)
            .collect()
    } else {
        stats.interfaces.keys().map(String::as_str).collect()
    };
    let interfaces = interface_names
        .into_iter()
        .map(|name| {
            let current = stats.interfaces.get(name);
            InterfaceSummary {
                name: name.to_owned(),
                queued: current.map_or(0, |s| s.queued),
                running: current.map_or(0, |s| s.running),
                oldest_queued_age_ms: current.map_or(0, |s| s.oldest_queued_age_ms),
                sessions: current.map_or(0, |s| s.sessions),
                free_slots: current.map_or(0, |s| s.free_slots),
                offline_workers: current.map_or(0, |s| s.offline_workers),
                last_seen_at_ms: current.and_then(|s| s.last_seen_at_ms),
                policy: principal
                    .is_operator
                    .then(|| live.interfaces.get(name).map(InterfacePolicyDto::from))
                    .flatten(),
            }
        })
        .collect();

    let pools = stats
        .pools
        .into_iter()
        .map(|((namespace, interface, pool), current)| PoolSummary {
            namespace,
            interface,
            pool,
            sessions: current.sessions,
            free_slots: current.free_slots,
            active_leases: current.active_leases,
            desired_additional_slots: current.desired_additional_slots,
        })
        .collect();

    let is_public_demo = is_public_demo_principal(&principal);
    let scope = state.auth.is_enabled().then(|| ConsoleScopeSummary {
        is_operator: principal.is_operator,
        namespace: principal.namespace.clone(),
        read_only: is_public_demo,
        subject: principal.subject.clone(),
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
        BudgetsSummary {
            input_bytes: 0,
            max_pending_bytes: 0,
            result_bytes: 0,
            max_result_bytes: 0,
            event_bytes: 0,
            max_event_bytes: 0,
        }
    };

    let (grpc_listen, console_listen, max_sessions) = if principal.is_operator {
        (
            state.control_plane.grpc_listen.clone(),
            state.control_plane.console_listen.clone(),
            live.max_sessions,
        )
    } else {
        (String::new(), String::new(), 0)
    };

    let mut health = health_summary(health);
    if !principal.is_operator {
        health.journal.message = None;
    }

    Ok(Json(OverviewResponse {
        runtime: state.mode,
        health,
        control_plane: ControlPlaneSummary {
            grpc_enabled: state.control_plane.grpc_enabled,
            grpc_listen,
            grpc_tls_enabled: state.control_plane.grpc_tls_enabled,
            console_listen,
            public_endpoint: state.control_plane.public_endpoint.clone(),
            auth_portal_url: state.control_plane.auth_portal_url.clone(),
            p2p_relay_enabled: state.control_plane.p2p_relay_enabled,
            p2p_relay_url: state.control_plane.p2p_relay_url.clone(),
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
            recommended_poll_ms: is_public_demo.then_some(PUBLIC_DEMO_RECOMMENDED_POLL_MS),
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
        workers: worker_rollup(snapshot.workers),
        interfaces,
        pools,
        refreshed_at_ms: now_ms(),
    }))
}

async fn list_jobs(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Query(query): Query<JobsQuery>,
) -> Result<Json<JobsResponse>, ApiError> {
    let namespace = enforce_namespace(&state.auth, &principal, query.namespace, true)?;
    let page_token = nonempty_trimmed(query.page_token).or_else(|| {
        query
            .offset
            .filter(|o| *o > 0)
            .map(|offset| offset.to_string())
    });
    let search = nonempty_trimmed(query.q);
    if search.as_ref().is_some_and(|s| s.len() > 256) {
        return Err(ApiError::bad_request("search query exceeds 256 bytes"));
    }
    if query.window_ms == Some(0) {
        return Err(ApiError::bad_request("window_ms must be positive"));
    }
    let (from_ms, to_ms) = if query.from_ms.is_some() || query.to_ms.is_some() {
        (query.from_ms, query.to_ms)
    } else if let Some(window) = query.window_ms {
        // Snap upper bound to a deterministic bucket-step grid so live polling
        // does not shift histogram bar boundaries every 800 ms.
        let buckets = query.buckets.unwrap_or(32).clamp(8, 96) as u64;
        let step = (window / buckets).clamp(1_000, 60_000);
        let end = ((now_ms() / step) + 1).saturating_mul(step);
        (Some(end.saturating_sub(window)), Some(end))
    } else {
        (None, None)
    };
    let worker_id =
        nonempty_trimmed(query.worker).filter(|worker| !worker.eq_ignore_ascii_case("all"));
    let interface =
        nonempty_trimmed(query.interface).filter(|iface| !iface.eq_ignore_ascii_case("all"));
    if let Some(ref iface) = interface
        && !anyserve_core::runtime::api::is_valid_interface_name(iface)
    {
        return Err(ApiError::bad_request(format!(
            "interface must be 1..={} bytes with no ASCII whitespace or control characters",
            anyserve_core::runtime::api::MAX_INTERFACE_BYTES
        )));
    }
    let runtime = namespace
        .as_deref()
        .map(|namespace| state.router.runtime_for_namespace(namespace))
        .unwrap_or_else(|| state.router.primary());
    let result = runtime
        .query_jobs(JobQuery {
            states: parse_states(query.states.as_deref())?,
            interface,
            namespace,
            worker_id,
            search,
            from_ms,
            to_ms,
            limit: query.limit.unwrap_or(50).clamp(1, 200),
            page_token,
            histogram_buckets: query.buckets.unwrap_or(0),
        })
        .map_err(api_error)?;
    Ok(Json(JobsResponse {
        jobs: result.jobs.into_iter().map(job_summary).collect(),
        total: result.total,
        next_page_token: result.next_page_token,
        histogram: result.histogram,
    }))
}

async fn get_job(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Path(job_id): Path<String>,
    Query(query): Query<NamespaceQuery>,
) -> Result<Json<JobDetailResponse>, ApiError> {
    let ns = enforce_namespace(&state.auth, &principal, query.namespace, false)?
        .unwrap_or_else(|| DEFAULT_NAMESPACE.to_owned());
    let runtime = state.router.runtime_for_namespace(&ns);
    let preview = runtime
        .inspect_job_preview_in(&ns, &job_id)
        .await
        .map_err(api_error)?;
    Ok(Json(job_detail_response(preview, |ns, worker_id| {
        runtime.find_worker(ns, worker_id)
    })))
}

async fn cancel_job(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Path(job_id): Path<String>,
    Query(query): Query<NamespaceQuery>,
) -> Result<Json<CancelJobResponse>, ApiError> {
    let ns = enforce_namespace(&state.auth, &principal, query.namespace, false)?
        .unwrap_or_else(|| DEFAULT_NAMESPACE.to_owned());
    let runtime = state.router.runtime_for_namespace(&ns);
    let job = runtime
        .cancel_in(&ns, &job_id, "cancelled from console".into())
        .await
        .map_err(api_error)?;
    Ok(Json(CancelJobResponse {
        job: job_summary(job),
    }))
}

async fn list_workers(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
) -> Result<Json<WorkersResponse>, ApiError> {
    let workers_view: Vec<_> = if principal.is_operator {
        ensure_any_active_leader(&state.router)?;
        state
            .router
            .runtimes()
            .iter()
            .flat_map(|runtime| runtime.list_workers())
            .collect()
    } else {
        let runtime = state.router.runtime_for_namespace(&principal.namespace);
        runtime.ensure_active_leader().map_err(api_error)?;
        runtime.list_workers()
    };
    let mut live_total = 0usize;
    let mut healthy = 0usize;
    let mut draining = 0usize;
    let mut disconnected = 0usize;
    let mut offline = 0usize;
    let mut workers = Vec::with_capacity(workers_view.len());
    for worker in workers_view {
        if !principal.is_operator && worker.namespace != principal.namespace {
            continue;
        }
        let summary = worker_summary(worker);
        if summary.offline_since_ms.is_some() {
            offline += 1;
        } else {
            live_total += 1;
            if summary.healthy {
                healthy += 1;
            }
            if summary.draining {
                draining += 1;
            }
            if !summary.connected {
                disconnected += 1;
            }
        }
        workers.push(summary);
    }
    Ok(Json(WorkersResponse {
        total: live_total,
        healthy,
        draining,
        disconnected,
        offline,
        workers,
    }))
}

async fn drain_worker(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Path(session_id): Path<String>,
) -> Result<Json<DrainWorkerResponse>, ApiError> {
    if !principal.is_operator {
        state
            .router
            .runtime_for_namespace(&principal.namespace)
            .drain_session(Some(&principal.namespace), &session_id)
            .map_err(api_error)?;
    } else {
        let mut last_not_found = None;
        for runtime in state.router.runtimes().iter() {
            match runtime.drain_session(None, &session_id) {
                Ok(()) => {
                    last_not_found = None;
                    break;
                }
                Err(err) if err.kind == ErrorKind::NotFound => last_not_found = Some(err),
                Err(err) => return Err(api_error(err)),
            }
        }
        if let Some(err) = last_not_found {
            return Err(api_error(err));
        }
    }
    Ok(Json(DrainWorkerResponse {
        session_id,
        draining: true,
    }))
}

async fn forget_worker(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Path(worker_id): Path<String>,
    Query(query): Query<NamespaceQuery>,
) -> Result<Json<ForgetWorkerResponse>, ApiError> {
    let ns = enforce_namespace(&state.auth, &principal, query.namespace, false)?
        .unwrap_or_else(|| DEFAULT_NAMESPACE.to_owned());
    let scope_ns = (!principal.is_operator).then_some(principal.namespace.as_str());
    state
        .router
        .runtime_for_namespace(&ns)
        .forget_worker(scope_ns, &ns, &worker_id)
        .await
        .map_err(api_error)?;
    Ok(Json(ForgetWorkerResponse {
        worker_id,
        namespace: ns,
        forgotten: true,
    }))
}

async fn build_settings_response(state: &AppState) -> Result<SettingsResponse, ApiError> {
    let primary = state.router.primary();
    let config = primary.config();
    let live = primary.live_settings();
    let baseline = primary.baseline_settings();
    let storage_path = state.settings.path().map(|p| p.display().to_string());
    let cluster_persisted = primary.supports_cluster_settings();
    let version = primary
        .cluster_settings_version()
        .await
        .map_err(api_error)?;
    Ok(SettingsResponse {
        version,
        editable: true,
        persisted: storage_path.is_some() || cluster_persisted,
        storage_path: storage_path
            .or_else(|| cluster_persisted.then(|| "postgresql://cluster_settings".to_string())),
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
    let expected = parse_expected_settings_version(headers)?;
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
        let persisted = match &applied {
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
        persisted.map_err(|err| {
            let _ = primary.update_live_settings(previous);
            api_error(err)
        })?;
    } else if let Some(next) = &applied {
        state.settings.save(next).map_err(|err| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: format!("settings applied in memory but failed to persist: {err:#}"),
        })?;
    } else {
        state.settings.remove().map_err(|err| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: format!(
                "settings reset in memory but failed to remove override file: {err:#}"
            ),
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

fn parse_expected_settings_version(headers: &HeaderMap) -> Result<Option<u64>, ApiError> {
    let Some(value) = headers.get("if-match") else {
        return Ok(None);
    };
    let raw = value
        .to_str()
        .map_err(|_| ApiError::bad_request("If-Match must be an integer settings version"))?
        .trim()
        .trim_matches('"');
    raw.parse::<u64>()
        .map(Some)
        .map_err(|_| ApiError::bad_request("If-Match must be an integer settings version"))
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
    let allowed_origin = request
        .headers()
        .get(ORIGIN)
        .filter(|value| {
            value
                .to_str()
                .ok()
                .is_some_and(|origin| allowed_origins.contains(origin))
        })
        .cloned();
    if !is_preflight && allowed_origin.is_none() && request.uri().path().starts_with("/assets/") {
        return next.run(request).await;
    }

    let mut response = if is_preflight {
        StatusCode::NO_CONTENT.into_response()
    } else {
        next.run(request).await
    };

    let headers = response.headers_mut();
    merge_vary(headers, "Origin");
    if let Some(origin) = allowed_origin {
        headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        if is_preflight {
            headers.insert(
                ACCESS_CONTROL_ALLOW_METHODS,
                HeaderValue::from_static("GET, POST, PUT, OPTIONS"),
            );
            headers.insert(
                ACCESS_CONTROL_ALLOW_HEADERS,
                HeaderValue::from_static(
                    "Accept, Content-Type, Authorization, x-anyserve-namespace, traceparent, tracestate, baggage, x-request-id",
                ),
            );
        } else {
            headers.insert(
                ACCESS_CONTROL_EXPOSE_HEADERS,
                HeaderValue::from_static(GRPC_CODE_HEADER),
            );
        }
    }

    response
}

fn enforce_namespace(
    auth: &AuthPolicy,
    principal: &Principal,
    requested: Option<String>,
    allow_all_keyword: bool,
) -> Result<Option<String>, ApiError> {
    let normalized = nonempty_trimmed(requested);
    if principal.is_operator {
        return Ok(normalized.filter(|ns| !(allow_all_keyword && ns.eq_ignore_ascii_case("all"))));
    }
    if let Some(ref ns) = normalized
        && !(allow_all_keyword && ns.eq_ignore_ascii_case("all"))
        && ns != &principal.namespace
    {
        auth.record_rejection();
        return Err(ApiError::forbidden("token cannot access another namespace"));
    }
    Ok(Some(principal.namespace.clone()))
}

pub(super) fn parse_states(raw: Option<&str>) -> Result<Vec<JobState>, ApiError> {
    let mut states = Vec::new();
    for value in raw
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        let state = match value {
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
        if !states.contains(&state) {
            states.push(state);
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
    ApiError {
        status,
        message: error.to_string(),
    }
}
