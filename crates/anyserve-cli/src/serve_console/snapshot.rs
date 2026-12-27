use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use anyserve_core::auth::AuthPolicy;
use anyserve_core::router::RuntimeRouter;
use anyserve_core::runtime::api::{
    Demand, Durability, EventKind, ExecutionEvent, ExecutionPolicy, Health,
    INSPECTION_PREVIEW_BYTES as PREVIEW_LIMIT, JobHistogram, JobPreview, JobState, JobView,
    JournalHealth, JournalStats, Metadata, Object, ObjectPreview, WorkerStats, WorkerView,
};
use axum::Json;
use axum::http::{HeaderValue, StatusCode, header::CONTENT_TYPE};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

use crate::serve_config::{InterfacePolicyDto, RuntimeMode};

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) router: RuntimeRouter,
    pub(crate) auth: Arc<AuthPolicy>,
    pub(crate) revocation_sync_ok: Option<Arc<AtomicBool>>,
    pub(crate) allowed_origins: Arc<BTreeSet<String>>,
    pub(crate) mode: RuntimeModeSummary,
    pub(crate) control_plane: Arc<ControlPlaneStatic>,
    #[cfg(feature = "direct")]
    pub(crate) p2p_relay: Option<crate::p2p_relay::EmbeddedP2pRelay>,
    pub(crate) settings: super::settings::SettingsStore,
}

#[derive(Clone, Debug)]
pub(crate) struct ControlPlaneStatic {
    pub(crate) grpc_enabled: bool,
    pub(crate) grpc_listen: String,
    pub(crate) grpc_tls_enabled: bool,
    pub(crate) console_listen: String,
    pub(crate) public_endpoint: Option<String>,
    pub(crate) auth_portal_url: Option<String>,
    pub(crate) public_demo_namespace: Option<String>,
    pub(crate) p2p_relay_enabled: bool,
    pub(crate) p2p_relay_url: Option<String>,
}

#[derive(Debug)]
pub(crate) struct ApiError {
    pub(crate) status: StatusCode,
    pub(crate) message: String,
}

impl ApiError {
    pub(crate) fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }
    pub(crate) fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }
    pub(crate) fn forbidden(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, message)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(serde_json::json!({ "error": { "message": self.message } })),
        )
            .into_response()
    }
}

/// Serializes borrowed response structs directly to JSON bytes without cloning fields into owned DTOs.
pub(crate) fn json_response(value: &impl Serialize) -> Response {
    match serde_json::to_vec(value) {
        Ok(body) => (
            StatusCode::OK,
            [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
            body,
        )
            .into_response(),
        Err(err) => {
            ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response()
        }
    }
}

#[derive(Clone, Copy, Serialize)]
pub(crate) struct RuntimeModeSummary {
    pub(crate) code: &'static str,
    pub(crate) label: &'static str,
    pub(crate) journal: &'static str,
}

pub(crate) fn runtime_mode_summary(mode: RuntimeMode) -> RuntimeModeSummary {
    RuntimeModeSummary {
        code: mode.code(),
        label: mode.label(),
        journal: match mode {
            RuntimeMode::Memory => "disabled",
            RuntimeMode::MemoryPlusSqlite => "sqlite",
            RuntimeMode::MemoryPlusPostgres => "postgres",
            RuntimeMode::MemoryPlusCloudflare => "cloudflare",
        },
    }
}

#[derive(Serialize)]
pub(crate) struct InfoResponse<'a> {
    pub(crate) auth_enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) auth_portal_url: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) public_endpoint: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) public_demo_namespace: Option<&'a str>,
    pub(crate) grpc_enabled: bool,
    pub(crate) p2p_relay_enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) p2p_relay_url: Option<&'a str>,
}

#[derive(Serialize)]
pub(crate) struct ConsoleScopeSummary<'a> {
    pub(crate) is_operator: bool,
    pub(crate) namespace: &'a str,
    pub(crate) subject: &'a str,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) read_only: bool,
}

#[derive(Serialize)]
pub(crate) struct OverviewResponse<'a> {
    pub(crate) runtime: RuntimeModeSummary,
    pub(crate) health: HealthSummary,
    pub(crate) control_plane: ControlPlaneSummary<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) scope: Option<ConsoleScopeSummary<'a>>,
    pub(crate) budgets: BudgetsSummary,
    pub(crate) journal_stats: Option<JournalStats>,
    pub(crate) queue: QueueSummary,
    pub(crate) history: HistorySummary,
    pub(crate) workers: WorkerRollup,
    pub(crate) interfaces: Vec<InterfaceSummary<'a>>,
    pub(crate) pools: Vec<PoolSummary>,
    pub(crate) refreshed_at_ms: u64,
}

#[derive(Serialize)]
pub(crate) struct HealthSummary {
    pub(crate) live: bool,
    pub(crate) ready: bool,
    pub(crate) journal: JournalHealthSummary,
}

#[derive(Serialize)]
pub(crate) struct JournalHealthSummary {
    pub(crate) status: &'static str,
    pub(crate) message: Option<String>,
}

#[derive(Serialize)]
pub(crate) struct ControlPlaneSummary<'a> {
    pub(crate) grpc_enabled: bool,
    pub(crate) grpc_listen: &'a str,
    pub(crate) grpc_tls_enabled: bool,
    pub(crate) console_listen: &'a str,
    pub(crate) public_endpoint: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) auth_portal_url: Option<&'a str>,
    pub(crate) p2p_relay_enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) p2p_relay_url: Option<&'a str>,
    pub(crate) auth_enabled: bool,
    pub(crate) generation: u64,
    pub(crate) retained_jobs: usize,
    pub(crate) sessions: usize,
    pub(crate) max_sessions: usize,
    pub(crate) priority_levels: u32,
    pub(crate) default_max_attempts: u32,
    pub(crate) heartbeat_interval_ms: u64,
    pub(crate) heartbeat_timeout_ms: u64,
    pub(crate) reconnect_grace_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) recommended_poll_ms: Option<u64>,
}

#[derive(Default, Serialize)]
pub(crate) struct BudgetsSummary {
    pub(crate) input_bytes: u64,
    pub(crate) max_pending_bytes: u64,
    pub(crate) result_bytes: u64,
    pub(crate) max_result_bytes: u64,
    pub(crate) event_bytes: u64,
    pub(crate) max_event_bytes: u64,
}

#[derive(Serialize)]
pub(crate) struct QueueSummary {
    pub(crate) queued: usize,
    pub(crate) running: usize,
    pub(crate) active: usize,
}

#[derive(Serialize)]
pub(crate) struct HistorySummary {
    pub(crate) succeeded: usize,
    pub(crate) failed: usize,
    pub(crate) cancelled: usize,
    pub(crate) total: usize,
}

#[derive(Serialize)]
pub(crate) struct WorkerRollup {
    pub(crate) total: usize,
    pub(crate) healthy: usize,
    pub(crate) draining: usize,
    pub(crate) unavailable: usize,
    pub(crate) offline: usize,
    pub(crate) active_leases: u64,
    pub(crate) total_capacity: BTreeMap<String, i64>,
    pub(crate) last_seen_at_ms: Option<u64>,
}

#[derive(Serialize)]
pub(crate) struct InterfaceSummary<'a> {
    pub(crate) name: &'a str,
    pub(crate) queued: usize,
    pub(crate) running: usize,
    pub(crate) oldest_queued_age_ms: u64,
    pub(crate) sessions: usize,
    pub(crate) free_slots: u64,
    pub(crate) offline_workers: usize,
    pub(crate) last_seen_at_ms: Option<u64>,
    pub(crate) policy: Option<InterfacePolicyDto>,
}

#[derive(Serialize)]
pub(crate) struct PoolSummary {
    pub(crate) namespace: String,
    pub(crate) interface: String,
    pub(crate) pool: String,
    pub(crate) sessions: usize,
    pub(crate) free_slots: u64,
    pub(crate) active_leases: usize,
    pub(crate) desired_additional_slots: usize,
}

#[derive(Serialize)]
pub(crate) struct JobsResponse {
    pub(crate) jobs: Vec<JobSummary>,
    pub(crate) total: usize,
    pub(crate) next_page_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) histogram: Option<JobHistogram>,
}

#[derive(Serialize)]
pub(crate) struct JobSummary {
    pub(crate) job_id: String,
    pub(crate) namespace: String,
    pub(crate) state: &'static str,
    pub(crate) durability: &'static str,
    pub(crate) interface_name: String,
    pub(crate) source: Option<String>,
    pub(crate) created_at_ms: u64,
    pub(crate) updated_at_ms: u64,
    pub(crate) duration_ms: Option<u64>,
    pub(crate) current_attempt_id: Option<String>,
    pub(crate) latest_worker_id: Option<String>,
    pub(crate) attempt_count: u32,
    pub(crate) last_error: Option<String>,
    pub(crate) error_code: Option<String>,
    pub(crate) error_retryable: Option<bool>,
    pub(crate) metadata: BTreeMap<String, String>,
}

#[derive(Serialize)]
struct JobDetailResponse<'a> {
    job: JobDetail<'a>,
    attempts: Vec<AttemptSummary<'a>>,
    events: Vec<JobEventSummary<'a>>,
    history_incomplete: bool,
    latest_worker: Option<WorkerSummary>,
}

#[derive(Serialize)]
struct JobDetail<'a> {
    #[serde(flatten)]
    summary: JobSummary,
    demand: Option<&'a Demand>,
    policy: Option<&'a ExecutionPolicy>,
    params_size_bytes: Option<usize>,
    params_preview: Option<String>,
    params_truncated: bool,
    output_preview: Option<InlinePreviewSummary<'a>>,
    inputs: Vec<ObjectRefSummary<'a>>,
    outputs: Vec<ObjectRefSummary<'a>>,
}

#[derive(Serialize)]
struct InlinePreviewSummary<'a> {
    size_bytes: usize,
    content_type: Option<&'a str>,
    preview: Option<String>,
    truncated: bool,
}

#[derive(Serialize)]
struct ObjectRefSummary<'a> {
    kind: &'static str,
    size_bytes: Option<usize>,
    uri: Option<Cow<'a, str>>,
    content_type: Option<&'a str>,
    preview: Option<String>,
    truncated: bool,
    metadata: Cow<'a, Metadata>,
}

#[derive(Serialize)]
struct AttemptSummary<'a> {
    attempt_id: &'a str,
    state: &'static str,
    worker_id: &'a str,
    created_at_ms: u64,
    finished_at_ms: Option<u64>,
    duration_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    handler_duration_ms: Option<u64>,
    last_error: Option<&'a str>,
}

#[derive(Serialize)]
struct JobEventSummary<'a> {
    sequence: u64,
    kind: &'static str,
    created_at_ms: u64,
    payload_size_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt_id: Option<&'a str>,
}

#[derive(Serialize)]
pub(crate) struct WorkerLoadSummary {
    pub(crate) queued: u32,
    pub(crate) running: u32,
    pub(crate) utilization: f64,
    pub(crate) custom: BTreeMap<String, f64>,
}

#[derive(Serialize)]
pub(crate) struct WorkerSummary {
    pub(crate) session_id: String,
    pub(crate) worker_id: String,
    pub(crate) namespace: String,
    pub(crate) pool: String,
    pub(crate) state: &'static str,
    pub(crate) healthy: bool,
    pub(crate) interfaces: Vec<String>,
    pub(crate) attributes: BTreeMap<String, String>,
    pub(crate) total_capacity: BTreeMap<String, i64>,
    pub(crate) max_concurrency: u32,
    pub(crate) active_leases: u32,
    pub(crate) free_slots: u32,
    pub(crate) utilization: f64,
    pub(crate) load: WorkerLoadSummary,
    pub(crate) connected: bool,
    pub(crate) draining: bool,
    pub(crate) connected_at_ms: u64,
    pub(crate) first_seen_ms: u64,
    pub(crate) last_seen_at_ms: u64,
    pub(crate) offline_since_ms: Option<u64>,
    pub(crate) offline_reason: Option<String>,
}

#[derive(Serialize)]
pub(crate) struct WorkersResponse {
    pub(crate) workers: Vec<WorkerSummary>,
    pub(crate) total: usize,
    pub(crate) healthy: usize,
    pub(crate) draining: usize,
    pub(crate) disconnected: usize,
    pub(crate) offline: usize,
}

#[derive(Deserialize)]
pub(crate) struct JobsQuery {
    pub(crate) states: Option<String>,
    pub(crate) interface: Option<String>,
    pub(crate) namespace: Option<String>,
    pub(crate) worker: Option<String>,
    pub(crate) q: Option<String>,
    pub(crate) from_ms: Option<u64>,
    pub(crate) to_ms: Option<u64>,
    pub(crate) window_ms: Option<u64>,
    pub(crate) buckets: Option<usize>,
    pub(crate) limit: Option<usize>,
    pub(crate) offset: Option<usize>,
    pub(crate) page_token: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct NamespaceQuery {
    pub(crate) namespace: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AnalyticsSource {
    Archive,
    Retained,
}

#[derive(Deserialize)]
pub(crate) struct AnalyticsQuery {
    pub(crate) source: AnalyticsSource,
    pub(crate) from_ms: u64,
    pub(crate) to_ms: u64,
    pub(crate) limit: Option<usize>,
    pub(crate) cursor: Option<String>,
    pub(crate) namespace: Option<String>,
}

fn state_name(state: JobState) -> &'static str {
    match state {
        JobState::Queued => "queued",
        JobState::Running => "running",
        JobState::Succeeded => "succeeded",
        JobState::Failed => "failed",
        JobState::Cancelled => "cancelled",
    }
}

pub(crate) fn health_summary(health: Health) -> HealthSummary {
    let (status, message) = match health.journal {
        JournalHealth::Disabled => ("disabled", None),
        JournalHealth::Healthy => ("healthy", None),
        JournalHealth::Unavailable(msg) => ("unavailable", Some(msg)),
    };
    HealthSummary {
        live: health.live,
        ready: health.ready,
        journal: JournalHealthSummary { status, message },
    }
}

pub(crate) fn worker_rollup(w: WorkerStats) -> WorkerRollup {
    WorkerRollup {
        total: w.total,
        healthy: w.healthy,
        draining: w.draining,
        unavailable: w.total.saturating_sub(w.healthy),
        offline: w.offline,
        active_leases: w.active_leases,
        total_capacity: w.total_capacity,
        last_seen_at_ms: w.last_seen_at_ms,
    }
}

pub(crate) fn job_summary(mut job: JobView) -> JobSummary {
    for value in job.metadata.values_mut() {
        if anyserve_client::is_direct_uri(value) {
            *value = anyserve_client::redact_direct_uri(value);
        }
    }
    let duration_ms = job
        .state
        .is_terminal()
        .then(|| job.updated_at_ms.saturating_sub(job.created_at_ms));
    let source = metadata_value(&job.metadata, "source");
    let (last_error, error_code, error_retryable) = match job.error {
        Some(e) => (Some(e.message), Some(e.code), Some(e.retryable)),
        None => (None, None, None),
    };
    JobSummary {
        job_id: job.job_id,
        namespace: job.namespace,
        state: state_name(job.state),
        durability: match job.durability {
            Durability::Durable => "durable",
            Durability::Ephemeral => "ephemeral",
        },
        interface_name: job.interface,
        source,
        created_at_ms: job.created_at_ms,
        updated_at_ms: job.updated_at_ms,
        duration_ms,
        current_attempt_id: job.current_attempt_id,
        latest_worker_id: job.current_worker_id,
        attempt_count: job.attempt_count,
        last_error,
        error_code,
        error_retryable,
        metadata: job.metadata,
    }
}

pub(crate) fn worker_summary(w: WorkerView) -> WorkerSummary {
    let offline = w.offline_since_ms.is_some();
    let healthy = !offline && w.connected && !w.draining;
    let state = if offline {
        "offline"
    } else if !w.connected {
        "disconnected"
    } else if w.draining {
        "draining"
    } else {
        "healthy"
    };
    WorkerSummary {
        session_id: w.session_id,
        worker_id: w.worker_id,
        namespace: w.namespace,
        pool: w.pool,
        state,
        healthy,
        interfaces: w.interfaces,
        attributes: w.attributes,
        total_capacity: w.total_capacity,
        max_concurrency: w.max_concurrency,
        active_leases: w.active_leases,
        free_slots: w.free_slots,
        utilization: w.load.utilization,
        load: WorkerLoadSummary {
            queued: w.load.queued,
            running: w.load.running,
            utilization: w.load.utilization,
            custom: w.load.custom,
        },
        connected: w.connected,
        draining: w.draining,
        connected_at_ms: w.connected_at_ms,
        first_seen_ms: w.first_seen_ms,
        last_seen_at_ms: w.last_seen_ms,
        offline_since_ms: w.offline_since_ms,
        offline_reason: w.offline_reason,
    }
}

pub(crate) fn job_detail_response(
    preview: JobPreview,
    lookup_worker: impl FnOnce(&str, &str) -> Option<WorkerView>,
) -> Response {
    let JobPreview {
        job,
        spec,
        events,
        outputs,
    } = preview;
    let attempts = attempts_from_events(&events);
    let incomplete = attempts.len() < job.attempt_count as usize
        || events
            .first()
            .is_some_and(|e| !matches!(e.kind, EventKind::Accepted));
    let latest_worker = job
        .current_worker_id
        .as_deref()
        .or_else(|| attempts.last().map(|a| a.worker_id))
        .and_then(|id| lookup_worker(&job.namespace, id))
        .map(worker_summary);
    let output_preview = build_output_preview(&events, &outputs);
    let event_summaries = events.iter().map(event_summary).collect();
    let output_summaries = outputs.iter().map(object_preview_summary).collect();
    let (demand, policy, params_size_bytes, params_preview, params_truncated, inputs) =
        match spec.as_deref() {
            Some(spec) => (
                Some(&spec.demand),
                Some(&spec.policy),
                Some(spec.params.len()),
                inline_preview(&spec.params),
                spec.params.len() > PREVIEW_LIMIT,
                spec.inputs.iter().map(object_ref_summary).collect(),
            ),
            None => (None, None, None, None, false, Vec::new()),
        };
    json_response(&JobDetailResponse {
        job: JobDetail {
            summary: job_summary(job),
            demand,
            policy,
            params_size_bytes,
            params_preview,
            params_truncated,
            inputs,
            outputs: output_summaries,
            output_preview,
        },
        attempts,
        events: event_summaries,
        history_incomplete: incomplete,
        latest_worker,
    })
}

fn attempts_from_events(events: &[ExecutionEvent]) -> Vec<AttemptSummary<'_>> {
    let mut attempts = Vec::new();
    let mut index: HashMap<&str, usize> = HashMap::new();
    for ev in events {
        match &ev.kind {
            EventKind::Assigned { worker_id, .. } => {
                if let Some(id) = ev.attempt_id.as_deref() {
                    index.insert(id, attempts.len());
                    attempts.push(AttemptSummary {
                        attempt_id: id,
                        state: "assigned",
                        worker_id: worker_id.as_str(),
                        created_at_ms: ev.at_ms,
                        finished_at_ms: None,
                        duration_ms: None,
                        handler_duration_ms: None,
                        last_error: None,
                    });
                }
            }
            EventKind::AttemptRestarted {
                previous_attempt_id,
                reason,
            } => {
                if let Some(&idx) = index.get(previous_attempt_id.as_str()) {
                    let a = &mut attempts[idx];
                    a.state = "restarted";
                    a.finished_at_ms = Some(ev.at_ms);
                    a.duration_ms = Some(ev.at_ms.saturating_sub(a.created_at_ms));
                    a.last_error = Some(reason.message.as_str());
                }
            }
            EventKind::Finished {
                state,
                error,
                handler_duration_ms,
                ..
            } => {
                if let Some(id) = ev.attempt_id.as_deref()
                    && let Some(&idx) = index.get(id)
                {
                    let a = &mut attempts[idx];
                    a.state = state_name(*state);
                    a.finished_at_ms = Some(ev.at_ms);
                    a.duration_ms = Some(ev.at_ms.saturating_sub(a.created_at_ms));
                    a.last_error = error.as_ref().map(|e| e.message.as_str());
                    a.handler_duration_ms = *handler_duration_ms;
                }
            }
            _ => {}
        }
    }
    attempts
}

fn event_summary(ev: &ExecutionEvent) -> JobEventSummary<'_> {
    let (kind, payload_size_bytes) = match &ev.kind {
        EventKind::Accepted => ("accepted", 0),
        EventKind::Assigned { .. } => ("assigned", 0),
        EventKind::Output { data, progress, .. } => {
            (if *progress { "progress" } else { "output" }, data.len())
        }
        EventKind::AttemptRestarted { .. } => ("attempt_restarted", 0),
        EventKind::Finished { .. } => ("finished", 0),
    };
    JobEventSummary {
        sequence: ev.sequence,
        kind,
        created_at_ms: ev.at_ms,
        payload_size_bytes,
        attempt_id: ev.attempt_id.as_deref(),
    }
}

fn redact_metadata(meta: &Metadata) -> Cow<'_, Metadata> {
    if !meta.values().any(|v| anyserve_client::is_direct_uri(v)) {
        return Cow::Borrowed(meta);
    }
    Cow::Owned(
        meta.iter()
            .map(|(k, v)| {
                let val = if anyserve_client::is_direct_uri(v) {
                    anyserve_client::redact_direct_uri(v)
                } else {
                    v.clone()
                };
                (k.clone(), val)
            })
            .collect(),
    )
}

fn object_ref_summary(value: &Object) -> ObjectRefSummary<'_> {
    match value {
        Object::Inline { data, metadata } => ObjectRefSummary {
            kind: "inline",
            size_bytes: Some(data.len()),
            uri: None,
            content_type: metadata_str(metadata, "content_type"),
            preview: inline_preview(data),
            truncated: data.len() > PREVIEW_LIMIT,
            metadata: redact_metadata(metadata),
        },
        Object::Uri { uri, metadata } => ObjectRefSummary {
            kind: "uri",
            size_bytes: None,
            uri: Some(if anyserve_client::is_direct_uri(uri) {
                Cow::Owned(anyserve_client::redact_direct_uri(uri))
            } else {
                Cow::Borrowed(uri.as_str())
            }),
            content_type: metadata_str(metadata, "content_type"),
            preview: None,
            truncated: false,
            metadata: redact_metadata(metadata),
        },
    }
}

fn object_preview_summary(value: &ObjectPreview) -> ObjectRefSummary<'_> {
    let mut s = object_ref_summary(&value.prefix);
    s.size_bytes = value.size_bytes;
    s.truncated = value.size_bytes.is_some_and(|n| n > PREVIEW_LIMIT);
    s
}

fn build_output_preview<'a>(
    events: &'a [ExecutionEvent],
    outputs: &'a [ObjectPreview],
) -> Option<InlinePreviewSummary<'a>> {
    let (mut size, mut content_type, mut has_frames) = (0usize, None, false);
    let mut preview = Vec::new();
    let mut append = |data: &[u8], metadata: &'a Metadata, orig_size: usize| {
        size = size.saturating_add(orig_size);
        if content_type.is_none() {
            content_type = metadata_str(metadata, "content_type");
        }
        let rem = PREVIEW_LIMIT.saturating_sub(preview.len());
        if rem > 0 && !data.is_empty() {
            preview.extend_from_slice(&data[..data.len().min(rem)]);
        }
    };
    for ev in events {
        if let EventKind::Output {
            data,
            metadata,
            progress: false,
        } = &ev.kind
        {
            has_frames = true;
            append(data, metadata, data.len());
        }
    }
    if !has_frames {
        for out in outputs {
            if let Object::Inline { data, metadata } = &out.prefix {
                append(data, metadata, out.size_bytes.unwrap_or(data.len()));
            }
        }
    }
    (size > 0).then(|| InlinePreviewSummary {
        size_bytes: size,
        content_type,
        preview: inline_preview(&preview),
        truncated: size > PREVIEW_LIMIT,
    })
}

fn inline_preview(bytes: &[u8]) -> Option<String> {
    if bytes.is_empty() {
        return None;
    }
    let sample = &bytes[..bytes.len().min(512)];
    let binary = sample
        .iter()
        .filter(|b| matches!(b, 0..=8 | 11..=12 | 14..=31))
        .count();
    if binary * 10 > sample.len() {
        return None;
    }
    Some(
        String::from_utf8_lossy(&bytes[..bytes.len().min(PREVIEW_LIMIT)])
            .trim()
            .to_owned(),
    )
}

fn metadata_str<'a>(metadata: &'a Metadata, key: &str) -> Option<&'a str> {
    metadata
        .get(key)
        .map(String::as_str)
        .filter(|v| !v.trim().is_empty())
}

fn metadata_value(metadata: &Metadata, key: &str) -> Option<String> {
    metadata_str(metadata, key).map(str::to_owned)
}
