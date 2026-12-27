//! Stable types of the execution runtime API.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures::Stream;
use serde::{Deserialize, Serialize};

use crate::auth::DEFAULT_NAMESPACE;
use crate::error::RuntimeError;

pub type Metadata = BTreeMap<String, String>;
pub type Capacity = BTreeMap<String, i64>;

pub(crate) fn metadata_bytes(metadata: &Metadata) -> usize {
    metadata.iter().map(|(k, v)| k.len() + v.len()).sum()
}

/// Transport metadata keys excluded from the idempotency fingerprint.
pub const IDENTITY_EXCLUDED_METADATA_KEYS: &[&str] =
    &["traceparent", "tracestate", "baggage", "x-request-id"];
pub const OBJECT_SHA256_METADATA_KEY: &str = "anyserve.sha256";
pub const OBJECT_SIZE_METADATA_KEY: &str = "anyserve.size_bytes";
pub const MAX_INTERFACE_BYTES: usize = 64;
pub const MAX_ERROR_CODE_BYTES: usize = 128;
pub const MAX_ERROR_MESSAGE_BYTES: usize = 4096;
pub const INSPECTION_PREVIEW_BYTES: usize = 4 * 1024;

pub fn truncate_utf8(mut s: String, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s.truncate(end);
    s
}

pub fn is_valid_interface_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_INTERFACE_BYTES
        && name
            .bytes()
            .all(|b| !b.is_ascii_control() && !b.is_ascii_whitespace())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Object {
    Inline { data: Bytes, metadata: Metadata },
    Uri { uri: String, metadata: Metadata },
}

impl Object {
    pub fn inline(data: impl Into<Bytes>) -> Self {
        Self::Inline {
            data: data.into(),
            metadata: Metadata::new(),
        }
    }

    pub fn metadata(&self) -> &Metadata {
        match self {
            Self::Inline { metadata, .. } | Self::Uri { metadata, .. } => metadata,
        }
    }

    pub fn inline_len(&self) -> usize {
        match self {
            Self::Inline { data, .. } => data.len(),
            Self::Uri { uri, .. } => uri.len(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Demand {
    pub interface: String,
    pub required_attributes: Metadata,
    pub preferred_attributes: Metadata,
    pub required_capacity: Capacity,
    #[serde(default)]
    pub affinity_key: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Durability {
    Ephemeral,
    Durable,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionPolicy {
    pub durability: Option<Durability>,
    pub priority: u32,
    pub queue_timeout: Option<Duration>,
    pub execution_timeout: Option<Duration>,
    pub total_timeout: Option<Duration>,
    pub spillover_after: Option<Duration>,
    pub max_attempts: Option<u32>,
    #[serde(default)]
    pub fairness_key: String,
    #[serde(default)]
    pub concurrency_key: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JobSpec {
    pub demand: Demand,
    pub inputs: Vec<Object>,
    pub params: Bytes,
    pub policy: ExecutionPolicy,
    pub metadata: Metadata,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ConflictPolicy {
    #[default]
    UseExisting,
    Fail,
}

#[derive(Clone, Debug, Default)]
pub struct SubmitRequest {
    pub namespace: Option<String>,
    pub job_id: Option<String>,
    pub conflict: ConflictPolicy,
    pub spec: JobSpec,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum InputMode {
    #[default]
    Complete,
    Streaming,
}

#[derive(Clone, Debug, Default)]
pub struct InvokeRequest {
    pub namespace: Option<String>,
    pub spec: JobSpec,
    pub input: InputMode,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubmitOutcome {
    pub job: JobView,
    pub created: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum JobState {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl JobState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorInfo {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

impl ErrorInfo {
    pub fn new(code: &str, message: impl Into<String>, retryable: bool) -> Self {
        Self::bounded(code.to_string(), message.into(), retryable)
    }

    pub fn bounded(code: String, message: String, retryable: bool) -> Self {
        Self {
            code: truncate_utf8(code, MAX_ERROR_CODE_BYTES),
            message: truncate_utf8(message, MAX_ERROR_MESSAGE_BYTES),
            retryable,
        }
    }
}

pub mod codes {
    pub const QUEUE_TIMEOUT: &str = "queue_timeout";
    pub const EXECUTION_TIMEOUT: &str = "execution_timeout";
    pub const TOTAL_TIMEOUT: &str = "total_timeout";
    pub const CANCELLED: &str = "cancelled";
    pub const WORKER_FAILED: &str = "worker_failed";
    pub const WORKER_LOST: &str = "worker_lost";
    pub const WORKER_REJECTED: &str = "worker_rejected";
    pub const WORKER_PREEMPTED: &str = "worker_preempted";
    pub const ATTEMPTS_EXHAUSTED: &str = "attempts_exhausted";
    pub const OUTPUT_INTERRUPTED: &str = "output_interrupted";
    pub const OUTPUT_TOO_LARGE: &str = "output_too_large";
    pub const CONSUMER_STALLED: &str = "consumer_stalled";
    pub const RECOVERED: &str = "control_plane_restarted";
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobView {
    pub job_id: String,
    pub namespace: String,
    pub state: JobState,
    pub durability: Durability,
    pub interface: String,
    pub attempt_count: u32,
    pub current_attempt_id: Option<String>,
    pub current_worker_id: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub error: Option<ErrorInfo>,
    pub outputs: Option<Vec<Object>>,
    pub metadata: Metadata,
    pub spec_hash: String,
}

#[derive(Clone, Debug)]
pub struct JobInspection {
    pub job: JobView,
    pub spec: Option<Arc<JobSpec>>,
    pub events: Vec<ExecutionEvent>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectPreview {
    pub prefix: Object,
    pub size_bytes: Option<usize>,
}

impl From<&Object> for ObjectPreview {
    fn from(object: &Object) -> Self {
        match object {
            Object::Inline { data, metadata } => Self {
                prefix: Object::Inline {
                    data: Bytes::copy_from_slice(&data[..data.len().min(INSPECTION_PREVIEW_BYTES)]),
                    metadata: metadata.clone(),
                },
                size_bytes: Some(data.len()),
            },
            Object::Uri { .. } => Self {
                prefix: object.clone(),
                size_bytes: None,
            },
        }
    }
}

#[derive(Clone, Debug)]
pub struct JobPreview {
    pub job: JobView,
    pub spec: Option<Arc<JobSpec>>,
    pub events: Vec<ExecutionEvent>,
    pub outputs: Vec<ObjectPreview>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionEvent {
    pub job_id: String,
    pub sequence: u64,
    pub attempt_id: Option<String>,
    pub at_ms: u64,
    pub kind: EventKind,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EventKind {
    Accepted,
    Assigned {
        worker_id: String,
        attempt_number: u32,
    },
    Output {
        data: Bytes,
        metadata: Metadata,
        progress: bool,
    },
    AttemptRestarted {
        previous_attempt_id: String,
        reason: ErrorInfo,
    },
    Finished {
        state: JobState,
        outputs: Vec<Object>,
        error: Option<ErrorInfo>,
        handler_duration_ms: Option<u64>,
    },
}

enum EventStreamInner {
    Live(super::LogFollowStream),
    Cold(Pin<Box<dyn Stream<Item = Result<ExecutionEvent, RuntimeError>> + Send>>),
}

pub struct EventStream {
    inner: EventStreamInner,
}

impl EventStream {
    pub(crate) fn live(inner: super::LogFollowStream) -> Self {
        Self {
            inner: EventStreamInner::Live(inner),
        }
    }

    pub(crate) fn cold(
        inner: impl Stream<Item = Result<ExecutionEvent, RuntimeError>> + Send + 'static,
    ) -> Self {
        Self {
            inner: EventStreamInner::Cold(Box::pin(inner)),
        }
    }

    pub(crate) fn poll_next_proto(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<anyserve_proto::v2::ExecutionEvent, RuntimeError>>> {
        match &mut self.inner {
            EventStreamInner::Live(live) => live
                .poll_next_entry(cx)
                .map(|opt| opt.map(|res| res.map(|e| e.into_proto(live.job_id())))),
            EventStreamInner::Cold(cold) => cold
                .as_mut()
                .poll_next(cx)
                .map(|opt| opt.map(|res| res.map(crate::client_service::event_to_proto))),
        }
    }
}

impl Stream for EventStream {
    type Item = Result<ExecutionEvent, RuntimeError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match &mut self.inner {
            EventStreamInner::Live(live) => Pin::new(live).poll_next(cx),
            EventStreamInner::Cold(cold) => cold.as_mut().poll_next(cx),
        }
    }
}

pub struct Execution {
    pub(crate) job_id: String,
    pub(crate) events: EventStream,
    pub(crate) input: Option<InputSink>,
    pub(crate) _guard: super::CancelOnDrop,
}

impl Execution {
    pub fn job_id(&self) -> &str {
        &self.job_id
    }

    pub fn take_input(&mut self) -> Option<InputSink> {
        self.input.take()
    }

    pub(crate) fn poll_next_proto(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<anyserve_proto::v2::ExecutionEvent, RuntimeError>>> {
        self.events.poll_next_proto(cx)
    }
}

impl Stream for Execution {
    type Item = Result<ExecutionEvent, RuntimeError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.events).poll_next(cx)
    }
}

#[derive(Clone)]
pub struct InputSink {
    pub(crate) log: Arc<crate::runtime::events::InputLog>,
}

impl InputSink {
    pub async fn send(&self, data: Bytes, metadata: Metadata) -> Result<(), RuntimeError> {
        self.log.push(data, metadata)
    }

    pub async fn finish(&self) -> Result<(), RuntimeError> {
        self.log.finish();
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JobFilter {
    pub states: Vec<JobState>,
    pub interface: Option<String>,
    pub namespace: Option<String>,
    pub limit: usize,
    pub page_token: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JobPage {
    pub jobs: Vec<JobView>,
    pub next_page_token: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JobQuery {
    pub states: Vec<JobState>,
    pub interface: Option<String>,
    pub namespace: Option<String>,
    pub worker_id: Option<String>,
    pub search: Option<String>,
    pub from_ms: Option<u64>,
    pub to_ms: Option<u64>,
    pub limit: usize,
    pub page_token: Option<String>,
    pub histogram_buckets: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct JobHistogramBucket {
    pub start_ms: u64,
    pub end_ms: u64,
    pub active: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub cancelled: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct JobHistogram {
    pub start_ms: u64,
    pub end_ms: u64,
    pub bucket_ms: u64,
    pub buckets: Vec<JobHistogramBucket>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JobQueryResult {
    pub jobs: Vec<JobView>,
    pub total: usize,
    pub next_page_token: Option<String>,
    pub histogram: Option<JobHistogram>,
}

#[derive(Clone, Debug, Default)]
pub struct JobScan {
    pub archived: bool,
    pub from_ms: u64,
    pub to_ms: u64,
    pub limit: usize,
    pub cursor: Option<String>,
    pub namespace: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct WorkerLoad {
    pub queued: u32,
    pub running: u32,
    pub utilization: f64,
    pub custom: BTreeMap<String, f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WorkerView {
    pub session_id: String,
    pub worker_id: String,
    pub namespace: String,
    pub pool: String,
    pub interfaces: Vec<String>,
    pub attributes: Metadata,
    pub total_capacity: Capacity,
    pub max_concurrency: u32,
    pub active_leases: u32,
    pub free_slots: u32,
    pub load: WorkerLoad,
    pub draining: bool,
    pub connected: bool,
    pub connected_at_ms: u64,
    pub last_seen_ms: u64,
    pub first_seen_ms: u64,
    pub offline_since_ms: Option<u64>,
    pub offline_reason: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerRecord {
    pub namespace: String,
    pub worker_id: String,
    pub pool: String,
    pub interfaces: Vec<String>,
    pub attributes: Metadata,
    pub total_capacity: Capacity,
    pub max_concurrency: u32,
    pub first_seen_ms: u64,
    pub last_seen_ms: u64,
    pub last_session_id: String,
    pub last_connected_at_ms: u64,
    pub offline_since_ms: Option<u64>,
    pub offline_reason: Option<String>,
}

impl WorkerRecord {
    pub fn updated_at_ms(&self) -> u64 {
        self.offline_since_ms
            .unwrap_or(0)
            .max(self.last_seen_ms)
            .max(self.last_connected_at_ms)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JournalHealth {
    Disabled,
    Healthy,
    Unavailable(String),
}

impl JournalHealth {
    pub fn merge(&mut self, other: &Self) {
        if matches!(other, Self::Unavailable(_)) {
            *self = other.clone();
        } else if matches!(self, Self::Disabled) && matches!(other, Self::Healthy) {
            *self = Self::Healthy;
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Health {
    pub live: bool,
    pub ready: bool,
    pub journal: JournalHealth,
}

impl Health {
    pub fn merge(&mut self, other: &Self) {
        self.live |= other.live;
        self.ready |= other.ready;
        self.journal.merge(&other.journal);
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InterfaceStats {
    pub queued: usize,
    pub running: usize,
    pub oldest_queued_age_ms: u64,
    pub sessions: usize,
    pub free_slots: u64,
    pub offline_workers: usize,
    pub last_seen_at_ms: Option<u64>,
}

impl InterfaceStats {
    pub fn merge(&mut self, other: &Self) {
        self.queued += other.queued;
        self.running += other.running;
        self.oldest_queued_age_ms = self.oldest_queued_age_ms.max(other.oldest_queued_age_ms);
        self.sessions += other.sessions;
        self.free_slots += other.free_slots;
        self.offline_workers += other.offline_workers;
        self.last_seen_at_ms = self.last_seen_at_ms.max(other.last_seen_at_ms);
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PoolStats {
    pub sessions: usize,
    pub free_slots: u64,
    pub active_leases: usize,
    pub desired_additional_slots: usize,
}

impl PoolStats {
    pub fn merge(&mut self, other: &Self) {
        self.sessions += other.sessions;
        self.free_slots += other.free_slots;
        self.active_leases += other.active_leases;
        self.desired_additional_slots += other.desired_additional_slots;
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct JournalStats {
    pub pending_ops: usize,
    pub committed_batches: u64,
    pub committed_ops: u64,
    pub last_batch_size: usize,
    pub last_commit_micros: u64,
}

impl JournalStats {
    pub fn merge(&mut self, other: &Self) {
        self.pending_ops += other.pending_ops;
        self.committed_batches += other.committed_batches;
        self.committed_ops += other.committed_ops;
        self.last_batch_size = self.last_batch_size.max(other.last_batch_size);
        self.last_commit_micros = self.last_commit_micros.max(other.last_commit_micros);
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkerStats {
    pub total: usize,
    pub healthy: usize,
    pub draining: usize,
    pub active_leases: u64,
    pub total_capacity: Capacity,
    pub last_seen_at_ms: Option<u64>,
    pub offline: usize,
}

impl WorkerStats {
    pub fn merge(&mut self, other: &Self) {
        self.total += other.total;
        self.healthy += other.healthy;
        self.draining += other.draining;
        self.active_leases += other.active_leases;
        self.offline += other.offline;
        for (key, value) in &other.total_capacity {
            *self.total_capacity.entry(key.clone()).or_default() += *value;
        }
        self.last_seen_at_ms = self.last_seen_at_ms.max(other.last_seen_at_ms);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeSnapshot {
    pub health: Health,
    pub stats: RuntimeStats,
    pub workers: WorkerStats,
}

impl RuntimeSnapshot {
    pub fn merge(&mut self, other: &Self) {
        self.health.merge(&other.health);
        self.stats.merge(&other.stats);
        self.workers.merge(&other.workers);
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuntimeStats {
    pub generation: u64,
    pub queued: usize,
    pub running: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub cancelled: usize,
    pub retained_jobs: usize,
    pub sessions: usize,
    pub interfaces: BTreeMap<String, InterfaceStats>,
    pub pools: BTreeMap<(String, String, String), PoolStats>,
    pub journal: Option<JournalStats>,
    pub input_bytes: u64,
    pub result_bytes: u64,
    pub event_bytes: u64,
    pub jobs_submitted_total: u64,
    pub jobs_succeeded_total: u64,
    pub jobs_failed_total: u64,
    pub jobs_cancelled_total: u64,
    pub attempts_started_total: u64,
}

impl RuntimeStats {
    pub fn merge(&mut self, other: &Self) {
        self.generation = self.generation.max(other.generation);
        self.queued += other.queued;
        self.running += other.running;
        self.succeeded += other.succeeded;
        self.failed += other.failed;
        self.cancelled += other.cancelled;
        self.retained_jobs += other.retained_jobs;
        self.sessions += other.sessions;
        self.input_bytes += other.input_bytes;
        self.result_bytes += other.result_bytes;
        self.event_bytes += other.event_bytes;
        self.jobs_submitted_total += other.jobs_submitted_total;
        self.jobs_succeeded_total += other.jobs_succeeded_total;
        self.jobs_failed_total += other.jobs_failed_total;
        self.jobs_cancelled_total += other.jobs_cancelled_total;
        self.attempts_started_total += other.attempts_started_total;
        match (self.journal.as_mut(), &other.journal) {
            (Some(l), Some(r)) => l.merge(r),
            (None, Some(r)) => self.journal = Some(r.clone()),
            _ => {}
        }
        for (k, v) in &other.interfaces {
            self.interfaces.entry(k.clone()).or_default().merge(v);
        }
        for (k, v) in &other.pools {
            self.pools.entry(k.clone()).or_default().merge(v);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub max_control_message_bytes: u32,
    pub max_chunk_bytes: u32,
    pub attempt_window_bytes: u32,
    pub assign_inline_limit: u32,
    pub max_inline_object_bytes: u64,
    pub max_inline_total_bytes: u64,
    pub max_metadata_bytes: u32,
    pub max_objects: u32,
    pub max_identifier_bytes: u32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_control_message_bytes: 256 * 1024,
            max_chunk_bytes: 64 * 1024,
            attempt_window_bytes: 4 * 1024 * 1024,
            assign_inline_limit: 64 * 1024,
            max_inline_object_bytes: 16 * 1024 * 1024,
            max_inline_total_bytes: 32 * 1024 * 1024,
            max_metadata_bytes: 32 * 1024,
            max_objects: 1_024,
            max_identifier_bytes: 256,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolTier {
    pub pool: String,
    pub spillover_after: Duration,
    pub reconnect_grace: Option<Duration>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InterfacePolicy {
    pub max_queue: Option<usize>,
    pub queue_timeout: Option<Duration>,
    pub max_in_flight_per_key: Option<usize>,
    pub pool_tiers: Vec<PoolTier>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveRuntimeSettings {
    pub heartbeat_interval: Duration,
    pub heartbeat_timeout: Duration,
    pub reconnect_grace: Option<Duration>,
    pub default_max_attempts: u32,
    pub default_initial_backoff: Duration,
    pub default_max_backoff: Duration,
    pub default_max_queue: usize,
    pub default_max_in_flight_per_key: Option<usize>,
    pub max_pending_jobs: usize,
    pub consumer_stall_timeout: Duration,
    pub cancel_grace: Duration,
    pub terminal_retention: Duration,
    pub max_terminal_jobs: usize,
    pub max_sessions: usize,
    pub interfaces: BTreeMap<String, InterfacePolicy>,
}

impl LiveRuntimeSettings {
    pub fn from_config(c: &RuntimeConfig) -> Self {
        Self {
            heartbeat_interval: c.heartbeat_interval,
            heartbeat_timeout: c.heartbeat_timeout,
            reconnect_grace: c.reconnect_grace,
            default_max_attempts: c.default_max_attempts,
            default_initial_backoff: c.default_initial_backoff,
            default_max_backoff: c.default_max_backoff,
            default_max_queue: c.default_max_queue,
            default_max_in_flight_per_key: c.default_max_in_flight_per_key,
            max_pending_jobs: c.max_pending_jobs,
            consumer_stall_timeout: c.consumer_stall_timeout,
            cancel_grace: c.cancel_grace,
            terminal_retention: c.terminal_retention,
            max_terminal_jobs: c.max_terminal_jobs,
            max_sessions: c.max_sessions,
            interfaces: c.interfaces.clone(),
        }
    }

    pub fn validate(&self, max_attempts_limit: u32) -> Result<(), RuntimeError> {
        fn range<T: PartialOrd + std::fmt::Display>(
            name: impl std::fmt::Display,
            v: T,
            min: T,
            max: T,
        ) -> Result<(), RuntimeError> {
            (v >= min && v <= max).then_some(()).ok_or_else(|| {
                RuntimeError::invalid(format!("{name} must be between {min} and {max}"))
            })
        }
        fn dur(
            name: impl std::fmt::Display,
            v: Duration,
            min: Duration,
            max: Duration,
        ) -> Result<(), RuntimeError> {
            (v >= min && v <= max).then_some(()).ok_or_else(|| {
                RuntimeError::invalid(format!(
                    "{name} must be between {} and {}",
                    min.as_millis(),
                    max.as_millis()
                ))
            })
        }
        range(
            "default_max_attempts",
            self.default_max_attempts,
            1,
            max_attempts_limit.max(1),
        )?;
        dur(
            "heartbeat_interval_ms",
            self.heartbeat_interval,
            Duration::from_millis(500),
            Duration::from_secs(300),
        )?;
        if self.heartbeat_timeout <= self.heartbeat_interval
            || self.heartbeat_timeout > Duration::from_secs(900)
        {
            return Err(RuntimeError::invalid(
                "heartbeat_timeout_ms must be greater than heartbeat_interval_ms and at most 900000",
            ));
        }
        if let Some(g) = self.reconnect_grace {
            dur(
                "reconnect_grace_ms",
                g,
                Duration::from_millis(100),
                Duration::from_secs(900),
            )?;
        }
        dur(
            "default_initial_backoff_ms",
            self.default_initial_backoff,
            Duration::from_millis(10),
            Duration::from_secs(60),
        )?;
        if self.default_max_backoff < self.default_initial_backoff
            || self.default_max_backoff > Duration::from_secs(600)
        {
            return Err(RuntimeError::invalid(
                "default_max_backoff_ms must be >= default_initial_backoff_ms and at most 600000",
            ));
        }
        range("default_max_queue", self.default_max_queue, 1, 1_000_000)?;
        if let Some(c) = self.default_max_in_flight_per_key {
            range("default_max_in_flight_per_key", c, 1, 1_000_000)?;
        }
        range("max_pending_jobs", self.max_pending_jobs, 1, 1_000_000)?;
        range("max_terminal_jobs", self.max_terminal_jobs, 0, 1_000_000)?;
        dur(
            "terminal_retention_secs",
            self.terminal_retention,
            Duration::ZERO,
            Duration::from_secs(365 * 24 * 3600),
        )?;
        dur(
            "consumer_stall_timeout_ms",
            self.consumer_stall_timeout,
            Duration::from_secs(1),
            Duration::from_secs(600),
        )?;
        dur(
            "cancel_grace_ms",
            self.cancel_grace,
            Duration::from_secs(1),
            Duration::from_secs(300),
        )?;
        range("max_sessions", self.max_sessions, 1, 100_000)?;
        if self.interfaces.len() > 256 {
            return Err(RuntimeError::invalid(
                "at most 256 interface policy overrides are supported",
            ));
        }
        for (iface, policy) in &self.interfaces {
            if !is_valid_interface_name(iface) {
                return Err(RuntimeError::invalid(format!(
                    "interface '{iface}' must be 1..={MAX_INTERFACE_BYTES} bytes with no ASCII whitespace or control characters"
                )));
            }
            if let Some(q) = policy.max_queue {
                range(
                    format_args!("interface '{iface}' max_queue"),
                    q,
                    1,
                    1_000_000,
                )?;
            }
            if let Some(qt) = policy.queue_timeout {
                dur(
                    format_args!("interface '{iface}' queue_timeout_ms"),
                    qt,
                    Duration::from_millis(1),
                    Duration::from_secs(31 * 24 * 3600),
                )?;
            }
            if let Some(c) = policy.max_in_flight_per_key {
                range(
                    format_args!("interface '{iface}' max_in_flight_per_key"),
                    c,
                    1,
                    1_000_000,
                )?;
            }
            if policy.pool_tiers.len() > 32 {
                return Err(RuntimeError::invalid(format!(
                    "interface '{iface}' may define at most 32 pool tiers"
                )));
            }
            let mut seen = ahash::AHashSet::new();
            for tier in &policy.pool_tiers {
                if tier.pool.len() > 256 || tier.pool.bytes().any(|b| b.is_ascii_control()) {
                    return Err(RuntimeError::invalid(format!(
                        "interface '{iface}' pool name is invalid"
                    )));
                }
                if !seen.insert(tier.pool.as_str()) {
                    return Err(RuntimeError::invalid(format!(
                        "interface '{iface}' has duplicate pool tier '{}'",
                        tier.pool
                    )));
                }
                dur(
                    format_args!("interface '{iface}' spillover_after_ms"),
                    tier.spillover_after,
                    Duration::ZERO,
                    Duration::from_secs(24 * 3600),
                )?;
                if let Some(g) = tier.reconnect_grace {
                    dur(
                        format_args!("interface '{iface}' tier reconnect_grace_ms"),
                        g,
                        Duration::from_millis(100),
                        Duration::from_secs(900),
                    )?;
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NamespaceQuotaOverride {
    pub prefix: String,
    pub max_sessions_per_namespace: Option<usize>,
    pub max_pending_jobs_per_namespace: Option<usize>,
    pub max_interfaces_per_namespace: Option<usize>,
    pub max_total_sessions: Option<usize>,
    pub max_total_pending_jobs: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResolvedNamespaceQuotas<'a> {
    pub matched_prefix: Option<&'a str>,
    pub max_sessions_per_namespace: Option<usize>,
    pub max_pending_jobs_per_namespace: Option<usize>,
    pub max_interfaces_per_namespace: Option<usize>,
    pub max_total_sessions: Option<usize>,
    pub max_total_pending_jobs: Option<usize>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TenantQuotas {
    pub max_sessions_per_namespace: Option<usize>,
    pub max_pending_jobs_per_namespace: Option<usize>,
    pub max_interfaces_per_namespace: Option<usize>,
    pub prefix_overrides: Vec<NamespaceQuotaOverride>,
}

impl TenantQuotas {
    pub fn resolve_for(&self, namespace: &str) -> ResolvedNamespaceQuotas<'_> {
        let matched = self
            .prefix_overrides
            .iter()
            .filter(|e| !e.prefix.is_empty() && namespace.starts_with(e.prefix.as_str()))
            .max_by_key(|e| e.prefix.len());
        ResolvedNamespaceQuotas {
            matched_prefix: matched.map(|e| e.prefix.as_str()),
            max_sessions_per_namespace: matched
                .and_then(|e| e.max_sessions_per_namespace)
                .or(self.max_sessions_per_namespace),
            max_pending_jobs_per_namespace: matched
                .and_then(|e| e.max_pending_jobs_per_namespace)
                .or(self.max_pending_jobs_per_namespace),
            max_interfaces_per_namespace: matched
                .and_then(|e| e.max_interfaces_per_namespace)
                .or(self.max_interfaces_per_namespace),
            max_total_sessions: matched.and_then(|e| e.max_total_sessions),
            max_total_pending_jobs: matched.and_then(|e| e.max_total_pending_jobs),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub heartbeat_interval: Duration,
    pub heartbeat_timeout: Duration,
    pub reconnect_grace: Option<Duration>,
    pub default_max_attempts: u32,
    pub max_attempts_limit: u32,
    pub default_initial_backoff: Duration,
    pub default_max_backoff: Duration,
    pub priority_levels: u32,
    pub default_max_queue: usize,
    pub default_max_in_flight_per_key: Option<usize>,
    pub max_pending_jobs: usize,
    pub max_pending_bytes: u64,
    pub interfaces: BTreeMap<String, InterfacePolicy>,
    pub consumer_stall_timeout: Duration,
    pub cancel_grace: Duration,
    pub terminal_retention: Duration,
    pub max_terminal_jobs: usize,
    pub event_log_max_events: usize,
    pub event_log_max_bytes: usize,
    pub max_event_bytes: u64,
    pub max_result_bytes: u64,
    pub max_sessions: usize,
    pub worker_retention: Duration,
    pub max_offline_workers: usize,
    pub tenant_quotas: TenantQuotas,
    pub limits: Limits,
    pub journal: Option<JournalConfig>,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            heartbeat_interval: Duration::from_secs(5),
            heartbeat_timeout: Duration::from_secs(15),
            reconnect_grace: None,
            default_max_attempts: 3,
            max_attempts_limit: 20,
            default_initial_backoff: Duration::from_millis(200),
            default_max_backoff: Duration::from_secs(10),
            priority_levels: 4,
            default_max_queue: 10_000,
            default_max_in_flight_per_key: None,
            max_pending_jobs: 100_000,
            max_pending_bytes: 2 * 1024 * 1024 * 1024,
            interfaces: BTreeMap::new(),
            consumer_stall_timeout: Duration::from_secs(30),
            cancel_grace: Duration::from_secs(15),
            terminal_retention: Duration::from_secs(600),
            max_terminal_jobs: 10_000,
            event_log_max_events: 8_192,
            event_log_max_bytes: 8 * 1024 * 1024,
            max_event_bytes: 1024 * 1024 * 1024,
            max_result_bytes: 2 * 1024 * 1024 * 1024,
            max_sessions: 4_096,
            worker_retention: Duration::from_secs(7 * 24 * 3600),
            max_offline_workers: 1_000,
            tenant_quotas: TenantQuotas::default(),
            limits: Limits::default(),
            journal: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalConfig {
    pub cloudflare: Option<CloudflareJournalConfig>,
    pub postgres: Option<PostgresConfig>,
    pub path: PathBuf,
    pub full_sync: bool,
    pub queue_capacity: usize,
    pub max_batch: usize,
    pub retention: Duration,
    pub max_bytes: Option<u64>,
}

impl JournalConfig {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            cloudflare: None,
            postgres: None,
            path: path.into(),
            full_sync: true,
            queue_capacity: 4_096,
            max_batch: 256,
            retention: Duration::from_secs(7 * 24 * 3600),
            max_bytes: None,
        }
    }

    pub fn postgres(url: impl Into<String>) -> Self {
        Self {
            postgres: Some(PostgresConfig::new(url)),
            ..Self::new(PathBuf::new())
        }
    }

    pub fn cloudflare(endpoint: impl Into<String>) -> Self {
        Self {
            cloudflare: Some(CloudflareJournalConfig::new(endpoint)),
            ..Self::new(PathBuf::new())
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct CloudflareJournalConfig {
    pub endpoint: String,
    pub auth_token: Option<String>,
    pub lease_duration: Duration,
    pub poll_interval: Duration,
    pub r2_spill_threshold_bytes: usize,
}

impl CloudflareJournalConfig {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            auth_token: None,
            lease_duration: Duration::from_secs(15),
            poll_interval: Duration::from_millis(200),
            r2_spill_threshold_bytes: 1024 * 1024,
        }
    }
}

impl std::fmt::Debug for CloudflareJournalConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CloudflareJournalConfig")
            .field("endpoint", &self.endpoint)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "[redacted]"),
            )
            .field("lease_duration", &self.lease_duration)
            .field("poll_interval", &self.poll_interval)
            .field("r2_spill_threshold_bytes", &self.r2_spill_threshold_bytes)
            .finish()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct PostgresConfig {
    pub url: String,
    pub read_url: Option<String>,
    pub schema: String,
    pub lease_duration: Duration,
    pub poll_interval: Duration,
    pub max_connections: u32,
    pub shard_count: u32,
    pub shard_id: u32,
    pub advertise_endpoint: Option<String>,
}

impl PostgresConfig {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            read_url: None,
            schema: "anyserve".to_string(),
            lease_duration: Duration::from_secs(5),
            poll_interval: Duration::from_millis(100),
            max_connections: 8,
            shard_count: 1,
            shard_id: 0,
            advertise_endpoint: None,
        }
    }
}

impl std::fmt::Debug for PostgresConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresConfig")
            .field("url", &"[redacted]")
            .field("read_url", &self.read_url.as_ref().map(|_| "[redacted]"))
            .field("schema", &self.schema)
            .field("lease_duration", &self.lease_duration)
            .field("poll_interval", &self.poll_interval)
            .field("max_connections", &self.max_connections)
            .field("shard_count", &self.shard_count)
            .field("shard_id", &self.shard_id)
            .field("advertise_endpoint", &self.advertise_endpoint)
            .finish()
    }
}

pub fn default_namespace() -> String {
    DEFAULT_NAMESPACE.to_string()
}
