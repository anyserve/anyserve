//! Stable types of the execution runtime API. Native clients and the client gRPC
//! service depend only on these and on [`super::Runtime`].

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

/// Metadata keys that carry transport context rather than job meaning. They
/// are excluded from the idempotency fingerprint; every other key counts.
pub const IDENTITY_EXCLUDED_METADATA_KEYS: &[&str] =
    &["traceparent", "tracestate", "baggage", "x-request-id"];

/// Content-addressed metadata keys for URI-referenced payloads (`BYO-Bucket` /
/// edge object references). When `OBJECT_SHA256_METADATA_KEY` is present on an
/// `Object::Uri`, `spec_hash` hashes the content digest rather than transient
/// paths or query strings.
pub const OBJECT_SHA256_METADATA_KEY: &str = "anyserve.sha256";
pub const OBJECT_SIZE_METADATA_KEY: &str = "anyserve.size_bytes";

/// Maximum UTF-8 byte length of an interface name (`1..=64` bytes with no ASCII
/// whitespace or control characters).
pub const MAX_INTERFACE_BYTES: usize = 64;
/// Maximum UTF-8 byte length of an error code (`ErrorInfo::code`).
pub const MAX_ERROR_CODE_BYTES: usize = 128;
/// Maximum UTF-8 byte length of an error message or cancellation/rejection reason.
pub const MAX_ERROR_MESSAGE_BYTES: usize = 4096;

/// Truncates `s` to at most `max_bytes` UTF-8 bytes without splitting a character.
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

/// Returns `true` when `name` is `1..=MAX_INTERFACE_BYTES` UTF-8 bytes and
/// contains no ASCII control or whitespace characters.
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

    /// Payload bytes held by the control plane for this object.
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
    /// `None` takes the entry point's default: `Submit` is durable, `Invoke`
    /// is always ephemeral.
    pub durability: Option<Durability>,
    /// Higher runs first; clamped to `RuntimeConfig::priority_levels - 1`.
    pub priority: u32,
    /// Longest time a job may wait queued before an attempt starts.
    pub queue_timeout: Option<Duration>,
    /// Longest run of one attempt; expiry fails the attempt (retryable).
    pub execution_timeout: Option<Duration>,
    /// Longest time from acceptance to a terminal state.
    pub total_timeout: Option<Duration>,
    /// Workers missing a preferred attribute may take the job only after it
    /// has been queued this long.
    pub spillover_after: Option<Duration>,
    /// Total attempts including the first; `None` uses the runtime default.
    /// Whether a failed attempt is retried at all is the worker's call
    /// (`ErrorInfo::retryable`).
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

/// What `Submit` does when the job id already exists.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ConflictPolicy {
    /// Same fingerprint returns the existing job; a different one conflicts.
    #[default]
    UseExisting,
    /// Any existing job with this id conflicts.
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
    /// `spec.inputs` and `spec.params` are the complete input.
    #[default]
    Complete,
    /// Further input arrives through [`Execution::input`] after start.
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

/// Stable `ErrorInfo::code` values produced by the runtime. Workers may report
/// their own codes in addition.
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
    /// Attempts started so far, including rejected and lost ones.
    pub attempt_count: u32,
    pub current_attempt_id: Option<String>,
    pub current_worker_id: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub error: Option<ErrorInfo>,
    /// Filled only when requested and the job succeeded.
    pub outputs: Option<Vec<Object>>,
    pub metadata: Metadata,
    pub spec_hash: String,
}

/// A job's detail and retained events. Journal replay shares the result buffers
/// with `job`; request payloads are available only while retained in memory.
#[derive(Clone, Debug)]
pub struct JobInspection {
    pub job: JobView,
    pub spec: Option<Arc<JobSpec>>,
    pub events: Vec<ExecutionEvent>,
}

/// Maximum inline bytes per object in a management preview.
pub const INSPECTION_PREVIEW_BYTES: usize = 4 * 1024;

/// An object's original size and a bounded prefix, never a complete-result API.
/// URI objects and metadata are preserved without fetching external content.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectPreview {
    pub prefix: Object,
    /// Original inline length; unknown for a URI.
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

/// Management detail with bounded output prefixes. `job.outputs` is absent;
/// callers needing full results must use `get_job` or `inspect_job` instead.
/// Live events share retained buffers; cold replay contains no output payloads.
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
    /// Strictly increasing per job, also across control-plane restarts.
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
    /// The previous attempt ended without exposing output and a new one will
    /// be scheduled.
    AttemptRestarted {
        previous_attempt_id: String,
        reason: ErrorInfo,
    },
    /// Always the last event of a job.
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

/// A stream of job events that ends after `Finished`.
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
            EventStreamInner::Live(live) => match live.poll_next_entry(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Ready(Some(Err(err))) => Poll::Ready(Some(Err(err))),
                Poll::Ready(Some(Ok(entry))) => {
                    Poll::Ready(Some(Ok(entry.into_proto(live.job_id()))))
                }
            },
            EventStreamInner::Cold(cold) => match cold.as_mut().poll_next(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Ready(Some(Err(err))) => Poll::Ready(Some(Err(err))),
                Poll::Ready(Some(Ok(event))) => {
                    Poll::Ready(Some(Ok(crate::client_service::event_to_proto(event))))
                }
            },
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

/// A live execution started by `Invoke`. Dropping it before the job finishes
/// cancels the job.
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

    /// The input sink for `InputMode::Streaming`; `None` otherwise or after it
    /// was taken.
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

/// Streaming input of one ephemeral execution. The whole input is retained
/// (bounded by `Limits::max_inline_total_bytes`) so a retry can replay it.
#[derive(Clone)]
pub struct InputSink {
    pub(crate) log: Arc<crate::runtime::input::InputLog>,
}

impl InputSink {
    pub async fn send(&self, data: Bytes, metadata: Metadata) -> Result<(), RuntimeError> {
        self.log.push(data, metadata)
    }

    /// Ends the input. Further `send` calls fail.
    pub async fn finish(&self) -> Result<(), RuntimeError> {
        self.log.finish();
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JobFilter {
    /// Empty matches every state.
    pub states: Vec<JobState>,
    pub interface: Option<String>,
    pub namespace: Option<String>,
    /// 0 uses a default page size.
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
    /// Empty matches every state.
    pub states: Vec<JobState>,
    pub interface: Option<String>,
    pub namespace: Option<String>,
    pub worker_id: Option<String>,
    pub search: Option<String>,
    /// Inclusive lower bound on `created_at_ms`.
    pub from_ms: Option<u64>,
    /// Exclusive upper bound on `created_at_ms`.
    pub to_ms: Option<u64>,
    /// 0 uses a default page size.
    pub limit: usize,
    pub page_token: Option<String>,
    /// 0 skips histogram computation; positive values compute `clamp(8, 96)` buckets.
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

/// Bounded metadata scan in descending (creation time, job id) order.
/// Archived scans include completed durable jobs; retained scans include live
/// and recently completed jobs. Neither reads request or result bodies.
#[derive(Clone, Debug, Default)]
pub struct JobScan {
    pub archived: bool,
    pub from_ms: u64,
    /// Exclusive upper bound, fixed across pages by the caller.
    pub to_ms: u64,
    pub limit: usize,
    pub cursor: Option<String>,
    pub namespace: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct WorkerLoad {
    pub queued: u32,
    pub running: u32,
    /// 0..1; the worker decides what it measures.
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
    /// First time this `(namespace, worker_id)` registered with the control plane.
    pub first_seen_ms: u64,
    /// Set for registry-only entries: the worker has no session anymore.
    pub offline_since_ms: Option<u64>,
    pub offline_reason: Option<String>,
}

/// Registration record of a worker identity (`namespace`, `worker_id`) that
/// outlives its sessions, so operators can still see and link to workers that
/// went offline. Stored as JSON by every journal backend; keep field names stable.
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
    /// `None` while the worker has a live session.
    pub offline_since_ms: Option<u64>,
    pub offline_reason: Option<String>,
}

impl WorkerRecord {
    /// Last time the record changed; backends store it for ordering.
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
    /// Accepting new work; false while shutting down or when the journal is
    /// unavailable.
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
    /// Registered workers serving this interface that are currently offline.
    pub offline_workers: usize,
    /// Most recent `last_seen_ms` across live sessions and offline workers.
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
    /// Registered workers without a session (not included in `total`).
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
    /// Terminal jobs still held in memory, by outcome.
    pub succeeded: usize,
    pub failed: usize,
    pub cancelled: usize,
    pub retained_jobs: usize,
    pub sessions: usize,
    pub interfaces: BTreeMap<String, InterfaceStats>,
    /// Keyed by `(namespace, interface, pool)`.
    pub pools: BTreeMap<(String, String, String), PoolStats>,
    pub journal: Option<JournalStats>,
    /// Bytes held against `max_pending_bytes`.
    pub input_bytes: u64,
    /// Bytes held against `max_result_bytes`.
    pub result_bytes: u64,
    /// Bytes held against `max_event_bytes`.
    pub event_bytes: u64,
    /// Monotonic runtime counters since this Runtime started.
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
            (Some(left), Some(right)) => left.merge(right),
            (None, Some(right)) => self.journal = Some(right.clone()),
            _ => {}
        }
        for (name, stats) in &other.interfaces {
            self.interfaces
                .entry(name.clone())
                .or_default()
                .merge(stats);
        }
        for (key, stats) in &other.pools {
            self.pools.entry(key.clone()).or_default().merge(stats);
        }
    }
}

/// Size limits. Every inline budget stays below the 64 MiB gRPC message limit
/// with room for metadata and framing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub max_control_message_bytes: u32,
    pub max_chunk_bytes: u32,
    pub attempt_window_bytes: u32,
    /// Inputs plus params up to this size travel inside `Assign`.
    pub assign_inline_limit: u32,
    pub max_inline_object_bytes: u64,
    /// Inputs plus params, or all outputs, of one job.
    pub max_inline_total_bytes: u64,
    /// Keys plus values of job metadata, attributes and output metadata,
    /// plus interface names.
    pub max_metadata_bytes: u32,
    /// Input objects of a job, result objects of an attempt, and interfaces
    /// of a worker.
    pub max_objects: u32,
    /// Job ids, session ids, pool names and worker ids (interface names use
    /// [`MAX_INTERFACE_BYTES`]).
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
    /// Overrides the runtime reconnect grace window for workers in this pool
    /// (for example 1s for datacenter/spot vs 15s for mobile/edge links).
    pub reconnect_grace: Option<Duration>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InterfacePolicy {
    pub max_queue: Option<usize>,
    pub queue_timeout: Option<Duration>,
    pub max_in_flight_per_key: Option<usize>,
    pub pool_tiers: Vec<PoolTier>,
}

/// Hot-mutable operational runtime settings that can be updated live via the
/// Console / management API without restarting the control plane.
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
    pub fn from_config(config: &RuntimeConfig) -> Self {
        Self {
            heartbeat_interval: config.heartbeat_interval,
            heartbeat_timeout: config.heartbeat_timeout,
            reconnect_grace: config.reconnect_grace,
            default_max_attempts: config.default_max_attempts,
            default_initial_backoff: config.default_initial_backoff,
            default_max_backoff: config.default_max_backoff,
            default_max_queue: config.default_max_queue,
            default_max_in_flight_per_key: config.default_max_in_flight_per_key,
            max_pending_jobs: config.max_pending_jobs,
            consumer_stall_timeout: config.consumer_stall_timeout,
            cancel_grace: config.cancel_grace,
            terminal_retention: config.terminal_retention,
            max_terminal_jobs: config.max_terminal_jobs,
            max_sessions: config.max_sessions,
            interfaces: config.interfaces.clone(),
        }
    }

    pub fn validate(&self, max_attempts_limit: u32) -> Result<(), crate::error::RuntimeError> {
        use crate::error::RuntimeError;
        fn check_range<T: PartialOrd + std::fmt::Display>(
            name: impl std::fmt::Display,
            value: T,
            min: T,
            max: T,
        ) -> Result<(), RuntimeError> {
            if value < min || value > max {
                return Err(RuntimeError::invalid(format!(
                    "{name} must be between {min} and {max}"
                )));
            }
            Ok(())
        }
        fn check_duration(
            name: impl std::fmt::Display,
            value: Duration,
            min: Duration,
            max: Duration,
        ) -> Result<(), RuntimeError> {
            if value < min || value > max {
                return Err(RuntimeError::invalid(format!(
                    "{name} must be between {} and {}",
                    min.as_millis(),
                    max.as_millis()
                )));
            }
            Ok(())
        }

        let attempts_cap = max_attempts_limit.max(1);
        check_range(
            "default_max_attempts",
            self.default_max_attempts,
            1,
            attempts_cap,
        )?;
        check_duration(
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
        if let Some(grace) = self.reconnect_grace {
            check_duration(
                "reconnect_grace_ms",
                grace,
                Duration::from_millis(100),
                Duration::from_secs(900),
            )?;
        }
        check_duration(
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
        check_range("default_max_queue", self.default_max_queue, 1, 1_000_000)?;
        if let Some(cap) = self.default_max_in_flight_per_key {
            check_range("default_max_in_flight_per_key", cap, 1, 1_000_000)?;
        }
        check_range("max_pending_jobs", self.max_pending_jobs, 1, 1_000_000)?;
        if self.max_terminal_jobs > 1_000_000 {
            return Err(RuntimeError::invalid(
                "max_terminal_jobs must be at most 1000000",
            ));
        }
        if self.terminal_retention > Duration::from_secs(365 * 24 * 3600) {
            return Err(RuntimeError::invalid(
                "terminal_retention_secs must be at most 31536000",
            ));
        }
        check_duration(
            "consumer_stall_timeout_ms",
            self.consumer_stall_timeout,
            Duration::from_secs(1),
            Duration::from_secs(600),
        )?;
        check_duration(
            "cancel_grace_ms",
            self.cancel_grace,
            Duration::from_secs(1),
            Duration::from_secs(300),
        )?;
        check_range("max_sessions", self.max_sessions, 1, 100_000)?;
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
                check_range(
                    format_args!("interface '{iface}' max_queue"),
                    q,
                    1,
                    1_000_000,
                )?;
            }
            if let Some(qt) = policy.queue_timeout
                && (qt.is_zero() || qt > Duration::from_secs(31 * 24 * 3600))
            {
                return Err(RuntimeError::invalid(format!(
                    "interface '{iface}' queue_timeout_ms must be between 1 and 2678400000"
                )));
            }
            if let Some(cap) = policy.max_in_flight_per_key {
                check_range(
                    format_args!("interface '{iface}' max_in_flight_per_key"),
                    cap,
                    1,
                    1_000_000,
                )?;
            }
            if policy.pool_tiers.len() > 32 {
                return Err(RuntimeError::invalid(format!(
                    "interface '{iface}' may define at most 32 pool tiers"
                )));
            }
            let mut seen_pools = std::collections::HashSet::new();
            for tier in &policy.pool_tiers {
                if tier.pool.len() > 256 || tier.pool.bytes().any(|b| b.is_ascii_control()) {
                    return Err(RuntimeError::invalid(format!(
                        "interface '{iface}' pool name is invalid"
                    )));
                }
                if !seen_pools.insert(tier.pool.as_str()) {
                    return Err(RuntimeError::invalid(format!(
                        "interface '{iface}' has duplicate pool tier '{}'",
                        tier.pool
                    )));
                }
                if tier.spillover_after > Duration::from_secs(24 * 3600) {
                    return Err(RuntimeError::invalid(format!(
                        "interface '{iface}' spillover_after_ms must be at most 86400000"
                    )));
                }
                if let Some(grace) = tier.reconnect_grace {
                    check_duration(
                        format_args!("interface '{iface}' tier reconnect_grace_ms"),
                        grace,
                        Duration::from_millis(100),
                        Duration::from_secs(900),
                    )?;
                }
            }
        }
        Ok(())
    }
}

/// Per-namespace-prefix quota override enforced by the Rust control plane.
/// Matched by longest prefix; omitted per-namespace fields inherit from
/// [`TenantQuotas`], while `max_total_*` cap the aggregate across all
/// namespaces starting with `prefix`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NamespaceQuotaOverride {
    pub prefix: String,
    pub max_sessions_per_namespace: Option<usize>,
    pub max_pending_jobs_per_namespace: Option<usize>,
    pub max_interfaces_per_namespace: Option<usize>,
    pub max_total_sessions: Option<usize>,
    pub max_total_pending_jobs: Option<usize>,
}

/// Effective tenant quotas resolved for a single namespace.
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
    /// Resolves effective quotas for `namespace` using longest-prefix match.
    /// When `prefix_overrides` is empty, returns the base defaults directly
    /// with no extra lookup.
    pub fn resolve_for(&self, namespace: &str) -> ResolvedNamespaceQuotas<'_> {
        let matched = if self.prefix_overrides.is_empty() {
            None
        } else {
            self.prefix_overrides
                .iter()
                .filter(|entry| {
                    !entry.prefix.is_empty() && namespace.starts_with(entry.prefix.as_str())
                })
                .max_by_key(|entry| entry.prefix.len())
        };
        match matched {
            Some(entry) => ResolvedNamespaceQuotas {
                matched_prefix: Some(entry.prefix.as_str()),
                max_sessions_per_namespace: entry
                    .max_sessions_per_namespace
                    .or(self.max_sessions_per_namespace),
                max_pending_jobs_per_namespace: entry
                    .max_pending_jobs_per_namespace
                    .or(self.max_pending_jobs_per_namespace),
                max_interfaces_per_namespace: entry
                    .max_interfaces_per_namespace
                    .or(self.max_interfaces_per_namespace),
                max_total_sessions: entry.max_total_sessions,
                max_total_pending_jobs: entry.max_total_pending_jobs,
            },
            None => ResolvedNamespaceQuotas {
                matched_prefix: None,
                max_sessions_per_namespace: self.max_sessions_per_namespace,
                max_pending_jobs_per_namespace: self.max_pending_jobs_per_namespace,
                max_interfaces_per_namespace: self.max_interfaces_per_namespace,
                max_total_sessions: None,
                max_total_pending_jobs: None,
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub heartbeat_interval: Duration,
    /// A worker session silent this long is closed; its leases survive for
    /// `reconnect_grace` (or `heartbeat_timeout` when unset) before their
    /// attempts are lost.
    pub heartbeat_timeout: Duration,
    /// Optional default reconnect grace for disconnected sessions; falls back
    /// to `heartbeat_timeout` when `None`, and can be overridden per pool.
    pub reconnect_grace: Option<Duration>,
    pub default_max_attempts: u32,
    /// Upper bound for a job's own `ExecutionPolicy::max_attempts`. It also
    /// bounds the lifecycle events that may exceed `max_event_bytes`:
    /// `(max_pending_jobs + max_terminal_jobs) × (2 × max_attempts_limit + 1)
    /// × 96 B`, about 433 MB with the defaults.
    pub max_attempts_limit: u32,
    pub default_initial_backoff: Duration,
    pub default_max_backoff: Duration,
    pub priority_levels: u32,
    pub default_max_queue: usize,
    pub default_max_in_flight_per_key: Option<usize>,
    /// Unfinished jobs across all interfaces, including those being accepted.
    pub max_pending_jobs: usize,
    /// Input bytes (static inputs, params and streaming input) of unfinished
    /// jobs, from acceptance until the job ends.
    pub max_pending_bytes: u64,
    pub interfaces: BTreeMap<String, InterfacePolicy>,
    /// A streamed consumer that stops reading this long fails the job.
    pub consumer_stall_timeout: Duration,
    /// How long a cancelled lease keeps its reservation without an ack.
    pub cancel_grace: Duration,
    /// Terminal jobs stay in memory this long (durable ones remain in the
    /// journal afterwards).
    pub terminal_retention: Duration,
    pub max_terminal_jobs: usize,
    pub event_log_max_events: usize,
    /// Per job. A streamed `Invoke` consumer that falls this far behind
    /// back-pressures the worker; other logs drop their oldest events.
    pub event_log_max_bytes: usize,
    /// Event bytes across all jobs, enforced the same way as the per-job bound.
    pub max_event_bytes: u64,
    /// Result payload bytes alive anywhere in the control plane, from the
    /// start of an upload until the last reference is dropped. When an upload
    /// does not fit, the oldest terminal jobs leave memory once and the upload
    /// is retried; if it still does not fit it is refused with
    /// `RESOURCE_EXHAUSTED`.
    pub max_result_bytes: u64,
    pub max_sessions: usize,
    /// Offline worker registrations are forgotten after this long.
    pub worker_retention: Duration,
    /// At most this many offline worker registrations are kept; the oldest
    /// offline ones are forgotten first. Zero disables the registry.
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
    /// When set, use the Cloudflare Durable Object SQLite + R2 journal backend.
    pub cloudflare: Option<CloudflareJournalConfig>,
    /// When set, use the shared PostgreSQL scheduler instead of SQLite.
    pub postgres: Option<PostgresConfig>,
    /// SQLite only; ignored when `postgres` or `cloudflare` is set.
    pub path: PathBuf,
    /// `synchronous=FULL` when true (default), `NORMAL` otherwise.
    pub full_sync: bool,
    pub queue_capacity: usize,
    pub max_batch: usize,
    /// Terminal durable jobs are deleted after this long.
    pub retention: Duration,
    /// Caps the database size; writes beyond it roll back and durable
    /// admission pauses while ephemeral work continues.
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

/// Shared Cloudflare Durable Object SQLite + R2 journal configuration.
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

/// Shared PostgreSQL journal and single-leader lease configuration.
#[derive(Clone, PartialEq, Eq)]
pub struct PostgresConfig {
    pub url: String,
    /// Optional read-only PostgreSQL URL for cold reads and diagnostics.
    pub read_url: Option<String>,
    pub schema: String,
    /// Database-clock scheduler lease duration (default 5s).
    pub lease_duration: Duration,
    /// Standby lease-polling interval (default 100ms).
    pub poll_interval: Duration,
    pub max_connections: u32,
    /// Number of virtual shards in the v6 PostgreSQL layout. A value of one
    /// keeps the legacy single-row lease layout for backwards compatibility.
    pub shard_count: u32,
    /// Shard owned by this journal instance in the v6 layout.
    pub shard_id: u32,
    /// Optional advertised control-plane endpoint stored in `scheduler_lease`
    /// so standbys and operators can identify the active leader.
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
