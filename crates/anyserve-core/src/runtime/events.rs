//! Per-job event log: lifecycle events and attempt output, bounded by count and
//! bytes per job and by a byte budget shared by all jobs.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use anyserve_proto::v2 as pb;
use bytes::Bytes;
use parking_lot::{Mutex, MutexGuard};
use tokio::sync::Notify;
use tokio::sync::futures::Notified;

use super::api::{
    ErrorInfo, EventKind, ExecutionEvent, JobState, Metadata, Object, metadata_bytes,
};

/// A byte budget shared by many owners; reservations never exceed the limit
/// unless forced.
pub(crate) struct ByteBudget {
    used: AtomicU64,
    limit: u64,
}

impl ByteBudget {
    pub(crate) fn new(limit: u64) -> Self {
        Self {
            used: AtomicU64::new(0),
            limit,
        }
    }

    pub(crate) fn limit(&self) -> u64 {
        self.limit
    }

    pub(crate) fn used(&self) -> u64 {
        self.used.load(Ordering::Relaxed)
    }

    /// Reserves `bytes` only if they fit under the limit.
    pub(crate) fn try_reserve(&self, bytes: usize) -> bool {
        let delta = bytes as u64;
        if delta == 0 {
            return true;
        }
        if delta > self.limit {
            return false;
        }
        let prev = self.used.fetch_add(delta, Ordering::AcqRel);
        match prev.checked_add(delta) {
            Some(next) if next <= self.limit => true,
            _ => {
                self.used.fetch_sub(delta, Ordering::AcqRel);
                false
            }
        }
    }

    /// Reserves `bytes` regardless of the limit.
    pub(crate) fn force_reserve(&self, bytes: usize) {
        self.used.fetch_add(bytes as u64, Ordering::AcqRel);
    }

    pub(crate) fn release(&self, bytes: usize) {
        self.used.fetch_sub(bytes as u64, Ordering::AcqRel);
    }
}

/// Bytes reserved from a budget until dropped.
pub(crate) struct Permit {
    budget: Arc<ByteBudget>,
    bytes: usize,
}

impl Permit {
    pub(crate) fn new(budget: Arc<ByteBudget>) -> Self {
        Self { budget, bytes: 0 }
    }

    /// Reserves `bytes` even beyond the limit (for state recovered at startup).
    pub(crate) fn forced(budget: Arc<ByteBudget>, bytes: usize) -> Self {
        budget.force_reserve(bytes);
        Self { budget, bytes }
    }

    /// Reserves `more` bytes; false (reserving nothing) when they do not fit.
    pub(crate) fn grow(&mut self, more: usize) -> bool {
        if !self.budget.try_reserve(more) {
            return false;
        }
        self.bytes += more;
        true
    }

    /// Transfers part of an existing reservation without releasing its budget.
    pub(crate) fn split(&mut self, bytes: usize) -> Self {
        assert!(bytes <= self.bytes, "split exceeds reserved bytes");
        self.bytes -= bytes;
        Self {
            budget: Arc::clone(&self.budget),
            bytes,
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.budget.release(self.bytes);
        }
    }
}

struct Budgeted {
    data: Bytes,
    _permit: Permit,
}

impl AsRef<[u8]> for Budgeted {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

/// `data` as `Bytes` that keep `permit` reserved until the last clone drops,
/// wherever the clones travel (journal operations, retained results, events).
pub(crate) fn budgeted_bytes(data: Bytes, permit: Permit) -> Bytes {
    Bytes::from_owner(Budgeted {
        data,
        _permit: permit,
    })
}

const BUDGETED_SMALL_CAP: usize = 256;

struct BudgetedSmall {
    data: [u8; BUDGETED_SMALL_CAP],
    len: u16,
    _permit: Permit,
}

impl AsRef<[u8]> for BudgetedSmall {
    fn as_ref(&self) -> &[u8] {
        &self.data[..self.len as usize]
    }
}

struct BudgetedOwned {
    data: Box<[u8]>,
    _permit: Permit,
}

impl AsRef<[u8]> for BudgetedOwned {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

pub(crate) fn budgeted_copy(slice: &[u8], permit: Permit) -> Bytes {
    if slice.is_empty() {
        return Bytes::new();
    }
    if slice.len() <= BUDGETED_SMALL_CAP {
        let mut data = [0u8; BUDGETED_SMALL_CAP];
        data[..slice.len()].copy_from_slice(slice);
        return Bytes::from_owner(BudgetedSmall {
            data,
            len: slice.len() as u16,
            _permit: permit,
        });
    }
    Bytes::from_owner(BudgetedOwned {
        data: slice.to_vec().into_boxed_slice(),
        _permit: permit,
    })
}

#[derive(Clone)]
pub(crate) struct OutputWithMeta {
    data: Bytes,
    metadata: Metadata,
    meta_bytes: usize,
    progress: bool,
}

#[derive(Clone)]
pub(crate) struct AttemptRestartedData {
    previous_attempt_id: String,
    reason: ErrorInfo,
}

#[derive(Clone)]
pub(crate) struct FinishedData {
    pub(crate) state: JobState,
    pub(crate) outputs: Arc<Vec<Object>>,
    pub(crate) error: Option<ErrorInfo>,
    pub(crate) handler_duration_ms: Option<u64>,
}

#[derive(Clone)]
pub(crate) enum CompactEventKind {
    Accepted,
    Assigned {
        worker_id: Arc<str>,
        attempt_number: u32,
    },
    Output(Bytes),
    Progress(Bytes),
    OutputWithMeta(Box<OutputWithMeta>),
    AttemptRestarted(Box<AttemptRestartedData>),
    Finished(Box<FinishedData>),
}

impl CompactEventKind {
    fn from_event_kind(kind: EventKind) -> Self {
        match kind {
            EventKind::Accepted => Self::Accepted,
            EventKind::Assigned {
                worker_id,
                attempt_number,
            } => Self::Assigned {
                worker_id: Arc::from(worker_id),
                attempt_number,
            },
            EventKind::Output {
                data,
                metadata,
                progress,
            } => Self::from_output(data, metadata, progress),
            EventKind::AttemptRestarted {
                previous_attempt_id,
                reason,
            } => Self::AttemptRestarted(Box::new(AttemptRestartedData {
                previous_attempt_id,
                reason,
            })),
            EventKind::Finished {
                state,
                outputs,
                error,
                handler_duration_ms,
            } => Self::Finished(Box::new(FinishedData {
                state,
                outputs: Arc::new(outputs),
                error,
                handler_duration_ms,
            })),
        }
    }

    fn from_output(data: Bytes, metadata: Metadata, progress: bool) -> Self {
        if metadata.is_empty() {
            if progress {
                Self::Progress(data)
            } else {
                Self::Output(data)
            }
        } else {
            let meta_bytes = metadata_bytes(&metadata);
            Self::OutputWithMeta(Box::new(OutputWithMeta {
                data,
                metadata,
                meta_bytes,
                progress,
            }))
        }
    }
}

#[derive(Clone)]
pub(crate) struct LogEntry {
    pub(crate) sequence: u64,
    pub(crate) at_ms: u64,
    pub(crate) attempt_id: Option<Arc<str>>,
    pub(crate) kind: CompactEventKind,
}

const _: () = assert!(std::mem::size_of::<LogEntry>() <= 72);

impl LogEntry {
    pub(crate) fn is_finished(&self) -> bool {
        matches!(self.kind, CompactEventKind::Finished(_))
    }

    pub(crate) fn is_lifecycle(&self) -> bool {
        matches!(
            self.kind,
            CompactEventKind::Accepted
                | CompactEventKind::Assigned { .. }
                | CompactEventKind::AttemptRestarted(_)
        )
    }

    pub(crate) fn accounted_bytes(&self) -> usize {
        match &self.kind {
            CompactEventKind::Output(data) | CompactEventKind::Progress(data) => {
                EVENT_OVERHEAD + data.len()
            }
            CompactEventKind::OutputWithMeta(out) => {
                EVENT_OVERHEAD + out.data.len() + out.meta_bytes
            }
            CompactEventKind::Accepted
            | CompactEventKind::Assigned { .. }
            | CompactEventKind::AttemptRestarted(_)
            | CompactEventKind::Finished(_) => EVENT_OVERHEAD,
        }
    }

    pub(crate) fn into_execution_event(self, job_id: &str) -> ExecutionEvent {
        let kind = match self.kind {
            CompactEventKind::Accepted => EventKind::Accepted,
            CompactEventKind::Assigned {
                worker_id,
                attempt_number,
            } => EventKind::Assigned {
                worker_id: worker_id.to_string(),
                attempt_number,
            },
            CompactEventKind::Output(data) => EventKind::Output {
                data,
                metadata: Metadata::new(),
                progress: false,
            },
            CompactEventKind::Progress(data) => EventKind::Output {
                data,
                metadata: Metadata::new(),
                progress: true,
            },
            CompactEventKind::OutputWithMeta(out) => EventKind::Output {
                data: out.data,
                metadata: out.metadata,
                progress: out.progress,
            },
            CompactEventKind::AttemptRestarted(restarted) => EventKind::AttemptRestarted {
                previous_attempt_id: restarted.previous_attempt_id,
                reason: restarted.reason,
            },
            CompactEventKind::Finished(finished) => EventKind::Finished {
                state: finished.state,
                outputs: Arc::unwrap_or_clone(finished.outputs),
                error: finished.error,
                handler_duration_ms: finished.handler_duration_ms,
            },
        };
        ExecutionEvent {
            job_id: job_id.to_owned(),
            sequence: self.sequence,
            attempt_id: self.attempt_id.map(|id| id.to_string()),
            at_ms: self.at_ms,
            kind,
        }
    }

    pub(crate) fn into_proto(self, job_id: &str) -> pb::ExecutionEvent {
        let event = match self.kind {
            CompactEventKind::Accepted => pb::execution_event::Event::Accepted(pb::Accepted {}),
            CompactEventKind::Assigned {
                worker_id,
                attempt_number,
            } => pb::execution_event::Event::Assigned(pb::Assigned {
                worker_id: worker_id.to_string(),
                attempt_number,
            }),
            CompactEventKind::Output(data) => pb::execution_event::Event::Output(pb::Output {
                data,
                metadata: std::collections::HashMap::new(),
                progress: false,
            }),
            CompactEventKind::Progress(data) => pb::execution_event::Event::Output(pb::Output {
                data,
                metadata: std::collections::HashMap::new(),
                progress: true,
            }),
            CompactEventKind::OutputWithMeta(out) => {
                pb::execution_event::Event::Output(pb::Output {
                    data: out.data,
                    metadata: out.metadata.into_iter().collect(),
                    progress: out.progress,
                })
            }
            CompactEventKind::AttemptRestarted(restarted) => {
                pb::execution_event::Event::AttemptRestarted(pb::AttemptRestarted {
                    previous_attempt_id: restarted.previous_attempt_id,
                    reason: Some(crate::client_service::error_to_proto(restarted.reason)),
                })
            }
            CompactEventKind::Finished(finished) => {
                let outputs = match Arc::try_unwrap(finished.outputs) {
                    Ok(vec) => vec
                        .into_iter()
                        .map(crate::client_service::object_to_proto)
                        .collect(),
                    Err(arc) => arc
                        .iter()
                        .cloned()
                        .map(crate::client_service::object_to_proto)
                        .collect(),
                };
                pb::execution_event::Event::Finished(pb::ExecutionFinished {
                    state: crate::client_service::state_to_proto(finished.state),
                    outputs,
                    error: finished.error.map(crate::client_service::error_to_proto),
                })
            }
        };
        pb::ExecutionEvent {
            job_id: job_id.to_owned(),
            sequence: self.sequence,
            attempt_id: self.attempt_id.map(|id| id.to_string()).unwrap_or_default(),
            at_ms: self.at_ms,
            event: Some(event),
        }
    }
}

pub(crate) struct EntryQueue {
    inline: [Option<LogEntry>; 2],
    inline_head: u8,
    inline_len: u8,
    overflow: VecDeque<LogEntry>,
}

impl EntryQueue {
    pub(crate) fn new() -> Self {
        Self {
            inline: [None, None],
            inline_head: 0,
            inline_len: 0,
            overflow: VecDeque::new(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.inline_len as usize + self.overflow.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.inline_len == 0 && self.overflow.is_empty()
    }

    pub(crate) fn reserve(&mut self, additional: usize) {
        let inline_free = if self.overflow.is_empty() {
            2 - self.inline_len as usize
        } else {
            0
        };
        if additional > inline_free {
            self.overflow.reserve(additional - inline_free);
        }
    }

    pub(crate) fn push_back(&mut self, entry: LogEntry) {
        if self.overflow.is_empty() && self.inline_len < 2 {
            let slot = ((self.inline_head + self.inline_len) & 1) as usize;
            self.inline[slot] = Some(entry);
            self.inline_len += 1;
        } else {
            self.overflow.push_back(entry);
        }
    }

    pub(crate) fn pop_front(&mut self) -> Option<LogEntry> {
        if self.inline_len > 0 {
            let idx = self.inline_head as usize;
            let entry = self.inline[idx].take();
            self.inline_len -= 1;
            self.inline_head = if self.inline_len == 0 {
                0
            } else {
                (self.inline_head + 1) & 1
            };
            return entry;
        }
        self.overflow.pop_front()
    }

    pub(crate) fn back(&self) -> Option<&LogEntry> {
        self.get_from_end(0)
    }

    pub(crate) fn get_from_end(&self, offset: usize) -> Option<&LogEntry> {
        let overflow_len = self.overflow.len();
        if offset < overflow_len {
            return self.overflow.get(overflow_len - 1 - offset);
        }
        let inline_offset = offset - overflow_len;
        let inline_len = self.inline_len as usize;
        if inline_offset >= inline_len {
            return None;
        }
        let from_front = inline_len - 1 - inline_offset;
        let idx = (self.inline_head as usize + from_front) & 1;
        self.inline[idx].as_ref()
    }
}

#[must_use]
pub(crate) struct PendingWakers {
    first: Option<Waker>,
    extra: Vec<Waker>,
}

impl PendingWakers {
    fn empty() -> Self {
        Self {
            first: None,
            extra: Vec::new(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.first.is_none() && self.extra.is_empty()
    }

    pub(crate) fn wake(self) {
        if let Some(waker) = self.first {
            waker.wake();
        }
        for waker in self.extra {
            waker.wake();
        }
    }
}

pub(crate) struct JobLog {
    job_id: Arc<str>,
    inner: Mutex<LogInner>,
    /// Number of active `LogSubscription` followers.
    followers: AtomicUsize,
    /// Wakes back-pressured writers when the primary consumer makes progress or disconnects.
    consumed: Notify,
    /// Number of writers currently awaiting consumer progress.
    consumed_waiters: AtomicUsize,
    budget: Arc<ByteBudget>,
    max_events: usize,
    max_bytes: usize,
    /// Set once an ephemeral job finishes: the log may then shrink to its
    /// outcome as soon as nobody follows it.
    compactable: AtomicBool,
}

/// Counts one active follower on a `JobLog`; dropping the last follower of a
/// finished ephemeral job compacts its event log.
pub(crate) struct LogSubscription {
    pub(crate) log: Arc<JobLog>,
}

impl Drop for LogSubscription {
    fn drop(&mut self) {
        self.log.followers.fetch_sub(1, Ordering::SeqCst);
        let dropped = self.log.compact_if_unfollowed();
        drop(dropped);
    }
}

struct ConsumedWaiter<'a> {
    log: &'a JobLog,
}

impl Drop for ConsumedWaiter<'_> {
    fn drop(&mut self) {
        self.log.consumed_waiters.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(crate) struct ArmedConsumedWaiter<'a> {
    notified: Pin<Box<Notified<'a>>>,
    _waiter: ConsumedWaiter<'a>,
}

impl Future for ArmedConsumedWaiter<'_> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.notified.as_mut().poll(cx)
    }
}

struct LogInner {
    events: VecDeque<LogEntry>,
    terminal: Option<LogEntry>,
    /// Pre-`Finished` lifecycle events (`Accepted`, `Assigned`, `AttemptRestarted`),
    /// retained separately from the compactable output stream so management inspection
    /// (e.g. Console Execution Waterfall) still reconstructs attempts and retry gaps
    /// after `compact_finished` frees streaming output chunks. Bounded to
    /// `<= 2 * max_attempts_limit + 1` tiny structs with zero payload bytes.
    lifecycle: Vec<LogEntry>,
    bytes: usize,
    local_budget_credit: usize,
    last_sequence: u64,
    /// Highest sequence no longer readable; 0 when nothing was dropped.
    evicted_through: u64,
    finished: bool,
    /// Set when the control plane loses leadership so active Watch/Invoke
    /// followers wake immediately with `Unavailable` instead of hanging.
    aborted: Option<String>,
    /// Set while a streamed consumer must see every output event.
    primary: Option<u64>,
    last_attempt_id: Option<Arc<str>>,
    waker: Option<Waker>,
    extra_wakers: Vec<Waker>,
}

impl LogInner {
    fn intern_attempt_id(&mut self, attempt_id: &str) -> Arc<str> {
        if let Some(cached) = &self.last_attempt_id
            && cached.as_ref() == attempt_id
        {
            return Arc::clone(cached);
        }
        let arc: Arc<str> = Arc::from(attempt_id);
        self.last_attempt_id = Some(Arc::clone(&arc));
        arc
    }

    fn take_wakers(&mut self) -> PendingWakers {
        PendingWakers {
            first: self.waker.take(),
            extra: std::mem::take(&mut self.extra_wakers),
        }
    }

    fn register_waker(&mut self, waker: &Waker, single_follower: bool) {
        match &mut self.waker {
            None => self.waker = Some(waker.clone()),
            Some(existing) if existing.will_wake(waker) => {}
            Some(existing) if single_follower => existing.clone_from(waker),
            Some(_) => {
                if !self.extra_wakers.iter().any(|w| w.will_wake(waker)) {
                    self.extra_wakers.push(waker.clone());
                }
            }
        }
    }
}

/// Error reading events from a `JobLog`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LogReadError {
    CursorExpired(u64),
    Aborted(String),
}

/// Why an output event could not be appended.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LogFull {
    /// The primary consumer has not read this job's earlier output; the
    /// writer waits for it.
    ConsumerBehind,
    /// The shared event budget (or the job's own byte bound) is full and this
    /// job has nothing left to give up. With a primary consumer the writer
    /// retries until room appears; without one the event is dropped on the
    /// last try.
    BudgetFull,
}

pub(crate) struct OutputBatch<'a> {
    log: &'a JobLog,
    inner: MutexGuard<'a, LogInner>,
    attempt_id: Option<Arc<str>>,
    attempt_id_str: &'a str,
    at_ms: u64,
    appended: bool,
}

impl OutputBatch<'_> {
    pub(crate) fn push_owned(
        &mut self,
        data: &mut Bytes,
        metadata: &mut Metadata,
        progress: bool,
        last_try: bool,
    ) -> Result<u64, LogFull> {
        if self.inner.finished {
            return Ok(self.inner.last_sequence);
        }
        let meta_bytes = if metadata.is_empty() {
            0
        } else {
            metadata_bytes(metadata)
        };
        let size = EVENT_OVERHEAD + data.len() + meta_bytes;
        let sequence = self.inner.last_sequence + 1;
        if self.log.reserve(&mut self.inner, size, true) {
            let attempt_id = Arc::clone(
                self.attempt_id
                    .get_or_insert_with(|| self.inner.intern_attempt_id(self.attempt_id_str)),
            );
            let data = std::mem::take(data);
            let kind = if meta_bytes == 0 {
                if progress {
                    CompactEventKind::Progress(data)
                } else {
                    CompactEventKind::Output(data)
                }
            } else {
                CompactEventKind::OutputWithMeta(Box::new(OutputWithMeta {
                    data,
                    metadata: std::mem::take(metadata),
                    meta_bytes,
                    progress,
                }))
            };
            let entry = LogEntry {
                sequence,
                at_ms: self.at_ms,
                attempt_id: Some(attempt_id),
                kind,
            };
            self.log.push(&mut self.inner, entry, size);
            self.appended = true;
        } else if self.inner.primary.is_some() && !self.inner.events.is_empty() {
            return Err(LogFull::ConsumerBehind);
        } else if self.inner.primary.is_some() || !last_try {
            return Err(LogFull::BudgetFull);
        } else {
            self.inner.last_sequence = sequence;
            self.inner.evicted_through = sequence;
            self.appended = true;
        }
        Ok(sequence)
    }
}

const EVENT_OVERHEAD: usize = 96;
const BUDGET_CHUNK_BYTES: usize = 16 * 1024;
const BUDGET_BATCH_MIN_LIMIT: u64 = 256 * 1024;

impl JobLog {
    fn new_with_capacity(
        job_id: Arc<str>,
        base_sequence: u64,
        max_events: usize,
        max_bytes: usize,
        budget: Arc<ByteBudget>,
        events_cap: usize,
    ) -> Self {
        Self {
            job_id,
            inner: Mutex::new(LogInner {
                events: VecDeque::with_capacity(events_cap),
                terminal: None,
                lifecycle: Vec::new(),
                bytes: 0,
                local_budget_credit: 0,
                last_sequence: base_sequence,
                evicted_through: 0,
                finished: false,
                aborted: None,
                primary: None,
                last_attempt_id: None,
                waker: None,
                extra_wakers: Vec::new(),
            }),
            followers: AtomicUsize::new(0),
            consumed: Notify::new(),
            consumed_waiters: AtomicUsize::new(0),
            budget,
            max_events: max_events.max(2),
            max_bytes,
            compactable: AtomicBool::new(false),
        }
    }

    pub(crate) fn new(
        job_id: Arc<str>,
        base_sequence: u64,
        max_events: usize,
        max_bytes: usize,
        budget: Arc<ByteBudget>,
    ) -> Self {
        Self::new_with_capacity(job_id, base_sequence, max_events, max_bytes, budget, 0)
    }

    pub(crate) fn new_prealloc(
        job_id: Arc<str>,
        base_sequence: u64,
        max_events: usize,
        max_bytes: usize,
        budget: Arc<ByteBudget>,
    ) -> Self {
        Self::new_with_capacity(job_id, base_sequence, max_events, max_bytes, budget, 4)
    }

    pub(crate) fn finish_direct_prealloc(
        mut log: Arc<Self>,
        base_sequence: u64,
        attempt_id: Arc<str>,
        worker_id: Arc<str>,
        at_ms: u64,
    ) -> (Arc<Self>, LogSubscription) {
        let total = 2 * EVENT_OVERHEAD;
        if !log.budget.try_reserve(total) {
            log.budget.force_reserve(total);
        }
        let log_mut = Arc::get_mut(&mut log).expect("preallocated log is uniquely owned");
        let inner = log_mut.inner.get_mut();
        let accepted = LogEntry {
            sequence: base_sequence + 1,
            at_ms,
            attempt_id: None,
            kind: CompactEventKind::Accepted,
        };
        let assigned = LogEntry {
            sequence: base_sequence + 2,
            at_ms,
            attempt_id: Some(Arc::clone(&attempt_id)),
            kind: CompactEventKind::Assigned {
                worker_id,
                attempt_number: 1,
            },
        };
        inner.events.push_back(accepted);
        inner.events.push_back(assigned);
        inner.bytes = total;
        inner.last_sequence = base_sequence + 2;
        inner.primary = Some(0);
        inner.last_attempt_id = Some(attempt_id);
        *log_mut.followers.get_mut() = 1;
        let sub = LogSubscription {
            log: Arc::clone(&log),
        };
        (log, sub)
    }

    pub(crate) fn job_id(&self) -> &str {
        &self.job_id
    }

    pub(crate) fn notify_consumed(&self) {
        if self.consumed_waiters.load(Ordering::Acquire) > 0 {
            self.consumed.notify_waiters();
        }
    }

    /// Marks every sequence up to the log's base as unreadable.
    pub(crate) fn mark_lost_before_base(&self) {
        let mut inner = self.lock();
        if inner.events.is_empty() && inner.terminal.is_none() {
            inner.evicted_through = inner.last_sequence;
        }
    }

    fn lock(&self) -> MutexGuard<'_, LogInner> {
        self.inner.lock()
    }

    fn flush_credit(&self, inner: &mut LogInner) {
        let credit = std::mem::take(&mut inner.local_budget_credit);
        if credit > 0 {
            self.budget.release(credit);
        }
    }

    fn try_reserve_budget(&self, inner: &mut LogInner, needed: usize, allow_batch: bool) -> bool {
        let batching = allow_batch && self.budget.limit() >= BUDGET_BATCH_MIN_LIMIT;
        if inner.local_budget_credit >= needed {
            inner.local_budget_credit -= needed;
            if !batching {
                self.flush_credit(inner);
            } else if inner.local_budget_credit > BUDGET_CHUNK_BYTES {
                let excess = inner.local_budget_credit - BUDGET_CHUNK_BYTES;
                inner.local_budget_credit = BUDGET_CHUNK_BYTES;
                self.budget.release(excess);
            }
            return true;
        }
        let deficit = needed - inner.local_budget_credit;
        if batching {
            let max_chunk = (self.budget.limit() / 4).min(self.max_bytes as u64) as usize;
            let chunk = deficit.max(BUDGET_CHUNK_BYTES).min(max_chunk.max(deficit));
            if self.budget.try_reserve(chunk) {
                inner.local_budget_credit = chunk - deficit;
                return true;
            }
            if chunk == deficit {
                return false;
            }
        }
        if self.budget.try_reserve(deficit) {
            inner.local_budget_credit = 0;
            return true;
        }
        false
    }

    fn evict_front_to_credit(inner: &mut LogInner) {
        let entry = inner.events.pop_front().expect("front exists");
        let size = entry.accounted_bytes();
        inner.bytes -= size;
        inner.local_budget_credit += size;
        inner.evicted_through = entry.sequence;
        if entry.is_lifecycle() {
            inner.lifecycle.push(entry);
        }
    }

    /// Whether the front event may be dropped: always without a primary
    /// consumer, otherwise only once that consumer has read it.
    fn front_evictable(inner: &LogInner) -> bool {
        match (inner.events.front(), inner.primary) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(front), Some(consumed)) => front.sequence <= consumed,
        }
    }

    /// Drops evictable events until `needed` more bytes fit this log and the
    /// shared budget, then reserves them. Returns false without reserving when
    /// they cannot fit.
    fn reserve(&self, inner: &mut LogInner, needed: usize, allow_batch: bool) -> bool {
        loop {
            let over_local = inner.events.len() >= self.max_events
                || inner.bytes.saturating_add(needed) > self.max_bytes;
            if !over_local && self.try_reserve_budget(inner, needed, allow_batch) {
                return true;
            }
            if !Self::front_evictable(inner) {
                self.flush_credit(inner);
                return false;
            }
            Self::evict_front_to_credit(inner);
        }
    }

    fn push(&self, inner: &mut LogInner, entry: LogEntry, size: usize) {
        inner.last_sequence = entry.sequence;
        inner.bytes += size;
        inner.events.push_back(entry);
    }

    #[cfg(test)]
    pub(crate) fn append(&self, attempt_id: Option<String>, kind: EventKind, at_ms: u64) -> u64 {
        let (sequence, wakers) =
            self.append_deferred(attempt_id.map(Arc::<str>::from), kind, at_ms);
        wakers.wake();
        sequence
    }

    pub(crate) fn append_deferred(
        &self,
        attempt_id: Option<Arc<str>>,
        kind: EventKind,
        at_ms: u64,
    ) -> (u64, PendingWakers) {
        let mut inner = self.lock();
        if inner.finished {
            return (inner.last_sequence, PendingWakers::empty());
        }
        let size = EVENT_OVERHEAD;
        if !self.reserve(&mut inner, size, false) {
            self.budget.force_reserve(size);
        }
        let sequence = inner.last_sequence + 1;
        let finished = matches!(kind, EventKind::Finished { .. });
        let attempt_id = attempt_id.map(|id| {
            if let Some(cached) = &inner.last_attempt_id
                && cached.as_ref() == id.as_ref()
            {
                return Arc::clone(cached);
            }
            inner.last_attempt_id = Some(Arc::clone(&id));
            id
        });
        let entry = LogEntry {
            sequence,
            at_ms,
            attempt_id,
            kind: CompactEventKind::from_event_kind(kind),
        };
        if finished {
            inner.last_attempt_id = None;
        }
        self.push(&mut inner, entry, size);
        inner.finished = finished;
        if finished {
            self.flush_credit(&mut inner);
        }
        (sequence, inner.take_wakers())
    }

    pub(crate) fn append_finished_deferred(
        &self,
        attempt_id: Option<Arc<str>>,
        finished: FinishedData,
        at_ms: u64,
        ephemeral: bool,
    ) -> (PendingWakers, VecDeque<LogEntry>, bool) {
        let mut inner = self.lock();
        let wakers = if !inner.finished {
            let size = EVENT_OVERHEAD;
            if !self.reserve(&mut inner, size, false) {
                self.budget.force_reserve(size);
            }
            let sequence = inner.last_sequence + 1;
            let entry = LogEntry {
                sequence,
                at_ms,
                attempt_id,
                kind: CompactEventKind::Finished(Box::new(finished)),
            };
            inner.last_attempt_id = None;
            self.push(&mut inner, entry, size);
            inner.finished = true;
            self.flush_credit(&mut inner);
            inner.take_wakers()
        } else {
            PendingWakers::empty()
        };
        let compacted = if ephemeral {
            self.compactable.store(true, Ordering::SeqCst);
            if self.followers.load(Ordering::SeqCst) == 0 {
                self.compact_locked(&mut inner)
            } else {
                VecDeque::new()
            }
        } else {
            inner.primary = None;
            if inner.events.capacity() > inner.events.len() + 16 {
                inner.events.shrink_to_fit();
            }
            VecDeque::new()
        };
        let notify_consumed = self.consumed_waiters.load(Ordering::Acquire) > 0;
        (wakers, compacted, notify_consumed)
    }

    pub(crate) fn append_output_batch_owned<R>(
        &self,
        attempt_id: &str,
        at_ms: u64,
        f: impl FnOnce(&mut OutputBatch<'_>) -> R,
    ) -> (R, PendingWakers) {
        let inner = self.lock();
        let mut batch = OutputBatch {
            log: self,
            inner,
            attempt_id: None,
            attempt_id_str: attempt_id,
            at_ms,
            appended: false,
        };
        let result = f(&mut batch);
        let wakers = if batch.appended {
            batch.inner.take_wakers()
        } else {
            PendingWakers::empty()
        };
        (result, wakers)
    }

    pub(crate) fn append_output_owned(
        &self,
        attempt_id: &str,
        data: &mut Bytes,
        metadata: &mut Metadata,
        progress: bool,
        at_ms: u64,
        last_try: bool,
    ) -> Result<(u64, PendingWakers), LogFull> {
        let (result, wakers) = self.append_output_batch_owned(attempt_id, at_ms, |batch| {
            batch.push_owned(data, metadata, progress, last_try)
        });
        match result {
            Ok(sequence) => Ok((sequence, wakers)),
            Err(cause) => {
                debug_assert!(wakers.is_empty());
                Err(cause)
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn append_output(
        &self,
        attempt_id: &str,
        data: &Bytes,
        metadata: &Metadata,
        progress: bool,
        at_ms: u64,
        last_try: bool,
    ) -> Result<u64, LogFull> {
        let mut owned_data = data.clone();
        let mut owned_meta = metadata.clone();
        let (seq, wakers) = self.append_output_owned(
            attempt_id,
            &mut owned_data,
            &mut owned_meta,
            progress,
            at_ms,
            last_try,
        )?;
        wakers.wake();
        Ok(seq)
    }

    pub(crate) fn abort_deferred(&self, reason: &str) -> (PendingWakers, bool) {
        let mut inner = self.lock();
        if inner.finished || inner.aborted.is_some() {
            return (PendingWakers::empty(), false);
        }
        inner.aborted = Some(reason.to_owned());
        let wakers = inner.take_wakers();
        let notify_consumed = self.consumed_waiters.load(Ordering::Acquire) > 0;
        (wakers, notify_consumed)
    }

    /// Management inspection snapshot: preserves lifecycle events (`Accepted`,
    /// `Assigned`, `AttemptRestarted`) even after `compact_finished` drops
    /// streaming `Output` chunks from `events`, while leaving `read_after` /
    /// `Watch` cursor semantics untouched.
    pub(crate) fn inspect_events(&self) -> Vec<ExecutionEvent> {
        let inner = self.lock();
        let job_id = self.job_id.as_ref();
        if inner.evicted_through == 0 {
            return inner
                .events
                .iter()
                .chain(inner.terminal.iter())
                .map(|entry| entry.clone().into_execution_event(job_id))
                .collect();
        }
        let extra = usize::from(inner.terminal.is_some());
        let mut out = Vec::with_capacity(inner.lifecycle.len() + inner.events.len() + extra);
        for entry in &inner.lifecycle {
            if entry.sequence <= inner.evicted_through {
                out.push(entry.clone().into_execution_event(job_id));
            }
        }
        for entry in inner.events.iter().chain(inner.terminal.iter()) {
            out.push(entry.clone().into_execution_event(job_id));
        }
        out
    }

    /// Events after `after`, and whether the log is finished. `after == 0`
    /// starts at the oldest event still held and never fails; a non-zero
    /// `after` that was already dropped gives `Err` with the oldest readable
    /// sequence.
    pub(crate) fn read_after(&self, after: u64) -> Result<(Vec<ExecutionEvent>, bool), u64> {
        let mut buf = EntryQueue::new();
        let to_events = |mut buf: EntryQueue| {
            let job_id = self.job_id.as_ref();
            let mut events = Vec::with_capacity(buf.len());
            while let Some(entry) = buf.pop_front() {
                events.push(entry.into_execution_event(job_id));
            }
            events
        };
        match self.read_after_entries_into(after, false, &mut buf, None) {
            Ok(finished) => Ok((to_events(buf), finished)),
            Err(LogReadError::CursorExpired(oldest)) => Err(oldest),
            Err(LogReadError::Aborted(_)) => Ok((to_events(buf), true)),
        }
    }

    pub(crate) fn read_after_entries_into(
        &self,
        after: u64,
        track_primary: bool,
        out: &mut EntryQueue,
        waker: Option<&Waker>,
    ) -> Result<bool, LogReadError> {
        let (finished, marked) = {
            let mut inner = self.lock();
            if after != 0 && after < inner.evicted_through {
                return Err(LogReadError::CursorExpired(inner.evicted_through + 1));
            }
            if after >= inner.last_sequence {
                if let Some(reason) = &inner.aborted {
                    return Err(LogReadError::Aborted(reason.clone()));
                }
                if !inner.finished
                    && let Some(waker) = waker
                {
                    inner.register_waker(waker, self.followers.load(Ordering::Acquire) <= 1);
                }
                return Ok(inner.finished);
            }
            let before_len = out.len();
            if let Some(term) = &inner.terminal {
                if term.sequence > after {
                    out.push_back(term.clone());
                }
            } else {
                let start = inner
                    .events
                    .partition_point(|entry| entry.sequence <= after);
                let count = inner.events.len() - start;
                out.reserve(count);
                for entry in inner.events.range(start..) {
                    out.push_back(entry.clone());
                }
            }
            let added = out.len() - before_len;
            let mut marked = false;
            if track_primary && added > 0 {
                let last_non_terminal = out.back().and_then(|last| {
                    if !last.is_finished() {
                        Some(last.sequence)
                    } else if added >= 2 {
                        out.get_from_end(1).map(|prev| prev.sequence)
                    } else {
                        None
                    }
                });
                if let Some(seq) = last_non_terminal
                    && let Some(consumed) = inner.primary.as_mut()
                    && seq > *consumed
                {
                    *consumed = seq;
                    marked = true;
                }
            }
            if added == 0 {
                if let Some(reason) = &inner.aborted {
                    return Err(LogReadError::Aborted(reason.clone()));
                }
                if !inner.finished
                    && let Some(waker) = waker
                {
                    inner.register_waker(waker, self.followers.load(Ordering::Acquire) <= 1);
                }
            }
            (inner.finished, marked)
        };
        if marked {
            self.notify_consumed();
        }
        Ok(finished)
    }

    pub(crate) fn subscribe(self: &Arc<Self>) -> LogSubscription {
        self.followers.fetch_add(1, Ordering::AcqRel);
        LogSubscription {
            log: Arc::clone(self),
        }
    }

    pub(crate) fn arm_consumed_waiter(&self) -> ArmedConsumedWaiter<'_> {
        self.consumed_waiters.fetch_add(1, Ordering::AcqRel);
        let waiter = ConsumedWaiter { log: self };
        let mut notified = Box::pin(self.consumed.notified());
        notified.as_mut().enable();
        ArmedConsumedWaiter {
            notified,
            _waiter: waiter,
        }
    }

    pub(crate) fn set_primary(&self, enabled: bool) {
        let mut inner = self.lock();
        inner.primary = enabled.then_some(0);
        if !enabled && inner.finished && inner.events.capacity() > inner.events.len() + 16 {
            inner.events.shrink_to_fit();
        }
        drop(inner);
        self.notify_consumed();
    }

    #[cfg(test)]
    pub(crate) fn mark_consumed(&self, sequence: u64) {
        let mut inner = self.lock();
        if let Some(consumed) = inner.primary.as_mut()
            && sequence > *consumed
        {
            *consumed = sequence;
        }
        drop(inner);
        // Only a writer that found this consumer behind waits for it, and it
        // registers its waiter before retrying its append under the log lock:
        // either that retry sees this progress, or `consumed_waiters > 0` here.
        self.notify_consumed();
    }

    fn compact_locked(&self, inner: &mut LogInner) -> VecDeque<LogEntry> {
        if !inner.finished {
            return VecDeque::new();
        }
        if inner.terminal.is_some() {
            self.flush_credit(inner);
            return VecDeque::new();
        }
        let finished_at = inner.last_sequence;
        let keep_from = inner
            .primary
            .map_or(finished_at, |consumed| (consumed + 1).min(finished_at));
        if keep_from == finished_at {
            let Some(last) = inner.events.pop_back() else {
                self.flush_credit(inner);
                return std::mem::take(&mut inner.events);
            };
            let keep_bytes = last.accounted_bytes();
            if let Some(evicted_back) = inner.events.back() {
                inner.evicted_through = evicted_back.sequence;
            }
            let evicted_bytes = inner.bytes.saturating_sub(keep_bytes);
            let credit = std::mem::take(&mut inner.local_budget_credit);
            inner.bytes = keep_bytes;
            let release = evicted_bytes + credit;
            if release > 0 {
                self.budget.release(release);
            }
            inner.terminal = Some(last);
            inner.last_attempt_id = None;
            let mut evicted = std::mem::take(&mut inner.events);
            if inner.lifecycle.is_empty()
                && !evicted.is_empty()
                && evicted.capacity() <= evicted.len() + 4
                && evicted.iter().all(LogEntry::is_lifecycle)
            {
                inner.lifecycle = Vec::from(evicted);
                return VecDeque::new();
            }
            while evicted.front().is_some_and(LogEntry::is_lifecycle) {
                inner
                    .lifecycle
                    .push(evicted.pop_front().expect("front exists"));
            }
            let mut idx = 0;
            while idx < evicted.len() {
                if evicted[idx].is_lifecycle() {
                    if let Some(entry) = evicted.remove(idx) {
                        inner.lifecycle.push(entry);
                    }
                } else {
                    idx += 1;
                }
            }
            return evicted;
        }
        let mut dropped = VecDeque::new();
        let mut evicted_bytes = 0usize;
        while inner
            .events
            .front()
            .is_some_and(|entry| entry.sequence < keep_from)
        {
            let entry = inner.events.pop_front().expect("front exists");
            let size = entry.accounted_bytes();
            inner.bytes -= size;
            evicted_bytes += size;
            inner.evicted_through = entry.sequence;
            if entry.is_lifecycle() {
                inner.lifecycle.push(entry);
            } else {
                dropped.push_back(entry);
            }
        }
        let credit = std::mem::take(&mut inner.local_budget_credit);
        let release = evicted_bytes + credit;
        if release > 0 {
            self.budget.release(release);
        }
        dropped
    }

    pub(crate) fn compact_finished(&self) -> VecDeque<LogEntry> {
        let mut inner = self.lock();
        self.compact_locked(&mut inner)
    }

    /// Clears the primary consumer, compacts if finished and unfollowed, and
    /// returns whether the log has finished — all in one lock acquisition.
    pub(crate) fn release_primary_and_check_finished(&self) -> bool {
        let (finished, dropped) = {
            let mut inner = self.lock();
            inner.primary = None;
            let dropped = if self.compactable.load(Ordering::SeqCst)
                && self.followers.load(Ordering::SeqCst) == 0
            {
                self.compact_locked(&mut inner)
            } else {
                VecDeque::new()
            };
            (inner.finished, dropped)
        };
        drop(dropped);
        self.notify_consumed();
        finished
    }

    /// An ephemeral job finished: its log keeps only the outcome once nobody
    /// follows it any more (now, or when the last follower lets go). Writers
    /// waiting on the consumer are woken to see the end. Returns what was
    /// compacted now.
    #[cfg(test)]
    pub(crate) fn finish_ephemeral(&self) -> VecDeque<LogEntry> {
        self.compactable.store(true, Ordering::SeqCst);
        let removed = self.compact_if_unfollowed();
        self.notify_consumed();
        removed
    }

    pub(crate) fn compact_if_unfollowed(&self) -> VecDeque<LogEntry> {
        if self.compactable.load(Ordering::SeqCst) && self.followers.load(Ordering::SeqCst) == 0 {
            self.compact_finished()
        } else {
            VecDeque::new()
        }
    }

    pub(crate) fn bytes(&self) -> usize {
        self.lock().bytes
    }
}

impl Drop for JobLog {
    fn drop(&mut self) {
        let inner = self.inner.get_mut();
        let total = inner.bytes + inner.local_budget_credit;
        if total > 0 {
            self.budget.release(total);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log(max_events: usize, max_bytes: usize, global: u64) -> JobLog {
        JobLog::new(
            "job".into(),
            1 << 32,
            max_events,
            max_bytes,
            Arc::new(ByteBudget::new(global)),
        )
    }

    fn output_try(log: &JobLog, size: usize, last_try: bool) -> Result<u64, LogFull> {
        log.append_output(
            "a",
            &Bytes::from(vec![0; size]),
            &Metadata::new(),
            false,
            0,
            last_try,
        )
    }

    fn output(log: &JobLog, size: usize) -> Result<u64, LogFull> {
        output_try(log, size, true)
    }

    #[test]
    fn primary_consumer_back_pressures_instead_of_losing_output() {
        let log = log(4, 1 << 20, 1 << 30);
        log.set_primary(true);
        for _ in 0..4 {
            assert!(output(&log, 10).is_ok());
        }
        assert_eq!(output(&log, 10), Err(LogFull::ConsumerBehind));
        let (events, _) = log.read_after(0).unwrap();
        log.mark_consumed(events[1].sequence);
        assert!(output(&log, 10).is_ok());
        // A cursor older than what is held reports the gap; 0 starts at the
        // oldest event still held.
        assert!(log.read_after(events[0].sequence - 1).is_err());
        assert_eq!(log.read_after(0).unwrap().0[0].sequence, events[1].sequence);
    }

    #[test]
    fn without_primary_oldest_events_are_dropped_and_reported() {
        let log = log(2, 1 << 20, 1 << 30);
        let first = output(&log, 10).ok().unwrap();
        output(&log, 10).ok().unwrap();
        output(&log, 10).ok().unwrap();
        assert_eq!(log.read_after(first - 1), Err(first + 1));
        assert_eq!(log.read_after(first).unwrap().0.len(), 2);
    }

    #[test]
    fn the_shared_budget_is_never_exceeded_by_output() {
        let limit = 700;
        let budget = Arc::new(ByteBudget::new(limit));
        let a = JobLog::new("a".into(), 0, 100, 1 << 20, budget.clone());
        let b = JobLog::new("b".into(), 0, 100, 1 << 20, budget.clone());
        b.set_primary(true);
        assert!(output(&a, 200).is_ok());
        assert!(output(&b, 200).is_ok());
        // Its own unread output is in the way: wait for the consumer.
        assert_eq!(output(&b, 200), Err(LogFull::ConsumerBehind));
        // Caught up, it gives up its own events but never forces past the
        // limit: when other jobs hold the budget it gets `BudgetFull`, and its
        // writer keeps retrying instead of writing past the limit.
        let (events, _) = b.read_after(0).unwrap();
        b.mark_consumed(events[0].sequence);
        assert!(output(&b, 200).is_ok());
        assert!(budget.used() <= limit);
        let mut caught_up = Vec::new();
        for name in ["c", "d", "e", "f"] {
            let log = JobLog::new(name.into(), 0, 100, 1 << 20, budget.clone());
            log.set_primary(true);
            assert_eq!(output(&log, 200), Err(LogFull::BudgetFull));
            assert!(budget.used() <= limit);
            caught_up.push(log);
        }
        // Without a primary consumer the first try reports the full budget;
        // only the last try drops the event, recording a cursor gap.
        let g = JobLog::new("g".into(), 100, 100, 1 << 20, budget.clone());
        assert_eq!(output_try(&g, 200, false), Err(LogFull::BudgetFull));
        let dropped = output_try(&g, 200, true).unwrap();
        assert_eq!(g.read_after(100), Err(dropped + 1));
        assert!(g.read_after(0).unwrap().0.is_empty());
        assert!(budget.used() <= limit);
        // Lifecycle events are the only allowance past the limit.
        let before = budget.used();
        g.append(None, EventKind::Accepted, 0);
        assert_eq!(budget.used(), before + EVENT_OVERHEAD as u64);
        drop((a, b, g, caught_up));
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn consumer_progress_is_sent_only_to_a_waiting_writer() {
        let log = log(4, 1 << 20, 1 << 20);
        log.set_primary(true);
        // Nobody waits for this consumer: waiter count stays zero.
        log.mark_consumed(5);
        assert_eq!(log.consumed_waiters.load(Ordering::Acquire), 0);
        let notified = log.arm_consumed_waiter();
        log.mark_consumed(6);
        notified.await;
    }

    #[test]
    fn a_finished_log_keeps_only_unread_events_and_its_outcome() {
        let budget = Arc::new(ByteBudget::new(1 << 20));
        let finish = |log: &JobLog| {
            log.append(
                None,
                EventKind::Finished {
                    state: super::super::api::JobState::Succeeded,
                    outputs: Vec::new(),
                    error: None,
                    handler_duration_ms: None,
                },
                0,
            )
        };
        // Without a primary consumer only Finished stays.
        let log = JobLog::new("a".into(), 100, 100, 1 << 20, budget.clone());
        log.append(None, EventKind::Accepted, 0);
        let first = output(&log, 1_000).unwrap();
        output(&log, 1_000).unwrap();
        log.compact_finished();
        assert_eq!(log.read_after(0).unwrap().0.len(), 3, "not finished yet");
        let finished = finish(&log);
        log.compact_finished();
        let (events, done) = log.read_after(0).unwrap();
        assert!(done);
        assert_eq!(
            events.iter().map(|e| e.sequence).collect::<Vec<_>>(),
            vec![finished]
        );
        assert_eq!(log.read_after(first), Err(finished));
        assert_eq!(budget.used(), EVENT_OVERHEAD as u64);

        // A primary consumer keeps what it has not read, until it lets go.
        let log = JobLog::new("b".into(), 100, 100, 1 << 20, budget.clone());
        log.set_primary(true);
        let read = output(&log, 1_000).unwrap();
        let unread = output(&log, 1_000).unwrap();
        log.mark_consumed(read);
        let finished = finish(&log);
        log.compact_finished();
        let kept: Vec<u64> = log
            .read_after(read)
            .unwrap()
            .0
            .iter()
            .map(|e| e.sequence)
            .collect();
        assert_eq!(kept, vec![unread, finished]);
        log.set_primary(false);
        log.compact_finished();
        assert_eq!(log.read_after(0).unwrap().0.len(), 1);
    }

    #[test]
    fn a_followed_log_is_compacted_by_its_last_follower() {
        let budget = Arc::new(ByteBudget::new(1 << 20));
        let log = Arc::new(JobLog::new("f".into(), 100, 100, 1 << 20, budget));
        let first = log.subscribe();
        let second = log.subscribe();
        log.append(None, EventKind::Accepted, 0);
        output(&log, 100).unwrap();
        log.append(
            None,
            EventKind::Finished {
                state: super::super::api::JobState::Succeeded,
                outputs: Vec::new(),
                error: None,
                handler_duration_ms: None,
            },
            0,
        );
        log.finish_ephemeral();
        assert_eq!(
            log.read_after(0).unwrap().0.len(),
            3,
            "followers still reading"
        );
        drop(first);
        assert_eq!(log.read_after(0).unwrap().0.len(), 3, "one follower left");
        drop(second);
        assert_eq!(log.read_after(0).unwrap().0.len(), 1);
    }

    #[test]
    fn budgeted_bytes_hold_their_permit_until_the_last_clone() {
        let budget = Arc::new(ByteBudget::new(100));
        let mut permit = Permit::new(budget.clone());
        assert!(permit.grow(60));
        assert!(!permit.grow(60));
        let bytes = budgeted_bytes(Bytes::from(vec![1u8; 60]), permit);
        let clone = bytes.slice(10..20);
        drop(bytes);
        assert_eq!(budget.used(), 60);
        drop(clone);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn finished_outputs_do_not_count_against_event_budget() {
        let budget = Arc::new(ByteBudget::new(1_000));
        let log = JobLog::new("j".into(), 0, 100, 1_000, budget.clone());
        log.append(
            None,
            EventKind::Finished {
                state: super::super::api::JobState::Succeeded,
                outputs: vec![super::super::api::Object::inline(vec![0u8; 1 << 20])],
                error: None,
                handler_duration_ms: None,
            },
            0,
        );
        assert_eq!(budget.used(), EVENT_OVERHEAD as u64);
    }

    #[test]
    fn read_after_slices_sorted_log_and_budget_checks_overflow() {
        let budget = Arc::new(ByteBudget::new(u64::MAX));
        assert!(budget.try_reserve(100));
        assert!(!budget.try_reserve(usize::MAX));
        assert_eq!(budget.used(), 100);
        budget.release(100);

        let log = log(10, 1 << 20, 1 << 20);
        let mut seqs = Vec::new();
        for _ in 0..5 {
            seqs.push(output(&log, 8).unwrap());
        }
        assert_eq!(
            log.read_after(0)
                .unwrap()
                .0
                .iter()
                .map(|e| e.sequence)
                .collect::<Vec<_>>(),
            seqs
        );
        assert_eq!(
            log.read_after(seqs[2])
                .unwrap()
                .0
                .iter()
                .map(|e| e.sequence)
                .collect::<Vec<_>>(),
            vec![seqs[3], seqs[4]]
        );
        assert!(log.read_after(seqs[4]).unwrap().0.is_empty());
        assert!(log.read_after(seqs[4] + 10).unwrap().0.is_empty());
    }

    #[test]
    fn inspect_events_preserves_lifecycle_after_compaction_frees_outputs() {
        let log = log(10, 1 << 20, 1 << 20);
        log.append(None, EventKind::Accepted, 1_000);
        log.append(
            Some("att-1".into()),
            EventKind::Assigned {
                worker_id: "w-1".into(),
                attempt_number: 1,
            },
            1_010,
        );
        output(&log, 4_096).unwrap();
        log.append(
            None,
            EventKind::AttemptRestarted {
                previous_attempt_id: "att-1".into(),
                reason: super::super::api::ErrorInfo::new("worker_lost", "session ended", true),
            },
            1_200,
        );
        log.append(
            Some("att-2".into()),
            EventKind::Assigned {
                worker_id: "w-2".into(),
                attempt_number: 2,
            },
            1_220,
        );
        output(&log, 4_096).unwrap();
        log.append(
            Some("att-2".into()),
            EventKind::Finished {
                state: super::super::api::JobState::Succeeded,
                outputs: Vec::new(),
                error: None,
                handler_duration_ms: Some(42),
            },
            1_300,
        );
        log.compact_finished();

        // Watch / read_after only sees Finished (streaming output bytes freed).
        let (stream_events, finished) = log.read_after(0).unwrap();
        assert!(finished);
        assert_eq!(stream_events.len(), 1);
        assert!(matches!(stream_events[0].kind, EventKind::Finished { .. }));
        assert_eq!(log.bytes(), EVENT_OVERHEAD);

        // Management inspection reconstructs the full lifecycle for Execution Waterfall.
        let inspected = log.inspect_events();
        assert_eq!(inspected.len(), 5);
        assert!(matches!(inspected[0].kind, EventKind::Accepted));
        assert!(matches!(inspected[1].kind, EventKind::Assigned { .. }));
        assert!(matches!(
            inspected[2].kind,
            EventKind::AttemptRestarted { .. }
        ));
        assert!(matches!(inspected[3].kind, EventKind::Assigned { .. }));
        assert!(matches!(
            inspected[4].kind,
            EventKind::Finished {
                handler_duration_ms: Some(42),
                ..
            }
        ));
    }

    #[test]
    fn compacted_log_drops_vecdeque_capacity_and_returns_batched_budget_credit() {
        assert!(std::mem::size_of::<LogEntry>() <= 72);
        let budget = Arc::new(ByteBudget::new(16 * 1024 * 1024));
        let log = JobLog::new("s2-job".into(), 0, 128, 4 * 1024 * 1024, budget.clone());
        log.append(None, EventKind::Accepted, 1);
        log.append(
            Some("att-1".into()),
            EventKind::Assigned {
                worker_id: "w-1".into(),
                attempt_number: 1,
            },
            2,
        );
        for _ in 0..64 {
            output(&log, 1024).unwrap();
        }
        assert!(log.lock().events.capacity() >= 66);
        let finished = log.append(
            Some("att-1".into()),
            EventKind::Finished {
                state: JobState::Succeeded,
                outputs: Vec::new(),
                error: None,
                handler_duration_ms: Some(5),
            },
            3,
        );
        assert_eq!(log.lock().local_budget_credit, 0);
        let dropped = log.compact_finished();
        assert_eq!(dropped.len(), 64);
        {
            let inner = log.lock();
            assert_eq!(inner.events.capacity(), 0);
            assert!(inner.terminal.is_some());
            assert_eq!(inner.local_budget_credit, 0);
        }
        assert_eq!(budget.used(), EVENT_OVERHEAD as u64);
        assert_eq!(log.read_after(0).unwrap().0.len(), 1);
        assert_eq!(log.read_after(1), Err(finished));
        assert_eq!(log.inspect_events().len(), 3);
        drop(log);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn durable_finished_log_shrinks_excess_vecdeque_slack() {
        let budget = Arc::new(ByteBudget::new(16 * 1024 * 1024));
        let log = JobLog::new(
            "durable-job".into(),
            0,
            128,
            4 * 1024 * 1024,
            budget.clone(),
        );
        log.set_primary(true);
        log.append(None, EventKind::Accepted, 1);
        for _ in 0..64 {
            output(&log, 64).unwrap();
        }
        let finished = log.append(
            None,
            EventKind::Finished {
                state: JobState::Succeeded,
                outputs: Vec::new(),
                error: None,
                handler_duration_ms: None,
            },
            2,
        );
        let before_cap = log.lock().events.capacity();
        assert!(before_cap > 66 + 16);
        log.set_primary(false);
        let after_cap = log.lock().events.capacity();
        assert!(
            after_cap <= 66 + 16,
            "before={before_cap} after={after_cap}"
        );
        let (events, done) = log.read_after(0).unwrap();
        assert!(done);
        assert_eq!(events.len(), 66);
        assert_eq!(events.last().unwrap().sequence, finished);
        drop(log);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn batched_budget_falls_back_to_exact_reservation_near_limit() {
        let limit = 256 * 1024 + 512;
        let budget = Arc::new(ByteBudget::new(limit));
        assert!(budget.try_reserve((limit - 2048) as usize));
        let log = JobLog::new("tight".into(), 0, 16, 64 * 1024, budget.clone());
        assert!(output(&log, 1024).is_ok());
        assert_eq!(log.lock().local_budget_credit, 0);
        assert_eq!(budget.used(), limit - 2048 + (EVENT_OVERHEAD + 1024) as u64);
        drop(log);
        budget.release((limit - 2048) as usize);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn lazy_lifecycle_preserves_inspect_events_across_eviction_and_compaction() {
        let budget = Arc::new(ByteBudget::new(1 << 20));
        let prealloc = Arc::new(JobLog::new_prealloc(
            "prealloc".into(),
            0,
            16,
            1 << 20,
            budget.clone(),
        ));
        let (prealloc, sub) =
            JobLog::finish_direct_prealloc(prealloc, 0, "att-1".into(), "w-1".into(), 10);
        assert_eq!(prealloc.lock().lifecycle.capacity(), 0);
        assert_eq!(prealloc.inspect_events().len(), 2);
        prealloc.append(
            Some("att-1".into()),
            EventKind::Finished {
                state: JobState::Succeeded,
                outputs: Vec::new(),
                error: None,
                handler_duration_ms: None,
            },
            20,
        );
        prealloc.set_primary(false);
        drop(sub);
        let dropped = prealloc.compact_finished();
        assert!(dropped.is_empty());
        let inspected = prealloc.inspect_events();
        assert_eq!(inspected.len(), 3);
        assert!(matches!(inspected[0].kind, EventKind::Accepted));
        assert!(matches!(inspected[1].kind, EventKind::Assigned { .. }));
        assert!(matches!(inspected[2].kind, EventKind::Finished { .. }));

        let small = JobLog::new("small".into(), 0, 2, 1 << 20, budget.clone());
        small.append(None, EventKind::Accepted, 1);
        small.append(
            Some("att-1".into()),
            EventKind::Assigned {
                worker_id: "w-1".into(),
                attempt_number: 1,
            },
            2,
        );
        output(&small, 32).unwrap();
        output(&small, 32).unwrap();
        small.append(
            Some("att-1".into()),
            EventKind::AttemptRestarted {
                previous_attempt_id: "att-1".into(),
                reason: ErrorInfo::new("worker_lost", "lost", true),
            },
            3,
        );
        small.append(
            Some("att-2".into()),
            EventKind::Assigned {
                worker_id: "w-2".into(),
                attempt_number: 2,
            },
            4,
        );
        let pre_finish = small.inspect_events();
        assert_eq!(pre_finish.len(), 4);
        assert!(matches!(pre_finish[0].kind, EventKind::Accepted));
        assert!(matches!(pre_finish[1].kind, EventKind::Assigned { .. }));
        assert!(matches!(
            pre_finish[2].kind,
            EventKind::AttemptRestarted { .. }
        ));
        assert!(matches!(pre_finish[3].kind, EventKind::Assigned { .. }));
        output(&small, 32).unwrap();
        small.append(
            Some("att-2".into()),
            EventKind::Finished {
                state: JobState::Succeeded,
                outputs: Vec::new(),
                error: None,
                handler_duration_ms: None,
            },
            5,
        );
        small.compact_finished();
        let after_compact = small.inspect_events();
        assert_eq!(after_compact.len(), 5);
        assert!(matches!(after_compact[0].kind, EventKind::Accepted));
        assert!(matches!(after_compact[1].kind, EventKind::Assigned { .. }));
        assert!(matches!(
            after_compact[2].kind,
            EventKind::AttemptRestarted { .. }
        ));
        assert!(matches!(after_compact[3].kind, EventKind::Assigned { .. }));
        assert!(matches!(after_compact[4].kind, EventKind::Finished { .. }));

        let partial = JobLog::new("partial".into(), 0, 16, 1 << 20, budget);
        partial.set_primary(true);
        partial.append(None, EventKind::Accepted, 1);
        partial.append(
            Some("att-1".into()),
            EventKind::Assigned {
                worker_id: "w-1".into(),
                attempt_number: 1,
            },
            2,
        );
        let out1 = output(&partial, 32).unwrap();
        let out2 = output(&partial, 32).unwrap();
        partial.append(
            Some("att-1".into()),
            EventKind::Finished {
                state: JobState::Succeeded,
                outputs: Vec::new(),
                error: None,
                handler_duration_ms: None,
            },
            3,
        );
        partial.mark_consumed(out1);
        partial.compact_finished();
        let mid = partial.inspect_events();
        assert_eq!(mid.len(), 4);
        assert!(matches!(mid[0].kind, EventKind::Accepted));
        assert!(matches!(mid[1].kind, EventKind::Assigned { .. }));
        assert_eq!(mid[2].sequence, out2);
        assert!(matches!(mid[3].kind, EventKind::Finished { .. }));
        partial.set_primary(false);
        partial.compact_finished();
        let final_events = partial.inspect_events();
        assert_eq!(final_events.len(), 3);
        assert!(matches!(final_events[0].kind, EventKind::Accepted));
        assert!(matches!(final_events[1].kind, EventKind::Assigned { .. }));
        assert!(matches!(final_events[2].kind, EventKind::Finished { .. }));
    }

    #[test]
    fn entry_queue_preserves_fifo_and_reverse_indexing_across_inline_and_overflow() {
        let entry = |sequence| LogEntry {
            sequence,
            at_ms: sequence,
            attempt_id: None,
            kind: CompactEventKind::Accepted,
        };
        let mut q = EntryQueue::new();
        assert!(q.is_empty());
        assert_eq!(q.len(), 0);
        assert!(q.back().is_none());
        assert!(q.get_from_end(0).is_none());
        assert!(q.pop_front().is_none());

        q.reserve(2);
        q.push_back(entry(1));
        q.push_back(entry(2));
        assert_eq!(q.overflow.capacity(), 0);
        assert_eq!(q.back().unwrap().sequence, 2);
        assert_eq!(q.get_from_end(1).unwrap().sequence, 1);
        assert!(q.get_from_end(2).is_none());

        assert_eq!(q.pop_front().unwrap().sequence, 1);
        q.reserve(1);
        q.push_back(entry(3));
        assert_eq!(q.overflow.capacity(), 0);
        assert_eq!(q.back().unwrap().sequence, 3);
        assert_eq!(q.get_from_end(1).unwrap().sequence, 2);

        q.push_back(entry(4));
        q.push_back(entry(5));
        assert_eq!(q.len(), 4);
        assert_eq!(q.pop_front().unwrap().sequence, 2);
        q.push_back(entry(6));
        let reverse: Vec<u64> = (0..q.len())
            .map(|offset| q.get_from_end(offset).unwrap().sequence)
            .collect();
        assert_eq!(reverse, vec![6, 5, 4, 3]);
        assert!(q.get_from_end(4).is_none());

        let mut drained = Vec::new();
        while let Some(item) = q.pop_front() {
            drained.push(item.sequence);
        }
        assert_eq!(drained, vec![3, 4, 5, 6]);
        assert!(q.is_empty());
    }

    #[test]
    fn budgeted_copy_preserves_bytes_and_releases_permit_across_size_tiers() {
        let budget = Arc::new(ByteBudget::new(2048));

        let empty_permit = Permit::new(budget.clone());
        let empty = budgeted_copy(&[], empty_permit);
        assert!(empty.is_empty());
        assert_eq!(budget.used(), 0);

        for len in [1usize, 64, BUDGETED_SMALL_CAP, BUDGETED_SMALL_CAP + 1, 1024] {
            let payload: Vec<u8> = (0..len).map(|i| (i & 0xff) as u8).collect();
            let mut permit = Permit::new(budget.clone());
            assert!(permit.grow(len));
            let bytes = budgeted_copy(&payload, permit);
            assert_eq!(bytes.as_ref(), payload.as_slice());
            let slice = bytes.slice(0..1);
            drop(bytes);
            assert_eq!(budget.used(), len as u64, "len={len}");
            drop(slice);
            assert_eq!(budget.used(), 0, "len={len}");
        }
    }
}
