//! Byte budgets, per-job event logs, and streaming input logs.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use anyserve_proto::v2 as pb;
use bytes::Bytes;
use parking_lot::{Mutex, MutexGuard};
use tokio::sync::futures::Notified;
use tokio::sync::{Notify, watch};

use super::api::{
    ErrorInfo, EventKind, ExecutionEvent, JobState, Metadata, Object, metadata_bytes,
};
use super::state::OneOrMany;
use crate::error::RuntimeError;

// ------------------------------------------------------------------ budgets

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

    pub(crate) fn force_reserve(&self, bytes: usize) {
        self.used.fetch_add(bytes as u64, Ordering::AcqRel);
    }

    pub(crate) fn release(&self, bytes: usize) {
        self.used.fetch_sub(bytes as u64, Ordering::AcqRel);
    }
}

pub(crate) struct Permit {
    budget: Arc<ByteBudget>,
    bytes: usize,
}

impl Permit {
    pub(crate) fn new(budget: Arc<ByteBudget>) -> Self {
        Self { budget, bytes: 0 }
    }

    pub(crate) fn forced(budget: Arc<ByteBudget>, bytes: usize) -> Self {
        budget.force_reserve(bytes);
        Self { budget, bytes }
    }

    pub(crate) fn grow(&mut self, more: usize) -> bool {
        if !self.budget.try_reserve(more) {
            return false;
        }
        self.bytes += more;
        true
    }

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

struct Budgeted<T> {
    data: T,
    _permit: Permit,
}

impl<T: AsRef<[u8]>> AsRef<[u8]> for Budgeted<T> {
    fn as_ref(&self) -> &[u8] {
        self.data.as_ref()
    }
}

pub(crate) fn budgeted_bytes(data: Bytes, permit: Permit) -> Bytes {
    Bytes::from_owner(Budgeted {
        data,
        _permit: permit,
    })
}

const BUDGETED_SMALL_CAP: usize = 256;

struct SmallBuf {
    data: [u8; BUDGETED_SMALL_CAP],
    len: u16,
}

impl AsRef<[u8]> for SmallBuf {
    fn as_ref(&self) -> &[u8] {
        &self.data[..self.len as usize]
    }
}

pub(crate) fn budgeted_copy(slice: &[u8], permit: Permit) -> Bytes {
    if slice.is_empty() {
        return Bytes::new();
    }
    if slice.len() <= BUDGETED_SMALL_CAP {
        let mut data = [0u8; BUDGETED_SMALL_CAP];
        data[..slice.len()].copy_from_slice(slice);
        return Bytes::from_owner(Budgeted {
            data: SmallBuf {
                data,
                len: slice.len() as u16,
            },
            _permit: permit,
        });
    }
    Bytes::from_owner(Budgeted {
        data: slice.to_vec().into_boxed_slice(),
        _permit: permit,
    })
}

// ------------------------------------------------------------ streaming input

const INPUT_CHUNK_OVERHEAD: u64 = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InputStatus {
    Open,
    Finished,
    Aborted,
}

#[derive(Default)]
struct InputInner {
    chunks: Vec<(Bytes, Metadata)>,
    accounted: u64,
    finished: bool,
    aborted: bool,
}

pub(crate) struct InputLog {
    inner: Mutex<InputInner>,
    changed: watch::Sender<u64>,
    limit: u64,
    budget: Arc<ByteBudget>,
}

impl InputLog {
    pub(crate) fn new(limit: u64, budget: Arc<ByteBudget>) -> Self {
        Self {
            inner: Mutex::new(InputInner::default()),
            changed: watch::channel(0).0,
            limit,
            budget,
        }
    }

    pub(crate) fn push(&self, data: Bytes, metadata: Metadata) -> Result<(), RuntimeError> {
        let cost = INPUT_CHUNK_OVERHEAD + data.len() as u64 + metadata_bytes(&metadata) as u64;
        let mut inner = self.inner.lock();
        if inner.finished || inner.aborted {
            return Err(RuntimeError::invalid("input stream is already closed"));
        }
        if inner
            .accounted
            .checked_add(cost)
            .is_none_or(|next| next > self.limit)
        {
            return Err(RuntimeError::exhausted(format!(
                "streaming input exceeds {} bytes",
                self.limit
            )));
        }
        if !self.budget.try_reserve(cost as usize) {
            return Err(RuntimeError::exhausted(
                "streaming input budget is exhausted",
            ));
        }
        inner.accounted += cost;
        inner.chunks.push((data, metadata));
        let count = inner.chunks.len() as u64;
        drop(inner);
        self.changed.send_replace(count);
        Ok(())
    }

    pub(crate) fn finish(&self) {
        self.inner.lock().finished = true;
        self.changed.send_modify(|v| *v += 1);
    }

    pub(crate) fn abort(&self) {
        self.inner.lock().aborted = true;
        self.changed.send_modify(|v| *v += 1);
    }

    pub(crate) fn read_from(&self, index: usize) -> (Vec<(Bytes, Metadata)>, InputStatus) {
        let inner = self.inner.lock();
        let chunks = inner.chunks.get(index..).unwrap_or_default().to_vec();
        let status = if inner.aborted {
            InputStatus::Aborted
        } else if inner.finished {
            InputStatus::Finished
        } else {
            InputStatus::Open
        };
        (chunks, status)
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }
}

impl Drop for InputLog {
    fn drop(&mut self) {
        self.budget.release(self.inner.get_mut().accounted as usize);
    }
}

// ----------------------------------------------------------------- event log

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
            } if metadata.is_empty() => {
                if progress {
                    Self::Progress(data)
                } else {
                    Self::Output(data)
                }
            }
            EventKind::Output {
                data,
                metadata,
                progress,
            } => {
                let meta_bytes = metadata_bytes(&metadata);
                Self::OutputWithMeta(Box::new(OutputWithMeta {
                    data,
                    metadata,
                    meta_bytes,
                    progress,
                }))
            }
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
            CompactEventKind::Output(d) | CompactEventKind::Progress(d) => EVENT_OVERHEAD + d.len(),
            CompactEventKind::OutputWithMeta(o) => EVENT_OVERHEAD + o.data.len() + o.meta_bytes,
            _ => EVENT_OVERHEAD,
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
            CompactEventKind::OutputWithMeta(o) => EventKind::Output {
                data: o.data,
                metadata: o.metadata,
                progress: o.progress,
            },
            CompactEventKind::AttemptRestarted(r) => EventKind::AttemptRestarted {
                previous_attempt_id: r.previous_attempt_id,
                reason: r.reason,
            },
            CompactEventKind::Finished(f) => EventKind::Finished {
                state: f.state,
                outputs: Arc::unwrap_or_clone(f.outputs),
                error: f.error,
                handler_duration_ms: f.handler_duration_ms,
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
                metadata: Default::default(),
                progress: false,
            }),
            CompactEventKind::Progress(data) => pb::execution_event::Event::Output(pb::Output {
                data,
                metadata: Default::default(),
                progress: true,
            }),
            CompactEventKind::OutputWithMeta(o) => pb::execution_event::Event::Output(pb::Output {
                data: o.data,
                metadata: o.metadata.into_iter().collect(),
                progress: o.progress,
            }),
            CompactEventKind::AttemptRestarted(r) => {
                pb::execution_event::Event::AttemptRestarted(pb::AttemptRestarted {
                    previous_attempt_id: r.previous_attempt_id,
                    reason: Some(crate::client_service::error_to_proto(r.reason)),
                })
            }
            CompactEventKind::Finished(f) => {
                let outputs = Arc::unwrap_or_clone(f.outputs)
                    .into_iter()
                    .map(crate::client_service::object_to_proto)
                    .collect();
                pb::execution_event::Event::Finished(pb::ExecutionFinished {
                    state: crate::client_service::state_to_proto(f.state),
                    outputs,
                    error: f.error.map(crate::client_service::error_to_proto),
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
    head: u8,
    len: u8,
    overflow: VecDeque<LogEntry>,
}

impl EntryQueue {
    pub(crate) fn new() -> Self {
        Self {
            inline: [None, None],
            head: 0,
            len: 0,
            overflow: VecDeque::new(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.len as usize + self.overflow.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0 && self.overflow.is_empty()
    }

    pub(crate) fn reserve(&mut self, additional: usize) {
        let free = if self.overflow.is_empty() {
            2 - self.len as usize
        } else {
            0
        };
        if additional > free {
            self.overflow.reserve(additional - free);
        }
    }

    pub(crate) fn push_back(&mut self, entry: LogEntry) {
        if self.overflow.is_empty() && self.len < 2 {
            let slot = ((self.head + self.len) & 1) as usize;
            self.inline[slot] = Some(entry);
            self.len += 1;
        } else {
            self.overflow.push_back(entry);
        }
    }

    pub(crate) fn pop_front(&mut self) -> Option<LogEntry> {
        if self.len > 0 {
            let entry = self.inline[self.head as usize].take();
            self.len -= 1;
            self.head = if self.len == 0 {
                0
            } else {
                (self.head + 1) & 1
            };
            return entry;
        }
        self.overflow.pop_front()
    }

    pub(crate) fn back(&self) -> Option<&LogEntry> {
        self.get_from_end(0)
    }

    pub(crate) fn get_from_end(&self, offset: usize) -> Option<&LogEntry> {
        let ov = self.overflow.len();
        if offset < ov {
            return self.overflow.get(ov - 1 - offset);
        }
        let io = offset - ov;
        if io >= self.len as usize {
            return None;
        }
        let idx = (self.head as usize + (self.len as usize - 1 - io)) & 1;
        self.inline[idx].as_ref()
    }
}

#[must_use]
pub(crate) struct PendingWakers(OneOrMany<Waker>);

impl PendingWakers {
    fn empty() -> Self {
        Self(OneOrMany::default())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn wake(self) {
        for waker in self.0 {
            waker.wake();
        }
    }
}

pub(crate) struct JobLog {
    job_id: Arc<str>,
    inner: Mutex<LogInner>,
    followers: AtomicUsize,
    consumed: Notify,
    consumed_waiters: AtomicUsize,
    budget: Arc<ByteBudget>,
    max_events: usize,
    max_bytes: usize,
    compactable: AtomicBool,
}

pub(crate) struct LogSubscription {
    pub(crate) log: Arc<JobLog>,
}

impl Drop for LogSubscription {
    fn drop(&mut self) {
        self.log.followers.fetch_sub(1, Ordering::SeqCst);
        drop(self.log.compact_if_unfollowed());
    }
}

struct ConsumedWaiter<'a>(&'a JobLog);
impl Drop for ConsumedWaiter<'_> {
    fn drop(&mut self) {
        self.0.consumed_waiters.fetch_sub(1, Ordering::AcqRel);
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
    lifecycle: Vec<LogEntry>,
    bytes: usize,
    local_budget_credit: usize,
    last_sequence: u64,
    evicted_through: u64,
    finished: bool,
    aborted: Option<String>,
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
        PendingWakers(OneOrMany::from_parts(
            self.waker.take(),
            std::mem::take(&mut self.extra_wakers),
        ))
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

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LogReadError {
    CursorExpired(u64),
    Aborted(String),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LogFull {
    ConsumerBehind,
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
            self.log.push(
                &mut self.inner,
                LogEntry {
                    sequence,
                    at_ms: self.at_ms,
                    attempt_id: Some(attempt_id),
                    kind,
                },
                size,
            );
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
        inner.events.push_back(LogEntry {
            sequence: base_sequence + 1,
            at_ms,
            attempt_id: None,
            kind: CompactEventKind::Accepted,
        });
        inner.events.push_back(LogEntry {
            sequence: base_sequence + 2,
            at_ms,
            attempt_id: Some(Arc::clone(&attempt_id)),
            kind: CompactEventKind::Assigned {
                worker_id,
                attempt_number: 1,
            },
        });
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

    pub(crate) fn mark_lost_before_base(&self) {
        let mut inner = self.inner.lock();
        if inner.events.is_empty() && inner.terminal.is_none() {
            inner.evicted_through = inner.last_sequence;
        }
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

    fn reserve(&self, inner: &mut LogInner, needed: usize, allow_batch: bool) -> bool {
        loop {
            let over_local = inner.events.len() >= self.max_events
                || inner.bytes.saturating_add(needed) > self.max_bytes;
            if !over_local && self.try_reserve_budget(inner, needed, allow_batch) {
                return true;
            }
            let evictable = match (inner.events.front(), inner.primary) {
                (Some(_), None) => true,
                (Some(front), Some(consumed)) => front.sequence <= consumed,
                (None, _) => false,
            };
            if !evictable {
                self.flush_credit(inner);
                return false;
            }
            let entry = inner.events.pop_front().expect("front exists");
            let size = entry.accounted_bytes();
            inner.bytes -= size;
            inner.local_budget_credit += size;
            inner.evicted_through = entry.sequence;
            if entry.is_lifecycle() {
                inner.lifecycle.push(entry);
            }
        }
    }

    fn push(&self, inner: &mut LogInner, entry: LogEntry, size: usize) {
        inner.last_sequence = entry.sequence;
        inner.bytes += size;
        inner.events.push_back(entry);
    }

    fn append_compact_locked(
        &self,
        inner: &mut LogInner,
        attempt_id: Option<Arc<str>>,
        kind: CompactEventKind,
        at_ms: u64,
        finished: bool,
    ) -> (u64, PendingWakers) {
        if inner.finished {
            return (inner.last_sequence, PendingWakers::empty());
        }
        if !self.reserve(inner, EVENT_OVERHEAD, false) {
            self.budget.force_reserve(EVENT_OVERHEAD);
        }
        let sequence = inner.last_sequence + 1;
        let attempt_id = if finished {
            inner.last_attempt_id = None;
            attempt_id
        } else {
            attempt_id.map(|id| {
                if let Some(cached) = &inner.last_attempt_id
                    && cached.as_ref() == id.as_ref()
                {
                    return Arc::clone(cached);
                }
                inner.last_attempt_id = Some(Arc::clone(&id));
                id
            })
        };
        self.push(
            inner,
            LogEntry {
                sequence,
                at_ms,
                attempt_id,
                kind,
            },
            EVENT_OVERHEAD,
        );
        inner.finished = finished;
        if finished {
            self.flush_credit(inner);
        }
        (sequence, inner.take_wakers())
    }

    pub(crate) fn append_deferred(
        &self,
        attempt_id: Option<Arc<str>>,
        kind: EventKind,
        at_ms: u64,
    ) -> (u64, PendingWakers) {
        let finished = matches!(kind, EventKind::Finished { .. });
        let mut inner = self.inner.lock();
        self.append_compact_locked(
            &mut inner,
            attempt_id,
            CompactEventKind::from_event_kind(kind),
            at_ms,
            finished,
        )
    }

    pub(crate) fn append_finished_deferred(
        &self,
        attempt_id: Option<Arc<str>>,
        finished: FinishedData,
        at_ms: u64,
        ephemeral: bool,
    ) -> (PendingWakers, VecDeque<LogEntry>, bool) {
        let mut inner = self.inner.lock();
        let (_, wakers) = self.append_compact_locked(
            &mut inner,
            attempt_id,
            CompactEventKind::Finished(Box::new(finished)),
            at_ms,
            true,
        );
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
        let mut batch = OutputBatch {
            log: self,
            inner: self.inner.lock(),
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
        result.map(|seq| (seq, wakers))
    }

    pub(crate) fn abort_deferred(&self, reason: &str) -> (PendingWakers, bool) {
        let mut inner = self.inner.lock();
        if inner.finished || inner.aborted.is_some() {
            return (PendingWakers::empty(), false);
        }
        inner.aborted = Some(reason.to_owned());
        (
            inner.take_wakers(),
            self.consumed_waiters.load(Ordering::Acquire) > 0,
        )
    }

    pub(crate) fn inspect_events(&self) -> Vec<ExecutionEvent> {
        let inner = self.inner.lock();
        let job_id = self.job_id.as_ref();
        let evicted = inner.evicted_through;
        let prefix = if evicted == 0 {
            &[][..]
        } else {
            inner.lifecycle.as_slice()
        };
        prefix
            .iter()
            .filter(|e| e.sequence <= evicted)
            .chain(inner.events.iter())
            .chain(inner.terminal.iter())
            .map(|e| e.clone().into_execution_event(job_id))
            .collect()
    }

    pub(crate) fn read_after(&self, after: u64) -> Result<(Vec<ExecutionEvent>, bool), u64> {
        let mut buf = EntryQueue::new();
        let to_events = |mut buf: EntryQueue| {
            let mut events = Vec::with_capacity(buf.len());
            while let Some(entry) = buf.pop_front() {
                events.push(entry.into_execution_event(&self.job_id));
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
            let mut inner = self.inner.lock();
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
                let start = inner.events.partition_point(|e| e.sequence <= after);
                out.reserve(inner.events.len() - start);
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
        let mut notified = Box::pin(self.consumed.notified());
        notified.as_mut().enable();
        ArmedConsumedWaiter {
            notified,
            _waiter: ConsumedWaiter(self),
        }
    }

    pub(crate) fn set_primary(&self, enabled: bool) {
        {
            let mut inner = self.inner.lock();
            inner.primary = enabled.then_some(0);
            if !enabled && inner.finished && inner.events.capacity() > inner.events.len() + 16 {
                inner.events.shrink_to_fit();
            }
        }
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
            let release = inner.bytes.saturating_sub(keep_bytes)
                + std::mem::take(&mut inner.local_budget_credit);
            inner.bytes = keep_bytes;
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
                inner.lifecycle.push(evicted.pop_front().expect("front"));
            }
            if !evicted.iter().any(LogEntry::is_lifecycle) {
                return evicted;
            }
            let mut dropped = VecDeque::with_capacity(evicted.len());
            for entry in evicted {
                if entry.is_lifecycle() {
                    inner.lifecycle.push(entry);
                } else {
                    dropped.push_back(entry);
                }
            }
            return dropped;
        }
        let mut dropped = VecDeque::new();
        let mut evicted_bytes = 0usize;
        while inner.events.front().is_some_and(|e| e.sequence < keep_from) {
            let entry = inner.events.pop_front().expect("front");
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
        let release = evicted_bytes + std::mem::take(&mut inner.local_budget_credit);
        if release > 0 {
            self.budget.release(release);
        }
        dropped
    }

    pub(crate) fn release_primary_and_check_finished(&self) -> bool {
        let (finished, dropped) = {
            let mut inner = self.inner.lock();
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

    pub(crate) fn compact_if_unfollowed(&self) -> VecDeque<LogEntry> {
        if self.compactable.load(Ordering::SeqCst) && self.followers.load(Ordering::SeqCst) == 0 {
            let mut inner = self.inner.lock();
            self.compact_locked(&mut inner)
        } else {
            VecDeque::new()
        }
    }

    pub(crate) fn bytes(&self) -> usize {
        self.inner.lock().bytes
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

    #[test]
    fn budget_primary_backpressure_compaction_and_input_log() {
        let budget = Arc::new(ByteBudget::new(4096));
        let input = InputLog::new(INPUT_CHUNK_OVERHEAD * 2, Arc::clone(&budget));
        input.push(Bytes::new(), Metadata::new()).unwrap();
        input.push(Bytes::new(), Metadata::new()).unwrap();
        assert!(input.push(Bytes::new(), Metadata::new()).is_err());
        drop(input);
        assert_eq!(budget.used(), 0);

        let log = Arc::new(JobLog::new("j".into(), 100, 4, 1024, Arc::clone(&budget)));
        log.set_primary(true);
        let (_, w) = log.append_deferred(None, EventKind::Accepted, 1);
        w.wake();
        for _ in 0..3 {
            let (mut d, mut m) = (Bytes::from_static(b"abcd"), Metadata::new());
            let (_, w) = log
                .append_output_owned("a1", &mut d, &mut m, false, 2, false)
                .unwrap();
            w.wake();
        }
        // Primary consumer hasn't read -> 5th event hits ConsumerBehind.
        let (mut d, mut m) = (Bytes::from_static(b"x"), Metadata::new());
        assert_eq!(
            log.append_output_owned("a1", &mut d, &mut m, false, 2, false)
                .err(),
            Some(LogFull::ConsumerBehind)
        );
        let (w, _, _) = log.append_finished_deferred(
            Some("a1".into()),
            FinishedData {
                state: JobState::Succeeded,
                outputs: Arc::new(Vec::new()),
                error: None,
                handler_duration_ms: None,
            },
            3,
            true,
        );
        w.wake();
        assert!(log.release_primary_and_check_finished());
        // Compaction kept Accepted lifecycle + Finished terminal event.
        let inspected = log.inspect_events();
        assert!(matches!(
            inspected.first().unwrap().kind,
            EventKind::Accepted
        ));
        assert!(matches!(
            inspected.last().unwrap().kind,
            EventKind::Finished { .. }
        ));
        drop(log);
        assert_eq!(budget.used(), 0);
    }
}
