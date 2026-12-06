//! The execution runtime: one in-memory state machine for ephemeral and
//! durable jobs, worker sessions and attempt streams. Durable jobs commit to a
//! pluggable journal backend (local SQLite or single-leader PostgreSQL).

mod analytics;
pub mod api;
pub(crate) mod events;
pub(crate) mod identity;
mod index;
pub(crate) mod input;
pub(crate) mod machine;
mod query;
pub(crate) mod state;
pub(crate) mod worker;

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use ahash::AHashMap;
use arc_swap::{ArcSwap, ArcSwapOption, Guard as ArcSwapGuard};
use futures::Stream;
use parking_lot::{Mutex, MutexGuard};
use tokio::sync::{Notify, oneshot, watch};

use self::api::{
    Durability, ErrorInfo, EventKind, EventStream, Execution, ExecutionEvent, Health, InputMode,
    InputSink, InvokeRequest, JobFilter, JobInspection, JobPage, JobPreview, JobSpec, JobState,
    JobView, LiveRuntimeSettings, ObjectPreview, PoolStats, RuntimeConfig, RuntimeSnapshot,
    RuntimeStats, SubmitOutcome, SubmitRequest, WorkerStats, WorkerView, codes,
};
use self::events::{ByteBudget, JobLog, LogEntry, LogReadError, LogSubscription, Permit};
use self::input::InputLog;
use self::machine::{LeaseEnd, ms};
use self::state::{Phase, State, TerminalPlan};
use crate::auth::{DEFAULT_NAMESPACE, validate_namespace};
use crate::error::RuntimeError;
use crate::journal::{
    CommitOutcome, JournalBackend, Leadership, LeaseDeadline, LeaseHandle, Recovery, SqliteJournal,
    StoredJob,
};
use crate::now_ms;

const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(1);
const PURGE_INTERVAL_MS: u64 = 3_600_000;
const TIMER_MAX_SLEEP: Duration = Duration::from_secs(1);
const DEFAULT_PAGE_SIZE: usize = 100;

#[derive(Clone, Debug)]
pub(crate) enum JournalStatus {
    Disabled,
    Healthy,
    /// Commits are rolling back (for example, the disk is full); probed.
    Degraded(String),
    /// A commit outcome could not be determined; needs a restart.
    Failed(String),
}

#[derive(Clone, Debug)]
pub(crate) enum TimerKey {
    Dispatch,
    QueueDeadline {
        job_id: Arc<str>,
        since: u64,
    },
    ExecutionDeadline {
        job_id: Arc<str>,
        attempt_id: Arc<str>,
    },
    TotalDeadline {
        job_id: Arc<str>,
    },
    SessionGrace {
        session_id: Arc<str>,
        connection: u64,
    },
    CancelGrace {
        lease_id: Arc<str>,
    },
    RetryTerminal {
        job_id: Arc<str>,
    },
}

/// Minimum dead heap entries before compaction triggers (when dead entries also
/// make up at least half of the heap).
const TIMER_COMPACT_MIN: usize = 1_024;

#[derive(Default)]
struct TimerHeap {
    /// Due time and id; an id missing from `keys` was cancelled or fired.
    heap: BinaryHeap<Reverse<(u64, u64)>>,
    /// Live timers: id -> (due timestamp, key).
    keys: AHashMap<u64, (u64, TimerKey)>,
    /// Number of cancelled entries still sitting in `heap`.
    dead: usize,
    /// Last applied causal batch sequence from `State`.
    applied_seq: u64,
    /// Out-of-order batches awaiting an earlier `State` batch sequence.
    pending_batches: BTreeMap<u64, Vec<state::TimerOp>>,
}

/// Timers are scheduled and cancelled outside `Inner::state` (via atomic IDs
/// and causal `StateGuard::drop` batches) so `Inner::state` never nests on
/// `Timers::inner`. Compaction rebuilds the heap in O(live) from `keys`.
pub(crate) struct Timers {
    next_id: AtomicU64,
    inner: Mutex<TimerHeap>,
    notify: Arc<Notify>,
}

impl Timers {
    fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            inner: Mutex::new(TimerHeap::default()),
            notify: Arc::new(Notify::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, TimerHeap> {
        self.inner.lock()
    }

    /// Allocates a globally unique timer ID without acquiring `Timers::inner`.
    pub(crate) fn alloc_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Schedules `key` directly (for callers not holding `Inner::state`) and
    /// returns the id that `cancel` takes.
    pub(crate) fn schedule(&self, at_ms: u64, key: TimerKey) -> u64 {
        let id = self.alloc_id();
        let mut inner = self.lock();
        let earliest = inner.heap.peek().map(|Reverse((at, _))| *at);
        inner.heap.push(Reverse((at_ms, id)));
        inner.keys.insert(id, (at_ms, key));
        drop(inner);
        if earliest.is_none_or(|earliest| at_ms < earliest) {
            self.notify.notify_one();
        }
        id
    }

    /// Forgets timers that can no longer have an effect. Ids that already
    /// fired are ignored.
    #[cfg(test)]
    pub(crate) fn cancel(&self, ids: &[u64]) {
        if ids.is_empty() {
            return;
        }
        let mut inner = self.lock();
        for id in ids {
            if inner.keys.remove(id).is_some() {
                inner.dead += 1;
            }
        }
    }

    fn apply_ops_locked(inner: &mut TimerHeap, ops: Vec<state::TimerOp>) {
        for op in ops {
            match op {
                state::TimerOp::Schedule { id, at_ms, key } => {
                    inner.heap.push(Reverse((at_ms, id)));
                    inner.keys.insert(id, (at_ms, key));
                }
                state::TimerOp::Cancel(id) => {
                    if inner.keys.remove(&id).is_some() {
                        inner.dead += 1;
                    }
                }
            }
        }
    }

    /// Applies a deferred batch of timer schedule/cancel operations from a
    /// released `StateGuard` in exact `State` commit order (`seq`), guaranteeing
    /// that a concurrent cancel from a later lock holder never overtakes an
    /// earlier schedule.
    pub(crate) fn apply_batch(&self, seq: u64, ops: Vec<state::TimerOp>) {
        let should_notify = {
            let mut inner = self.lock();
            let prev_earliest = inner.heap.peek().map(|Reverse((at, _))| *at);
            if seq != inner.applied_seq + 1 {
                inner.pending_batches.insert(seq, ops);
                return;
            }
            Self::apply_ops_locked(&mut inner, ops);
            inner.applied_seq = seq;
            loop {
                let next_seq = inner.applied_seq + 1;
                let Some(next_ops) = inner.pending_batches.remove(&next_seq) else {
                    break;
                };
                inner.applied_seq = next_seq;
                Self::apply_ops_locked(&mut inner, next_ops);
            }
            let next_earliest = inner.heap.peek().map(|Reverse((at, _))| *at);
            next_earliest.is_some_and(|at| prev_earliest.is_none_or(|prev| at < prev))
        };
        if should_notify {
            self.notify.notify_one();
        }
    }

    fn pop_due(&self, now: u64) -> Vec<TimerKey> {
        let mut inner = self.lock();
        let mut due = Vec::new();
        while let Some(Reverse((at, id))) = inner.heap.peek().copied() {
            if at > now {
                break;
            }
            inner.heap.pop();
            match inner.keys.remove(&id) {
                Some((_, key)) => due.push(key),
                None => {
                    inner.dead = inner.dead.saturating_sub(1);
                }
            }
        }
        due
    }

    #[cfg(test)]
    fn compact(&self) {
        let _ = self.compact_and_next_due();
    }

    /// Skips dead entries at the top of the heap, rebuilds the heap in O(live)
    /// from `keys` once dead entries reach `TIMER_COMPACT_MIN` and at least half
    /// the heap, frees the old heap allocation outside the lock, and returns the
    /// next live due timestamp.
    fn compact_and_next_due(&self) -> Option<u64> {
        let (next, old_heap) = {
            let mut inner = self.lock();
            while let Some(Reverse((_, id))) = inner.heap.peek().copied() {
                if inner.keys.contains_key(&id) {
                    break;
                }
                inner.heap.pop();
                inner.dead = inner.dead.saturating_sub(1);
            }
            if inner.dead < TIMER_COMPACT_MIN || inner.dead * 2 < inner.heap.len() {
                return inner.heap.peek().map(|Reverse((at, _))| *at);
            }
            inner.dead = 0;
            let old = if inner.keys.is_empty() {
                if inner.heap.capacity() > TIMER_COMPACT_MIN * 4 {
                    Some(std::mem::take(&mut inner.heap))
                } else {
                    inner.heap.clear();
                    None
                }
            } else {
                let mut rebuilt = Vec::with_capacity(inner.keys.len());
                for (&id, &(at, _)) in &inner.keys {
                    rebuilt.push(Reverse((at, id)));
                }
                Some(std::mem::replace(
                    &mut inner.heap,
                    BinaryHeap::from(rebuilt),
                ))
            };
            let next = inner.heap.peek().map(|Reverse((at, _))| *at);
            (next, old)
        };
        drop(old_heap);
        next
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaseStatus {
    Active,
    Standby,
    Lost,
    Expired,
}

/// Consolidates leadership activation, local monotonic lease expiry, lease-loss
/// fencing, and shutdown signalling behind one source of truth.
pub(crate) struct LeadershipGate {
    leader_active: AtomicBool,
    lease_lost: AtomicBool,
    leadership_tx: watch::Sender<bool>,
    lease_lost_tx: watch::Sender<bool>,
    stop_tx: watch::Sender<bool>,
    lease_handle: Mutex<Option<LeaseHandle>>,
    lease_deadline: ArcSwapOption<LeaseDeadline>,
}

impl LeadershipGate {
    fn new(initially_active: bool) -> (Self, watch::Receiver<bool>) {
        let (leadership_tx, _) = watch::channel(initially_active);
        let (lease_lost_tx, _) = watch::channel(false);
        let (stop_tx, stop_rx) = watch::channel(false);
        (
            Self {
                leader_active: AtomicBool::new(initially_active),
                lease_lost: AtomicBool::new(false),
                leadership_tx,
                lease_lost_tx,
                stop_tx,
                lease_handle: Mutex::new(None),
                lease_deadline: ArcSwapOption::empty(),
            },
            stop_rx,
        )
    }

    pub(crate) fn is_lease_lost(&self) -> bool {
        self.lease_lost.load(Ordering::Acquire)
    }

    fn is_stopped_or_lost(&self) -> bool {
        *self.stop_tx.borrow() || self.is_lease_lost()
    }

    pub(crate) fn check(&self) -> LeaseStatus {
        if self.is_lease_lost() {
            return LeaseStatus::Lost;
        }
        if !self.leader_active.load(Ordering::Acquire) {
            return LeaseStatus::Standby;
        }
        if self
            .lease_deadline
            .load()
            .as_ref()
            .is_some_and(|d| d.is_expired())
        {
            return LeaseStatus::Expired;
        }
        LeaseStatus::Active
    }

    fn activate(&self, lease: LeaseHandle, deadline: Option<Arc<LeaseDeadline>>) {
        *self.lease_handle.lock() = Some(lease);
        self.lease_deadline.store(deadline);
        self.leader_active.store(true, Ordering::Release);
        self.leadership_tx.send_replace(true);
    }

    fn try_begin_lease_loss(&self) -> bool {
        if self.lease_lost.swap(true, Ordering::AcqRel) {
            return false;
        }
        self.leader_active.store(false, Ordering::Release);
        self.lease_deadline.store(None);
        self.leadership_tx.send_replace(false);
        self.stop_tx.send_replace(true);
        true
    }

    fn notify_lease_lost(&self) {
        self.lease_lost_tx.send_replace(true);
    }

    fn begin_drain(&self) {
        self.leadership_tx.send_replace(false);
    }

    fn begin_shutdown(&self) -> bool {
        let already_lost = self.is_lease_lost();
        self.stop_tx.send_replace(true);
        already_lost
    }

    fn deactivate_for_shutdown(&self) {
        self.leader_active.store(false, Ordering::Release);
        self.lease_deadline.store(None);
    }

    fn take_lease_handle(&self) -> Option<LeaseHandle> {
        self.lease_handle.lock().take()
    }

    fn subscribe_leadership(&self) -> watch::Receiver<bool> {
        self.leadership_tx.subscribe()
    }

    fn subscribe_stop(&self) -> watch::Receiver<bool> {
        self.stop_tx.subscribe()
    }

    async fn wait_for_lease_loss(&self) {
        if self.is_lease_lost() {
            return;
        }
        let mut rx = self.lease_lost_tx.subscribe();
        loop {
            if *rx.borrow() || self.is_lease_lost() {
                return;
            }
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}

pub(crate) struct Inner {
    pub(crate) config: RuntimeConfig,
    pub(crate) live: ArcSwap<LiveRuntimeSettings>,
    pub(crate) generation: AtomicU64,
    pub(crate) leadership: LeadershipGate,
    pub(crate) purge_in_flight: AtomicBool,
    state: Mutex<State>,
    pub(crate) journal: Option<Arc<dyn JournalBackend>>,
    pub(crate) journal_status: Mutex<JournalStatus>,
    pub(crate) journal_healthy: AtomicBool,
    pub(crate) timers: Timers,
    /// Event log bytes across all jobs.
    pub(crate) event_budget: Arc<ByteBudget>,
    /// Streaming input bytes across all jobs.
    pub(crate) input_budget: Arc<ByteBudget>,
    /// Result payload bytes alive anywhere in the control plane.
    pub(crate) result_budget: Arc<ByteBudget>,
    pub(crate) me: Weak<Inner>,
}

/// The runtime lock. Deferred timers, control-stream sends, follower wakers,
/// and released allocations in `State::released` run after the lock is let go.
pub(crate) struct StateGuard<'a> {
    inner: &'a Inner,
    state: Option<MutexGuard<'a, State>>,
}

impl Deref for StateGuard<'_> {
    type Target = State;

    fn deref(&self) -> &State {
        self.state.as_ref().expect("lock held")
    }
}

impl DerefMut for StateGuard<'_> {
    fn deref_mut(&mut self) -> &mut State {
        self.state.as_mut().expect("lock held")
    }
}

impl Drop for StateGuard<'_> {
    fn drop(&mut self) {
        let Some(mut st) = self.state.take() else {
            return;
        };
        if st.released.is_empty() {
            drop(st);
            return;
        }
        let mut released = std::mem::take(&mut st.released);
        let timer_batch = if released.timer_ops.is_empty() {
            None
        } else {
            st.timer_batch_seq += 1;
            Some((st.timer_batch_seq, std::mem::take(&mut released.timer_ops)))
        };
        drop(st);
        if let Some((seq, ops)) = timer_batch {
            self.inner.timers.apply_batch(seq, ops);
        }
        if !released.sends.is_empty() {
            self.inner
                .flush_deferred_sends(std::mem::take(&mut released.sends));
        }
        for wakers in std::mem::take(&mut released.wakers) {
            wakers.wake();
        }
        for log in std::mem::take(&mut released.consumed_notifies) {
            log.notify_consumed();
        }
        drop(released);
    }
}

impl Inner {
    pub(crate) fn postgres_config(&self) -> Option<&api::PostgresConfig> {
        self.config
            .journal
            .as_ref()
            .and_then(|journal| journal.postgres.as_ref())
    }

    pub(crate) fn live(&self) -> ArcSwapGuard<Arc<LiveRuntimeSettings>> {
        self.live.load()
    }

    pub(crate) fn lock(&self) -> StateGuard<'_> {
        StateGuard {
            inner: self,
            state: Some(self.state.lock()),
        }
    }

    pub(crate) fn schedule_timer_into(
        &self,
        ops: &mut Vec<state::TimerOp>,
        at_ms: u64,
        key: TimerKey,
    ) -> u64 {
        let id = self.timers.alloc_id();
        ops.push(state::TimerOp::Schedule { id, at_ms, key });
        id
    }

    pub(crate) fn cancel_timers_into(ops: &mut Vec<state::TimerOp>, ids: &[u64]) {
        if !ids.is_empty() {
            ops.extend(ids.iter().copied().map(state::TimerOp::Cancel));
        }
    }

    pub(crate) fn schedule_timer_locked(&self, st: &mut State, at_ms: u64, key: TimerKey) -> u64 {
        self.schedule_timer_into(&mut st.released.timer_ops, at_ms, key)
    }

    pub(crate) fn cancel_timers_locked(&self, st: &mut State, ids: &[u64]) {
        Self::cancel_timers_into(&mut st.released.timer_ops, ids);
    }

    #[cfg(test)]
    fn fire(&self, key: TimerKey) {
        let mut st = self.lock();
        let now = now_ms();
        self.fire_one_locked(&mut st, key, now);
        self.dispatch_locked(&mut st, now);
    }

    fn fire_due(&self, keys: Vec<TimerKey>) {
        if keys.is_empty() {
            return;
        }
        let mut iter = keys.into_iter().peekable();
        while iter.peek().is_some() {
            let mut st = self.lock();
            let now = now_ms();
            let mut handled = 0usize;
            for key in iter.by_ref() {
                if matches!(key, TimerKey::Dispatch) {
                    continue;
                }
                self.fire_one_locked(&mut st, key, now);
                handled += 1;
                if handled >= 64 {
                    break;
                }
            }
            self.dispatch_locked(&mut st, now);
        }
    }

    fn fire_one_locked(&self, st: &mut State, key: TimerKey, now: u64) {
        match key {
            TimerKey::Dispatch => {}
            TimerKey::QueueDeadline { job_id, since } => {
                if st.jobs.get(&job_id).is_some_and(|job| {
                    matches!(job.phase, Phase::Queued) && job.queued_since_ms == since
                }) {
                    self.fail_job_locked(
                        st,
                        &job_id,
                        codes::QUEUE_TIMEOUT,
                        "no worker took the job within its queue timeout",
                        now,
                    );
                }
            }
            TimerKey::ExecutionDeadline { job_id, attempt_id } => {
                if st.jobs.get(&job_id).is_some_and(|job| {
                    matches!(job.phase, Phase::Assigned | Phase::Running)
                        && job
                            .attempt
                            .as_ref()
                            .is_some_and(|a| a.attempt_id == attempt_id)
                }) {
                    self.attempt_ended_locked(
                        st,
                        &job_id,
                        ErrorInfo::new(
                            codes::EXECUTION_TIMEOUT,
                            "attempt exceeded its execution timeout",
                            true,
                        ),
                        LeaseEnd::Cancel(codes::EXECUTION_TIMEOUT.to_string()),
                        None,
                        now,
                    );
                }
            }
            TimerKey::TotalDeadline { job_id } => self.total_deadline_locked(st, &job_id, now),
            TimerKey::SessionGrace {
                session_id,
                connection,
            } => self.session_expired_locked(st, &session_id, connection, now),
            TimerKey::CancelGrace { lease_id } => {
                if let Some(lease) = st.leases.get(&lease_id)
                    && lease.cancelling
                {
                    let session_id = Arc::clone(&lease.session_id);
                    self.release_lease_locked(st, &lease_id);
                    self.send_locked(
                        st,
                        &session_id,
                        anyserve_proto::v2::server_message::Msg::Fence(anyserve_proto::v2::Fence {
                            lease_id: lease_id.to_string(),
                            reason: "cancel_not_acknowledged".to_string(),
                        }),
                        now,
                    );
                }
            }
            TimerKey::RetryTerminal { job_id } => self.retry_terminal_locked(st, &job_id, now),
        }
    }

    fn fail_job_locked(&self, st: &mut State, job_id: &str, code: &str, message: &str, now: u64) {
        let lease = st
            .jobs
            .get(job_id)
            .and_then(|job| job.attempt.as_ref())
            .map(|attempt| Arc::clone(&attempt.lease_id));
        self.finish_job_locked(
            st,
            job_id,
            TerminalPlan {
                cancel_lease: lease.map(|lease| (lease, code.to_string())),
                ..TerminalPlan::new(JobState::Failed, Some(ErrorInfo::new(code, message, false)))
            },
            now,
        );
    }

    fn total_deadline_locked(&self, st: &mut State, job_id: &str, now: u64) {
        let Some(job) = st.jobs.get(job_id) else {
            return;
        };
        match job.phase {
            Phase::Queued | Phase::Assigned | Phase::Running => self.fail_job_locked(
                st,
                job_id,
                codes::TOTAL_TIMEOUT,
                "job exceeded its total timeout",
                now,
            ),
            // A commit is in flight; look again shortly. This retry is not
            // tracked by the job: it fires or expires within a second.
            Phase::Accepting | Phase::Starting | Phase::Terminating(_) => {
                let id = Arc::clone(&job.id);
                self.schedule_timer_locked(
                    st,
                    now.saturating_add(1_000),
                    TimerKey::TotalDeadline { job_id: id },
                );
            }
            Phase::Terminal(_) => {}
        }
    }

    fn session_expired_locked(&self, st: &mut State, session_id: &str, connection: u64, now: u64) {
        let Some(session) = st.sessions.get(session_id) else {
            return;
        };
        if session.tx.is_some() || session.connection != connection {
            return;
        }
        self.evict_session_locked(st, session_id, "worker session ended", now);
    }

    fn maintain(&self) {
        let now = now_ms();
        let now_secs = now / 1000;
        {
            let mut st = self.lock();
            self.evict_terminal_locked(&mut st, now);
            for op in self.evict_offline_workers_locked(&mut st, now) {
                self.persist_worker_op(op);
            }
            let expired: Vec<Arc<str>> = st
                .sessions
                .iter()
                .filter(|(_, session)| session.token_exp.is_some_and(|exp| exp <= now_secs))
                .map(|(id, _)| Arc::clone(id))
                .collect();
            if !expired.is_empty() {
                for session_id in expired {
                    self.revoke_session_locked(&mut st, &session_id, now);
                }
                self.dispatch_locked(&mut st, now);
            }
        }
        if !self.journal_healthy.load(Ordering::Acquire)
            && matches!(*self.journal_status.lock(), JournalStatus::Degraded(_))
        {
            let _ = self.commit(crate::journal::JournalOp::Probe, |_, _| {});
        }
    }

    async fn purge(&self) {
        let Some(journal) = &self.journal else {
            return;
        };
        if !self.has_valid_lease_now() {
            return;
        }
        let Some(retention) = self.config.journal.as_ref().map(|c| c.retention) else {
            return;
        };
        let term = self.generation.load(Ordering::Acquire);
        match journal
            .purge(term, now_ms().saturating_sub(ms(retention)))
            .await
        {
            Ok(removed) if removed > 0 => tracing::info!(removed, "purged terminal journal jobs"),
            Ok(_) => {}
            Err(error) => tracing::warn!(error = %error, "journal purge failed"),
        }
    }

    pub(crate) fn activate_leadership(&self, leadership: Leadership) {
        if self.leadership.is_stopped_or_lost() {
            let lease = leadership.lease;
            tokio::spawn(async move {
                lease.relinquish().await;
            });
            return;
        }
        let term = leadership.term;
        let recovered_settings = leadership.recovery.live_settings_json.clone();
        if let Some(json) = recovered_settings {
            match serde_json::from_str::<LiveRuntimeSettings>(&json) {
                Ok(settings) => match settings.validate(self.config.max_attempts_limit) {
                    Ok(()) => {
                        self.live.store(Arc::new(settings));
                        tracing::info!("loaded cluster live runtime settings from journal");
                    }
                    Err(error) => {
                        tracing::warn!(%error, "ignoring invalid cluster_settings in journal");
                    }
                },
                Err(error) => {
                    tracing::warn!(%error, "failed to decode cluster_settings from journal");
                }
            }
        }
        self.generation.store(term, Ordering::Release);
        {
            let mut st = self.lock();
            if st.shutting_down {
                drop(st);
                let lease = leadership.lease;
                tokio::spawn(async move {
                    lease.relinquish().await;
                });
                return;
            }
            st.generation = term;
            st.rng = term ^ 0x5DEE_CE66_D1CE_4E5B;
        }
        let pending_worker_ops = self.recover(leadership.recovery);
        let lost_rx = leadership.lease.lost();
        let deadline = leadership.lease.deadline();
        {
            let st = self.lock();
            if st.shutting_down || self.leadership.is_stopped_or_lost() || *lost_rx.borrow() {
                drop(st);
                let lease = leadership.lease;
                tokio::spawn(async move {
                    lease.relinquish().await;
                });
                return;
            }
            self.set_journal_status(JournalStatus::Healthy);
            self.leadership.activate(leadership.lease, deadline);
        }
        for op in pending_worker_ops {
            self.persist_worker_op(op);
        }
        tokio::spawn(lease_loss_watcher(
            self.me.clone(),
            lost_rx,
            self.leadership.subscribe_stop(),
        ));
    }

    pub(crate) fn ensure_active_leader(&self) -> Result<(), RuntimeError> {
        match self.leadership.check() {
            LeaseStatus::Active => Ok(()),
            LeaseStatus::Standby => Err(RuntimeError::unavailable(
                "control plane replica is on standby",
            )),
            LeaseStatus::Lost => Err(RuntimeError::unavailable(
                "control plane lost its leadership lease",
            )),
            LeaseStatus::Expired => {
                self.mark_lease_lost("local monotonic leadership lease deadline expired");
                Err(RuntimeError::unavailable(
                    "control plane lost its leadership lease",
                ))
            }
        }
    }

    /// Lock-free hot-path leadership & local monotonic lease check for callers
    /// that do NOT hold `self.lock()`. Synchronously fences local state if the
    /// monotonic lease deadline has elapsed.
    pub(crate) fn has_valid_lease_now(&self) -> bool {
        match self.leadership.check() {
            LeaseStatus::Active => true,
            LeaseStatus::Expired => {
                self.mark_lease_lost("local monotonic leadership lease deadline expired");
                false
            }
            LeaseStatus::Standby | LeaseStatus::Lost => false,
        }
    }

    /// Leadership & local monotonic lease check for callers already holding `st`.
    pub(crate) fn has_valid_lease_locked(&self, st: &mut State) -> bool {
        if st.shutting_down {
            return false;
        }
        match self.leadership.check() {
            LeaseStatus::Active => true,
            LeaseStatus::Expired => {
                self.mark_lease_lost_locked(
                    st,
                    "local monotonic leadership lease deadline expired",
                );
                false
            }
            LeaseStatus::Standby | LeaseStatus::Lost => false,
        }
    }

    pub(crate) fn mark_lease_lost(&self, reason: &str) {
        if self.leadership.is_lease_lost() {
            return;
        }
        let mut st = self.lock();
        self.mark_lease_lost_locked(&mut st, reason);
    }

    pub(crate) fn mark_lease_lost_locked(&self, st: &mut State, reason: &str) {
        if !self.leadership.try_begin_lease_loss() {
            return;
        }
        tracing::error!(reason = %reason, "control plane lost leadership lease; fencing local state");
        self.set_journal_status(JournalStatus::Failed(reason.to_string()));
        st.shutting_down = true;
        for lease in st.leases.values() {
            lease.stream.deactivate();
        }
        st.leases.clear();
        for session in st.sessions.values_mut() {
            session.tx = None;
        }
        let reason_msg = format!("control plane lost leadership: {reason}");
        let err = RuntimeError::unavailable(reason_msg.clone());
        let jobs = &mut st.jobs;
        let released = &mut st.released;
        for job in jobs.values_mut() {
            let (wakers, notify_consumed) = job.log.abort_deferred(&reason_msg);
            released.push_wakers(wakers);
            if notify_consumed {
                released.consumed_notifies.push(Arc::clone(&job.log));
            }
            if let Some(input) = &job.input {
                input.abort();
            }
            for waiter in job.accept_waiters.drain(..).chain(job.waiters.drain(..)) {
                let _ = waiter.send(Err(err.clone()));
            }
            for waiter in job.finish_waiters.drain(..) {
                let _ = waiter.send(Err(err.clone()));
            }
        }
        self.leadership.notify_lease_lost();
    }

    fn recover(&self, recovery: Recovery) -> Vec<crate::journal::JournalOp> {
        let mut st = self.lock();
        let now = now_ms();
        for stored in recovery.active {
            let job_id: Arc<str> = Arc::from(stored.job_id);
            // Already accepted: reserve its input even beyond the budget.
            let payload = stored
                .spec
                .inputs
                .iter()
                .map(|o| o.inline_len())
                .sum::<usize>()
                + stored.spec.params.len();
            let input_permit = Permit::forced(Arc::clone(&self.input_budget), payload);
            self.insert_job(
                &mut st,
                Arc::clone(&job_id),
                stored.spec,
                Durability::Durable,
                stored.spec_hash,
                stored.max_attempts,
                None,
                input_permit,
                // Creation time is immutable once the read index is populated.
                // accepted_locked below resets queue and update time to now.
                stored.created_at_ms,
            );
            let job = st.jobs.get_mut(&job_id).expect("recovered job");
            // Events of earlier generations are gone: older cursors get
            // `CursorExpired` rather than this generation's events.
            job.log.mark_lost_before_base();
            job.attempt_count = stored.attempt_count;
            job.last_attempt_id = stored.last_attempt_id.map(Arc::<str>::from);
            job.last_worker_id = stored.last_worker_id.as_deref().map(Arc::<str>::from);
            job.failed_workers = stored.failed_workers;
            if stored.attempt_count > 0
                && let Some(worker_id) = stored.last_worker_id
            {
                job.failed_workers.insert(worker_id);
            }
            self.accepted_locked(&mut st, &job_id, now);
            let job = &st.jobs[&job_id];
            if job.attempt_count >= job.max_attempts {
                let message = format!(
                    "{} attempts were started before the control plane restarted",
                    job.attempt_count
                );
                self.fail_job_locked(&mut st, &job_id, codes::ATTEMPTS_EXHAUSTED, &message, now);
            }
        }
        let (retention, max_terminal) = {
            let live = self.live();
            (ms(live.terminal_retention), live.max_terminal_jobs)
        };
        let cutoff = now.saturating_sub(retention);
        if max_terminal > 0 && retention > 0 {
            for stored in recovery.terminal {
                if !stored.state.is_terminal()
                    || stored.updated_at_ms < cutoff
                    || st.jobs.contains_key(stored.job_id.as_str())
                {
                    continue;
                }
                self.insert_recovered_terminal_locked(&mut st, stored);
            }
            self.evict_excess_terminal_locked(&mut st, max_terminal);
        }
        let mut pending_worker_ops = Vec::new();
        if self.worker_registry_enabled() {
            for mut record in recovery.workers {
                if record.worker_id.is_empty() {
                    continue;
                }
                if record.namespace.is_empty() {
                    record.namespace = crate::auth::DEFAULT_NAMESPACE.to_owned();
                }
                let became_offline = record.offline_since_ms.is_none();
                if became_offline {
                    record.offline_since_ms = Some(now);
                    record.offline_reason = Some("control plane restarted".to_owned());
                }
                let key = (
                    Arc::from(record.namespace.as_str()),
                    Arc::from(record.worker_id.as_str()),
                );
                if became_offline {
                    pending_worker_ops.push(crate::journal::JournalOp::WorkerUpsert(Box::new(
                        record.clone(),
                    )));
                }
                st.workers.insert(key, record);
            }
            pending_worker_ops.extend(self.evict_offline_workers_locked(&mut st, now));
        }
        self.dispatch_locked(&mut st, now);
        pending_worker_ops
    }
}

async fn standby_acquire_loop(
    me: Weak<Inner>,
    backend: Arc<dyn JournalBackend>,
    stop: watch::Receiver<bool>,
) {
    match backend.acquire_leadership(stop).await {
        Ok(Some(leadership)) => {
            if let Some(inner) = me.upgrade() {
                tracing::info!(term = leadership.term, "acquired control-plane leadership");
                inner.activate_leadership(leadership);
            } else {
                leadership.lease.relinquish().await;
            }
        }
        Ok(None) => {}
        Err(error) => {
            if let Some(inner) = me.upgrade() {
                inner.mark_lease_lost(&format!("leadership acquisition failed: {error:#}"));
            }
        }
    }
}

async fn lease_loss_watcher(
    me: Weak<Inner>,
    mut lost: watch::Receiver<bool>,
    mut stop: watch::Receiver<bool>,
) {
    loop {
        if *lost.borrow() {
            if let Some(inner) = me.upgrade() {
                inner.mark_lease_lost("leadership lease expired or renewal failed");
            }
            return;
        }
        if *stop.borrow() {
            return;
        }
        tokio::select! {
            res = lost.changed() => {
                if res.is_err() {
                    if !*stop.borrow()
                        && let Some(inner) = me.upgrade()
                    {
                        inner.mark_lease_lost("leadership renewal watcher terminated unexpectedly");
                    }
                    return;
                }
            }
            res = stop.changed() => {
                if res.is_err() || *stop.borrow() {
                    return;
                }
            }
        }
    }
}

async fn timer_loop(me: Weak<Inner>) {
    loop {
        let Some(inner) = me.upgrade() else {
            return;
        };
        let now = now_ms();
        let due = inner.timers.pop_due(now);
        inner.fire_due(due);
        let next = inner.timers.compact_and_next_due();
        let notify = Arc::clone(&inner.timers.notify);
        let wait = next
            .map(|at| Duration::from_millis(at.saturating_sub(now_ms())))
            .unwrap_or(TIMER_MAX_SLEEP)
            .min(TIMER_MAX_SLEEP);
        drop(inner);
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = notify.notified() => {}
        }
    }
}

async fn maintenance_loop(me: Weak<Inner>) {
    let mut last_purge = 0u64;
    loop {
        tokio::time::sleep(MAINTENANCE_INTERVAL).await;
        let Some(inner) = me.upgrade() else {
            return;
        };
        inner.maintain();
        let now = now_ms();
        if inner.has_valid_lease_now()
            && now.saturating_sub(last_purge) >= PURGE_INTERVAL_MS
            && !inner.purge_in_flight.swap(true, Ordering::AcqRel)
        {
            last_purge = now;
            let purge_inner = Arc::clone(&inner);
            tokio::spawn(async move {
                purge_inner.purge().await;
                purge_inner.purge_in_flight.store(false, Ordering::Release);
            });
        }
    }
}

/// Cancels an `Invoke` job when its `Execution` is dropped before the end.
pub(crate) struct CancelOnDrop {
    me: Weak<Inner>,
    job_id: Arc<str>,
    log: Arc<JobLog>,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        // The caller's own follower is already gone (the event stream drops
        // before this guard); clear primary, compact if unfollowed, and check
        // finished under one log lock.
        if self.log.release_primary_and_check_finished() {
            return;
        }
        if let Some(inner) = self.me.upgrade() {
            let mut st = inner.lock();
            if let Some(job) = st.jobs.get_mut(&self.job_id)
                && !job.is_terminal()
            {
                job.cancel_requested
                    .get_or_insert_with(|| "caller disconnected".to_string());
                inner.cancel_locked(&mut st, &self.job_id, now_ms());
            }
        }
    }
}

/// Handle to the runtime. Cloning shares the same state.
#[derive(Clone)]
pub struct Runtime {
    pub(crate) inner: Arc<Inner>,
}

/// Direct `Stream` reader over a `JobLog`, reusing a single `VecDeque<LogEntry>`
/// buffer across polls with single-lock read-or-register and batched primary
/// consumption tracking.
pub(crate) struct LogFollowStream {
    sub: LogSubscription,
    after: u64,
    track_consumed: bool,
    skip_gaps: bool,
    pending: VecDeque<LogEntry>,
    finished: bool,
    done: bool,
}

impl LogFollowStream {
    pub(crate) fn job_id(&self) -> &str {
        self.sub.log.job_id()
    }

    pub(crate) fn poll_next_entry(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<LogEntry, RuntimeError>>> {
        if self.done {
            return Poll::Ready(None);
        }
        loop {
            if let Some(entry) = self.pending.pop_front() {
                self.after = entry.sequence;
                if entry.is_finished() {
                    self.done = true;
                }
                return Poll::Ready(Some(Ok(entry)));
            }
            if self.finished {
                self.done = true;
                return Poll::Ready(None);
            }
            match self.sub.log.read_after_entries_into(
                self.after,
                self.track_consumed,
                &mut self.pending,
                Some(cx.waker()),
            ) {
                Err(LogReadError::CursorExpired(oldest)) if self.skip_gaps => {
                    self.after = oldest - 1;
                }
                Err(LogReadError::CursorExpired(oldest)) => {
                    self.done = true;
                    return Poll::Ready(Some(Err(RuntimeError::cursor_expired(oldest))));
                }
                Err(LogReadError::Aborted(reason)) => {
                    self.done = true;
                    return Poll::Ready(Some(Err(RuntimeError::unavailable(reason))));
                }
                Ok(finished) => {
                    self.finished = finished;
                    if self.pending.is_empty() && !self.finished {
                        return Poll::Pending;
                    }
                }
            }
        }
    }
}

impl Stream for LogFollowStream {
    type Item = Result<ExecutionEvent, RuntimeError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        match this.poll_next_entry(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Ready(Some(Err(err))) => Poll::Ready(Some(Err(err))),
            Poll::Ready(Some(Ok(entry))) => {
                Poll::Ready(Some(Ok(entry.into_execution_event(this.job_id()))))
            }
        }
    }
}

/// Follows `log` from `after` with a subscription acquired by the caller (while
/// it held the runtime lock, so a follower is counted before its first poll).
/// With `skip_gaps`, events dropped from the log are skipped instead of ending
/// the stream with `CursorExpired`.
fn follow(sub: LogSubscription, after: u64, track_consumed: bool, skip_gaps: bool) -> EventStream {
    EventStream::live(LogFollowStream {
        sub,
        after,
        track_consumed,
        skip_gaps,
        pending: VecDeque::new(),
        finished: false,
        done: false,
    })
}

fn view_from_stored(stored: StoredJob, include_outputs: bool) -> JobView {
    let (namespace, raw_id) = identity::decode_scoped_id(&stored.job_id);
    JobView {
        job_id: raw_id.to_string(),
        namespace: namespace.to_string(),
        state: stored.state,
        durability: Durability::Durable,
        interface: stored.spec.demand.interface.clone(),
        attempt_count: stored.attempt_count,
        current_attempt_id: stored.last_attempt_id,
        current_worker_id: stored.last_worker_id,
        created_at_ms: stored.created_at_ms,
        updated_at_ms: stored.updated_at_ms,
        error: stored.error,
        outputs: include_outputs.then_some(stored.outputs),
        metadata: stored.spec.metadata,
        spec_hash: stored.spec_hash,
    }
}

fn check_namespace(namespace: &str) -> Result<&str, RuntimeError> {
    let trimmed = namespace.trim();
    let ns = if trimmed.is_empty() {
        DEFAULT_NAMESPACE
    } else {
        trimmed
    };
    validate_namespace(ns).map_err(|status| RuntimeError::invalid(status.message()))?;
    Ok(ns)
}

impl Runtime {
    /// Starts the runtime, recovering durable jobs when leadership on a
    /// configured journal backend is acquired.
    pub async fn start(config: RuntimeConfig) -> anyhow::Result<Runtime> {
        let terminal_recovery = crate::journal::TerminalRecovery {
            limit: config.max_terminal_jobs,
            retention: config.terminal_retention,
        };
        let journal: Option<Arc<dyn JournalBackend>> = match &config.journal {
            Some(c) if c.cloudflare.is_some() => {
                Some(crate::cloudflare_journal::CloudflareJournal::open(c).await?)
            }
            Some(c) if c.postgres.is_some() => {
                Some(crate::postgres::PgJournal::open_with_recovery(c, terminal_recovery).await?)
            }
            Some(c) => Some(SqliteJournal::open_with_recovery(c, terminal_recovery).await?),
            None => None,
        };
        Self::start_with_backend(config, journal).await
    }

    pub(crate) async fn start_with_backend(
        config: RuntimeConfig,
        journal: Option<Arc<dyn JournalBackend>>,
    ) -> anyhow::Result<Runtime> {
        let initial_leadership = match &journal {
            Some(backend) => backend.try_acquire_leadership().await?,
            None => None,
        };
        let generation = match (&journal, &initial_leadership) {
            (_, Some(l)) => l.term,
            // Standby with a journal has not yet acquired a cluster generation.
            (Some(_), None) => 0,
            // Without a journal, a timestamp in seconds distinguishes ephemeral
            // runs and keeps sequences in range.
            (None, None) => now_ms() / 1000,
        };
        let initially_active = journal.is_none() || initial_leadership.is_some();
        let status = if journal.is_some() {
            JournalStatus::Healthy
        } else {
            JournalStatus::Disabled
        };
        let event_budget = config.max_event_bytes;
        let input_budget = config.max_pending_bytes;
        let result_budget = config.max_result_bytes;
        let (leadership, stop_rx) = LeadershipGate::new(initially_active);
        let standby_backend = (!initially_active)
            .then(|| journal.as_ref().cloned())
            .flatten();
        let track_pending_namespaces = config
            .tenant_quotas
            .prefix_overrides
            .iter()
            .any(|entry| entry.max_total_pending_jobs.is_some());
        let live_initial = LiveRuntimeSettings::from_config(&config);
        let inner = Arc::new_cyclic(|me| Inner {
            generation: AtomicU64::new(generation),
            leadership,
            purge_in_flight: AtomicBool::new(false),
            state: Mutex::new(State {
                generation,
                job_index: index::JobIndex::with_pending_namespace_tracking(
                    track_pending_namespaces,
                ),
                rng: generation ^ 0x5DEE_CE66_D1CE_4E5B,
                ..State::default()
            }),
            journal,
            journal_healthy: AtomicBool::new(matches!(status, JournalStatus::Healthy)),
            journal_status: Mutex::new(status),
            timers: Timers::new(),
            event_budget: Arc::new(ByteBudget::new(event_budget)),
            input_budget: Arc::new(ByteBudget::new(input_budget)),
            result_budget: Arc::new(ByteBudget::new(result_budget)),
            me: me.clone(),
            config,
            live: ArcSwap::from_pointee(live_initial),
        });
        if let Some(leadership) = initial_leadership {
            inner.activate_leadership(leadership);
        } else if let Some(backend) = standby_backend {
            tokio::spawn(standby_acquire_loop(
                Arc::downgrade(&inner),
                backend,
                stop_rx,
            ));
        }
        tokio::spawn(timer_loop(Arc::downgrade(&inner)));
        tokio::spawn(maintenance_loop(Arc::downgrade(&inner)));
        Ok(Runtime { inner })
    }

    pub fn config(&self) -> &RuntimeConfig {
        &self.inner.config
    }

    pub fn baseline_settings(&self) -> LiveRuntimeSettings {
        LiveRuntimeSettings::from_config(&self.inner.config)
    }

    pub fn live_settings(&self) -> LiveRuntimeSettings {
        (**self.inner.live()).clone()
    }

    fn apply_live_settings(&self, next: LiveRuntimeSettings) -> LiveRuntimeSettings {
        let max_terminal = next.max_terminal_jobs;
        self.inner.live.store(Arc::new(next.clone()));
        {
            let mut st = self.inner.lock();
            let now = now_ms();
            self.inner.evict_terminal_locked(&mut st, now);
            self.inner
                .evict_excess_terminal_locked(&mut st, max_terminal);
            self.inner.dispatch_locked(&mut st, now);
        }
        next
    }

    /// Validates and applies updated operational settings immediately without
    /// restarting the control plane.
    pub fn update_live_settings(
        &self,
        next: LiveRuntimeSettings,
    ) -> Result<LiveRuntimeSettings, RuntimeError> {
        next.validate(self.inner.config.max_attempts_limit)?;
        Ok(self.apply_live_settings(next))
    }

    /// Restores live operational settings back to the startup baseline.
    pub fn reset_live_settings(&self) -> LiveRuntimeSettings {
        self.apply_live_settings(self.baseline_settings())
    }

    pub fn generation(&self) -> u64 {
        self.inner.generation.load(Ordering::Acquire)
    }

    pub fn is_leader_active(&self) -> bool {
        self.inner.has_valid_lease_now()
    }

    pub fn lease_lost(&self) -> bool {
        self.inner.leadership.is_lease_lost()
    }

    pub fn shard_id(&self) -> u32 {
        self.inner.postgres_config().map_or(0, |pg| pg.shard_id)
    }

    pub fn shard_count(&self) -> u32 {
        self.inner.postgres_config().map_or(1, |pg| pg.shard_count)
    }

    pub fn supports_cluster_settings(&self) -> bool {
        self.inner
            .journal
            .as_ref()
            .is_some_and(|j| j.supports_cluster_settings())
    }

    async fn write_cluster_settings_if_version(
        &self,
        settings: Option<&LiveRuntimeSettings>,
        expected_version: Option<u64>,
    ) -> Result<bool, RuntimeError> {
        self.ensure_active_leader()?;
        let Some(journal) = &self.inner.journal else {
            return Ok(false);
        };
        if !journal.supports_cluster_settings() {
            return Ok(false);
        }
        let encoded = settings
            .map(|settings| {
                serde_json::to_string(settings).map_err(|err| {
                    RuntimeError::invalid(format!("serialize runtime settings: {err}"))
                })
            })
            .transpose()?;
        let term = self.inner.generation.load(Ordering::Acquire);
        let outcome = journal
            .save_cluster_settings_if_version(term, encoded.as_deref(), expected_version)
            .await
            .map_err(|err| RuntimeError::unavailable(format!("{err:#}")))?;
        match outcome {
            CommitOutcome::Committed => Ok(true),
            CommitOutcome::Fenced(reason) => {
                self.inner.mark_lease_lost(&reason);
                Err(RuntimeError::unavailable(reason))
            }
            CommitOutcome::RolledBack(reason) if reason.contains("version conflict") => {
                Err(RuntimeError::conflict(reason))
            }
            CommitOutcome::RolledBack(reason) | CommitOutcome::Unknown(reason) => {
                Err(RuntimeError::unavailable(reason))
            }
        }
    }

    /// Persists live runtime settings to the shared cluster journal (PostgreSQL)
    /// when supported. Returns `Ok(true)` if persisted to cluster storage, or
    /// `Ok(false)` when using local SQLite / memory / Cloudflare backends.
    pub async fn persist_live_settings(
        &self,
        settings: &LiveRuntimeSettings,
    ) -> Result<bool, RuntimeError> {
        self.persist_live_settings_if_version(settings, None).await
    }

    pub async fn persist_live_settings_if_version(
        &self,
        settings: &LiveRuntimeSettings,
        expected_version: Option<u64>,
    ) -> Result<bool, RuntimeError> {
        self.write_cluster_settings_if_version(Some(settings), expected_version)
            .await
    }

    /// Removes persisted cluster runtime settings overrides (restoring baseline).
    pub async fn clear_persisted_live_settings(&self) -> Result<bool, RuntimeError> {
        self.clear_persisted_live_settings_if_version(None).await
    }

    pub async fn clear_persisted_live_settings_if_version(
        &self,
        expected_version: Option<u64>,
    ) -> Result<bool, RuntimeError> {
        self.write_cluster_settings_if_version(None, expected_version)
            .await
    }

    pub async fn cluster_settings_version(&self) -> Result<Option<u64>, RuntimeError> {
        let Some(journal) = &self.inner.journal else {
            return Ok(None);
        };
        journal
            .cluster_settings_version()
            .await
            .map_err(|error| RuntimeError::unavailable(format!("read settings version: {error:#}")))
    }

    pub async fn refresh_persisted_live_settings(&self) -> Result<bool, RuntimeError> {
        let Some(journal) = &self.inner.journal else {
            return Ok(false);
        };
        let Some(encoded) = journal.load_cluster_settings().await.map_err(|error| {
            RuntimeError::unavailable(format!("read persisted settings: {error:#}"))
        })?
        else {
            return Ok(false);
        };
        let settings: LiveRuntimeSettings = serde_json::from_str(&encoded).map_err(|error| {
            RuntimeError::unavailable(format!("decode persisted settings: {error}"))
        })?;
        self.update_live_settings(settings)?;
        Ok(true)
    }

    pub async fn handoff_to(&self, target: &str) -> Result<(), RuntimeError> {
        self.ensure_active_leader()?;
        let Some(journal) = &self.inner.journal else {
            return Err(RuntimeError::unavailable(
                "shard handoff requires a durable journal",
            ));
        };
        let term = self.inner.generation.load(Ordering::Acquire);
        let accepted = journal
            .handoff(term, target)
            .await
            .map_err(|error| RuntimeError::unavailable(format!("handoff shard: {error:#}")))?;
        if !accepted {
            return Err(RuntimeError::stale(
                "shard handoff was not accepted by the current lease",
            ));
        }
        self.inner.mark_lease_lost("shard handoff requested");
        self.shutdown().await;
        Ok(())
    }

    /// Best-effort lookup of the currently active leader's advertised endpoint.
    pub async fn leader_endpoint(&self) -> Option<String> {
        let journal = self.inner.journal.as_ref()?;
        journal.leader_endpoint().await
    }

    pub fn subscribe_leadership(&self) -> watch::Receiver<bool> {
        self.inner.leadership.subscribe_leadership()
    }

    pub async fn wait_for_lease_loss(&self) {
        self.inner.leadership.wait_for_lease_loss().await;
    }

    pub fn ensure_active_leader(&self) -> Result<(), RuntimeError> {
        self.inner.ensure_active_leader()
    }

    pub(crate) fn result_budget(&self) -> Arc<ByteBudget> {
        Arc::clone(&self.inner.result_budget)
    }

    fn normalize(
        &self,
        mut spec: JobSpec,
        durability: Durability,
    ) -> Result<(JobSpec, u32), RuntimeError> {
        let limits = &self.inner.config.limits;
        if spec.demand.interface.trim().is_empty() {
            return Err(RuntimeError::invalid("demand.interface is required"));
        }
        if spec.demand.interface.len() > api::MAX_INTERFACE_BYTES {
            return Err(RuntimeError::invalid(format!(
                "demand.interface exceeds {} bytes",
                api::MAX_INTERFACE_BYTES
            )));
        }
        if !api::is_valid_interface_name(&spec.demand.interface) {
            return Err(RuntimeError::invalid(format!(
                "demand.interface must be 1..={} bytes with no ASCII whitespace or control characters",
                api::MAX_INTERFACE_BYTES
            )));
        }
        if spec.inputs.len() > limits.max_objects as usize {
            return Err(RuntimeError::invalid(format!(
                "a job may carry at most {} input objects",
                limits.max_objects
            )));
        }
        let mut total = spec.params.len() as u64;
        for input in &spec.inputs {
            if matches!(input, api::Object::Uri { uri, .. } if uri.is_empty()) {
                return Err(RuntimeError::invalid("object URI must not be empty"));
            }
            let size = input.inline_len() as u64;
            if size > limits.max_inline_object_bytes {
                return Err(RuntimeError::invalid(format!(
                    "input object of {size} bytes exceeds {} bytes",
                    limits.max_inline_object_bytes
                )));
            }
            total += size;
        }
        if total > limits.max_inline_total_bytes {
            return Err(RuntimeError::invalid(format!(
                "inputs and params total {total} bytes, above {}",
                limits.max_inline_total_bytes
            )));
        }
        let ident_limit = limits.max_identifier_bytes as usize;
        if spec.demand.affinity_key.len() > ident_limit
            || spec.policy.fairness_key.len() > ident_limit
            || spec.policy.concurrency_key.len() > ident_limit
        {
            return Err(RuntimeError::invalid(format!(
                "routing keys (affinity_key, fairness_key, concurrency_key) must be at most {ident_limit} bytes"
            )));
        }
        let metadata = spec.demand.interface.len()
            + spec.demand.affinity_key.len()
            + spec.policy.fairness_key.len()
            + spec.policy.concurrency_key.len()
            + api::metadata_bytes(&spec.metadata)
            + api::metadata_bytes(&spec.demand.required_attributes)
            + api::metadata_bytes(&spec.demand.preferred_attributes)
            + spec
                .demand
                .required_capacity
                .keys()
                .map(String::len)
                .sum::<usize>()
            + spec
                .inputs
                .iter()
                .map(|o| api::metadata_bytes(o.metadata()))
                .sum::<usize>();
        if metadata > limits.max_metadata_bytes as usize {
            return Err(RuntimeError::invalid(format!(
                "metadata and attributes total {metadata} bytes, above {}",
                limits.max_metadata_bytes
            )));
        }
        if spec
            .demand
            .required_capacity
            .values()
            .any(|value| *value < 0)
        {
            return Err(RuntimeError::invalid(
                "required capacity cannot be negative",
            ));
        }
        spec.policy.durability = Some(durability);
        spec.policy.priority = spec
            .policy
            .priority
            .min(self.inner.config.priority_levels.saturating_sub(1));
        let default_max_attempts = self.inner.live().default_max_attempts;
        let max_attempts = spec
            .policy
            .max_attempts
            .filter(|attempts| *attempts > 0)
            .unwrap_or(default_max_attempts)
            .clamp(1, self.inner.config.max_attempts_limit.max(1));
        Ok((spec, max_attempts))
    }

    /// Accepts a job. Durable jobs return once acceptance is committed.
    pub async fn submit(&self, request: SubmitRequest) -> Result<SubmitOutcome, RuntimeError> {
        self.ensure_active_leader()?;
        let namespace = check_namespace(request.namespace.as_deref().unwrap_or_default())?;
        let durability = request
            .spec
            .policy
            .durability
            .unwrap_or(Durability::Durable);
        let (spec, max_attempts) = self.normalize(request.spec, durability)?;
        let requested = request.job_id.filter(|id| !id.trim().is_empty());
        // The fingerprint serves idempotent resubmission (caller-chosen ids)
        // and the journal (durable jobs); other jobs skip the hashing.
        let spec_hash = if requested.is_some() || durability == Durability::Durable {
            identity::spec_hash(&spec, durability)
        } else {
            String::new()
        };
        let mut spec = Some(spec);
        if requested
            .as_ref()
            .is_some_and(|id| id.len() > self.inner.config.limits.max_identifier_bytes as usize)
        {
            return Err(RuntimeError::invalid("job_id is too long"));
        }
        // A caller-chosen id may belong to a durable job that already left
        // memory; generated ids cannot.
        let mut cold_checked = requested.is_none() || self.inner.journal.is_none();
        let raw_id: Arc<str> = match requested {
            Some(id) => Arc::from(id),
            None => machine::new_id_arc(),
        };
        let scoped_id = identity::encode_scoped_arc(namespace, &raw_id);
        let conflict = |existing: &str| -> Result<(), RuntimeError> {
            if existing.is_empty() {
                return Err(RuntimeError::conflict(format!(
                    "job '{raw_id}' exists and was not created by an idempotent submission"
                )));
            }
            if existing != spec_hash {
                return Err(RuntimeError::conflict(format!(
                    "job '{raw_id}' exists with a different specification"
                )));
            }
            if request.conflict == api::ConflictPolicy::Fail {
                return Err(RuntimeError::conflict(format!(
                    "job '{raw_id}' already exists"
                )));
            }
            Ok(())
        };
        enum Next {
            Done(Box<SubmitOutcome>),
            Wait(oneshot::Receiver<Result<JobView, RuntimeError>>, bool),
            ColdCheck,
        }
        loop {
            let next = {
                let mut st = self.inner.lock();
                let now = now_ms();
                if let Some(job) = st.jobs.get_mut(&scoped_id) {
                    job.ensure_accessible()?;
                    conflict(&job.spec_hash)?;
                    if !matches!(job.phase, Phase::Accepting) {
                        Next::Done(Box::new(SubmitOutcome {
                            job: job.view(false),
                            created: false,
                        }))
                    } else {
                        let (tx, rx) = oneshot::channel();
                        job.accept_waiters.push(tx);
                        Next::Wait(rx, false)
                    }
                } else if !cold_checked {
                    Next::ColdCheck
                } else {
                    if durability == Durability::Durable && !self.inner.journal_writable() {
                        return Err(match self.inner.journal {
                            None => {
                                RuntimeError::unavailable("durable execution requires a journal")
                            }
                            Some(_) => RuntimeError::unavailable(format!(
                                "journal is unavailable: {:?}",
                                self.inner.journal_health()
                            )),
                        });
                    }
                    let spec = spec.take().expect("a job is inserted at most once");
                    let input_permit = self.inner.admit(&st, namespace, &spec)?;
                    self.inner.insert_job(
                        &mut st,
                        Arc::clone(&scoped_id),
                        spec,
                        durability,
                        spec_hash.clone(),
                        max_attempts,
                        None,
                        input_permit,
                        now,
                    );
                    if durability == Durability::Ephemeral {
                        let view = st.jobs[&scoped_id].view(false);
                        self.inner
                            .dispatch_pair_locked(&mut st, namespace, &view.interface, now);
                        Next::Done(Box::new(SubmitOutcome {
                            job: view,
                            created: true,
                        }))
                    } else {
                        if let Err(error) = self.inner.begin_accept(&mut st, &scoped_id) {
                            self.inner.remove_unaccepted_locked(
                                &mut st,
                                &scoped_id,
                                &error.to_string(),
                            );
                            return Err(error);
                        }
                        let (tx, rx) = oneshot::channel();
                        st.jobs
                            .get_mut(&scoped_id)
                            .expect("job")
                            .accept_waiters
                            .push(tx);
                        Next::Wait(rx, true)
                    }
                }
            };
            let (receiver, created) = match next {
                Next::Done(outcome) => return Ok(*outcome),
                Next::ColdCheck => {
                    let journal = self.inner.journal.as_ref().expect("journal");
                    let stored = journal.spec_hash(&scoped_id).await.map_err(|error| {
                        RuntimeError::unavailable(format!("read journal: {error:#}"))
                    })?;
                    if let Some(existing) = stored {
                        conflict(&existing)?;
                        return Ok(SubmitOutcome {
                            job: self.get_job_in(namespace, &raw_id, false).await?,
                            created: false,
                        });
                    }
                    cold_checked = true;
                    continue;
                }
                Next::Wait(receiver, created) => (receiver, created),
            };
            let job = receiver
                .await
                .map_err(|_| RuntimeError::unavailable("runtime stopped"))??;
            return Ok(SubmitOutcome { job, created });
        }
    }

    /// Starts an ephemeral execution whose events the caller follows.
    pub async fn invoke(&self, request: InvokeRequest) -> Result<Execution, RuntimeError> {
        self.ensure_active_leader()?;
        let namespace = check_namespace(request.namespace.as_deref().unwrap_or_default())?;
        let (spec, max_attempts) = self.normalize(request.spec, Durability::Ephemeral)?;
        let (meta, payload) = state::JobMeta::split_spec(spec);
        let payload_bytes = payload.as_ref().map_or(0, |p| p.payload_bytes());
        let assign_inline_bytes = payload.as_ref().map_or(0, |p| p.assign_inline_bytes());
        let raw_id = machine::new_id_arc();
        let scoped_id = identity::encode_scoped_arc(namespace, &raw_id);
        let attempt_id = machine::new_id_arc();
        let lease_id = machine::new_lease_id(&self.inner);
        let limits = &self.inner.config.limits;
        let input = (request.input == InputMode::Streaming).then(|| {
            Arc::new(InputLog::new(
                limits.max_inline_total_bytes.saturating_sub(payload_bytes),
                Arc::clone(&self.inner.input_budget),
            ))
        });
        let generation = self.inner.generation.load(Ordering::Acquire);
        let prealloc_log = Arc::new(JobLog::new_prealloc(
            Arc::clone(&raw_id),
            generation << 32,
            self.inner.config.event_log_max_events,
            self.inner.config.event_log_max_bytes,
            Arc::clone(&self.inner.event_budget),
        ));
        let prealloc_stream = Arc::new(state::AttemptStream::new_unattached(
            Arc::clone(&scoped_id),
            Arc::clone(&attempt_id),
            true,
        ));
        let (log, sub) = {
            let mut st = self.inner.lock();
            let now = now_ms();
            let input_permit = self
                .inner
                .admit_meta(&st, namespace, &meta, payload_bytes)?;
            let mut meta_slot = Some(meta);
            let mut payload_slot = payload;
            let mut permit_slot = Some(input_permit);
            let mut log_slot = Some(prealloc_log);
            match self.inner.invoke_ephemeral_direct_locked(
                &mut st,
                namespace,
                Arc::clone(&raw_id),
                Arc::clone(&scoped_id),
                attempt_id,
                lease_id,
                &mut meta_slot,
                &mut payload_slot,
                assign_inline_bytes,
                max_attempts,
                input.clone(),
                &mut permit_slot,
                &mut log_slot,
                prealloc_stream,
                now,
            ) {
                Some(direct) => direct,
                None => {
                    self.inner.insert_job_parts(
                        &mut st,
                        Arc::clone(&scoped_id),
                        Arc::clone(&raw_id),
                        namespace.to_string(),
                        meta_slot.expect("meta"),
                        payload_slot,
                        Durability::Ephemeral,
                        String::new(),
                        max_attempts,
                        input.clone(),
                        permit_slot.expect("permit"),
                        log_slot.expect("log"),
                        now,
                    );
                    let job = st.jobs.get_mut(&scoped_id).expect("job");
                    job.streamed = true;
                    let iface = job.meta.demand.interface.clone();
                    let log = Arc::clone(&job.log);
                    log.set_primary(true);
                    let sub = log.subscribe();
                    self.inner
                        .dispatch_pair_locked(&mut st, namespace, &iface, now);
                    (log, sub)
                }
            }
        };
        Ok(Execution {
            job_id: raw_id.to_string(),
            events: follow(sub, 0, true, false),
            input: input.map(|log| InputSink { log }),
            _guard: CancelOnDrop {
                me: Arc::downgrade(&self.inner),
                job_id: scoped_id,
                log,
            },
        })
    }

    pub fn watch(&self, job_id: &str, after_sequence: u64) -> Result<EventStream, RuntimeError> {
        self.watch_in(DEFAULT_NAMESPACE, job_id, after_sequence)
    }

    /// Follows a job's events after `after_sequence` until it finishes.
    /// `after_sequence = 0` starts at the oldest event still held and never
    /// reports `CursorExpired`; a non-zero sequence older than what is held
    /// ends the stream with `CursorExpired{oldest}`.
    pub fn watch_in(
        &self,
        namespace: &str,
        job_id: &str,
        after_sequence: u64,
    ) -> Result<EventStream, RuntimeError> {
        self.ensure_active_leader()?;
        let ns = check_namespace(namespace)?;
        let scoped_id = identity::encode_scoped_id(ns, job_id);
        let st = self.inner.lock();
        if let Some(job) = st.jobs.get(scoped_id.as_str()) {
            job.ensure_accessible()?;
            if !job.cold_terminal {
                let sub = job.log.subscribe();
                return Ok(follow(sub, after_sequence, false, false));
            }
        }
        if self.inner.journal.is_none() {
            return Err(RuntimeError::not_found("job", job_id));
        }
        drop(st);
        // Possibly an evicted durable job: replay its acceptance and outcome.
        let runtime = self.clone();
        let ns = ns.to_string();
        let raw = job_id.to_string();
        Ok(EventStream::cold(async_stream::stream! {
            match runtime.get_job_in(&ns, &raw, true).await {
                Err(error) => yield Err(error),
                Ok(job) => {
                    if !job.state.is_terminal() {
                        yield Err(RuntimeError::unavailable(
                            "job is active but its event log is not retained",
                        ));
                        return;
                    }
                    match runtime.replayed_events(&job, after_sequence) {
                        Ok(events) => {
                            for event in events {
                                yield Ok(event);
                            }
                        }
                        Err(error) => yield Err(error),
                    }
                }
            }
        }))
    }

    pub async fn events(
        &self,
        job_id: &str,
        after_sequence: u64,
    ) -> Result<(Vec<ExecutionEvent>, bool), RuntimeError> {
        self.events_in(DEFAULT_NAMESPACE, job_id, after_sequence)
            .await
    }

    /// Events after `after_sequence`, and whether the job's log has ended.
    /// Evicted durable jobs are read back from the journal as their
    /// acceptance and outcome. `after_sequence = 0` starts at the oldest event
    /// still held and never fails with `CursorExpired`; a non-zero sequence
    /// older than what is held gets `CursorExpired{oldest}`.
    pub async fn events_in(
        &self,
        namespace: &str,
        job_id: &str,
        after_sequence: u64,
    ) -> Result<(Vec<ExecutionEvent>, bool), RuntimeError> {
        self.ensure_active_leader()?;
        let ns = check_namespace(namespace)?;
        let scoped_id = identity::encode_scoped_id(ns, job_id);
        let log = {
            let st = self.inner.lock();
            match st.jobs.get(scoped_id.as_str()) {
                Some(job) => {
                    job.ensure_accessible()?;
                    (!job.cold_terminal).then(|| Arc::clone(&job.log))
                }
                None => None,
            }
        };
        if let Some(log) = log {
            return log
                .read_after(after_sequence)
                .map_err(RuntimeError::cursor_expired);
        }
        if self.inner.journal.is_none() {
            return Err(RuntimeError::not_found("job", job_id));
        }
        let job = self.get_job_in(ns, job_id, true).await?;
        if !job.state.is_terminal() {
            return Err(RuntimeError::unavailable(
                "job is active but its event log is not retained",
            ));
        }
        Ok((self.replayed_events(&job, after_sequence)?, true))
    }

    /// The specification of a job held in memory. Inputs and params are
    /// dropped once the job is terminal.
    pub fn spec(&self, job_id: &str) -> Result<Arc<JobSpec>, RuntimeError> {
        self.spec_in(DEFAULT_NAMESPACE, job_id)
    }

    pub fn spec_in(&self, namespace: &str, job_id: &str) -> Result<Arc<JobSpec>, RuntimeError> {
        let ns = check_namespace(namespace)?;
        let scoped_id = identity::encode_scoped_id(ns, job_id);
        let st = self.inner.lock();
        st.jobs
            .get(scoped_id.as_str())
            .map(|job| Arc::new(job.to_spec()))
            .ok_or_else(|| RuntimeError::not_found("job", job_id))
    }

    /// Acceptance and outcome of a job known only to the journal.
    fn replayed_events(
        &self,
        job: &JobView,
        after_sequence: u64,
    ) -> Result<Vec<ExecutionEvent>, RuntimeError> {
        // Finished takes the generation's last sequence: above anything the
        // job's live log handed out, below the next generation.
        let base = self.generation() << 32;
        let accepted_seq = base + 1;
        let finished_seq = base + 0xFFFF_FFFF;
        if after_sequence > 0 && (after_sequence < base || after_sequence > finished_seq) {
            return Err(RuntimeError::cursor_expired(accepted_seq));
        }
        let mut out = Vec::with_capacity(
            usize::from(accepted_seq > after_sequence) + usize::from(finished_seq > after_sequence),
        );
        if accepted_seq > after_sequence {
            out.push(ExecutionEvent {
                job_id: job.job_id.clone(),
                sequence: accepted_seq,
                attempt_id: job.current_attempt_id.clone(),
                at_ms: job.updated_at_ms,
                kind: EventKind::Accepted,
            });
        }
        if finished_seq > after_sequence {
            out.push(ExecutionEvent {
                job_id: job.job_id.clone(),
                sequence: finished_seq,
                attempt_id: job.current_attempt_id.clone(),
                at_ms: job.updated_at_ms,
                kind: EventKind::Finished {
                    state: job.state,
                    outputs: job.outputs.clone().unwrap_or_default(),
                    error: job.error.clone(),
                    handler_duration_ms: None,
                },
            });
        }
        Ok(out)
    }

    pub async fn get_job(
        &self,
        job_id: &str,
        include_outputs: bool,
    ) -> Result<JobView, RuntimeError> {
        self.get_job_in(DEFAULT_NAMESPACE, job_id, include_outputs)
            .await
    }

    pub async fn get_job_in(
        &self,
        namespace: &str,
        job_id: &str,
        include_outputs: bool,
    ) -> Result<JobView, RuntimeError> {
        self.ensure_active_leader()?;
        let ns = check_namespace(namespace)?;
        let scoped_id = identity::encode_scoped_id(ns, job_id);
        {
            let st = self.inner.lock();
            if let Some(job) = st.jobs.get(scoped_id.as_str()) {
                job.ensure_accessible()?;
                if !include_outputs || !job.cold_terminal {
                    return Ok(job.view(include_outputs));
                }
            }
        }
        let journal = self
            .inner
            .journal
            .as_ref()
            .ok_or_else(|| RuntimeError::not_found("job", job_id))?;
        match journal
            .load_job(&scoped_id, include_outputs, self.result_budget())
            .await
        {
            Ok(Some(stored)) => Ok(view_from_stored(stored, include_outputs)),
            Ok(None) => Err(RuntimeError::not_found("job", job_id)),
            Err(error) => Err(error
                .downcast_ref::<RuntimeError>()
                .cloned()
                .unwrap_or_else(|| RuntimeError::unavailable(format!("read journal: {error:#}")))),
        }
    }

    fn inspect_retained_job(&self, scoped_id: &str) -> Result<Option<JobInspection>, RuntimeError> {
        let retained = {
            let st = self.inner.lock();
            match st.jobs.get(scoped_id) {
                Some(job) => {
                    job.ensure_accessible()?;
                    (!job.cold_terminal).then(|| {
                        (
                            job.view(true),
                            Arc::clone(&job.meta),
                            job.payload.clone(),
                            Arc::clone(&job.log),
                        )
                    })
                }
                None => None,
            }
        };
        if let Some((job, meta, payload, log)) = retained {
            let (inputs, params) = match payload {
                Some(payload) => (payload.inputs.clone(), payload.params.clone()),
                None => (Vec::new(), bytes::Bytes::new()),
            };
            let spec = Arc::new(JobSpec {
                demand: meta.demand.clone(),
                inputs,
                params,
                policy: meta.policy.clone(),
                metadata: meta.metadata.clone(),
            });
            let events = log.inspect_events();
            return Ok(Some(JobInspection {
                job,
                spec: Some(spec),
                events,
            }));
        }
        Ok(None)
    }

    /// Reads a detail view without loading a cold result twice for its view
    /// and replayed events. Event cloning happens outside the runtime lock.
    pub async fn inspect_job(&self, job_id: &str) -> Result<JobInspection, RuntimeError> {
        self.inspect_job_in(DEFAULT_NAMESPACE, job_id).await
    }

    pub async fn inspect_job_in(
        &self,
        namespace: &str,
        job_id: &str,
    ) -> Result<JobInspection, RuntimeError> {
        self.ensure_active_leader()?;
        let ns = check_namespace(namespace)?;
        let scoped_id = identity::encode_scoped_id(ns, job_id);
        loop {
            if let Some(retained) = self.inspect_retained_job(&scoped_id)? {
                return Ok(retained);
            }
            let job = self.get_job_in(ns, job_id, true).await?;
            if !job.state.is_terminal() {
                // Admission raced the lookup: read its live log on the next pass.
                continue;
            }
            let events = self.replayed_events(&job, 0).unwrap_or_default();
            return Ok(JobInspection {
                job,
                spec: None,
                events,
            });
        }
    }

    /// Management inspection: cold inline outputs are read as bounded prefixes
    /// directly in storage and never consume the business result-byte budget.
    pub async fn inspect_job_preview(&self, job_id: &str) -> Result<JobPreview, RuntimeError> {
        self.inspect_job_preview_in(DEFAULT_NAMESPACE, job_id).await
    }

    pub async fn inspect_job_preview_in(
        &self,
        namespace: &str,
        job_id: &str,
    ) -> Result<JobPreview, RuntimeError> {
        self.ensure_active_leader()?;
        let ns = check_namespace(namespace)?;
        let scoped_id = identity::encode_scoped_id(ns, job_id);
        loop {
            if let Some(JobInspection {
                mut job,
                spec,
                events,
            }) = self.inspect_retained_job(&scoped_id)?
            {
                let outputs = job
                    .outputs
                    .take()
                    .unwrap_or_default()
                    .iter()
                    .map(ObjectPreview::from)
                    .collect();
                return Ok(JobPreview {
                    job,
                    spec,
                    events,
                    outputs,
                });
            }
            let journal = self
                .inner
                .journal
                .as_ref()
                .ok_or_else(|| RuntimeError::not_found("job", job_id))?;
            let (stored, outputs) = journal
                .load_job_preview(&scoped_id)
                .await
                .map_err(|error| {
                    RuntimeError::unavailable(format!("read journal preview: {error:#}"))
                })?
                .ok_or_else(|| RuntimeError::not_found("job", job_id))?;
            if !stored.state.is_terminal() {
                // Admission raced the lookup: use its live spec and events.
                continue;
            }
            let job = view_from_stored(stored, false);
            let events = self.replayed_events(&job, 0).unwrap_or_default();
            return Ok(JobPreview {
                job,
                spec: None,
                events,
                outputs,
            });
        }
    }

    /// Cancels a job and returns its final view. Durable jobs return once the
    /// cancellation is committed.
    pub async fn cancel(&self, job_id: &str, reason: String) -> Result<JobView, RuntimeError> {
        self.cancel_in(DEFAULT_NAMESPACE, job_id, reason).await
    }

    pub async fn cancel_in(
        &self,
        namespace: &str,
        job_id: &str,
        reason: String,
    ) -> Result<JobView, RuntimeError> {
        self.ensure_active_leader()?;
        let ns = check_namespace(namespace)?;
        let scoped_id = identity::encode_scoped_id(ns, job_id);
        let receiver = {
            let mut st = self.inner.lock();
            let now = now_ms();
            match st.jobs.get_mut(scoped_id.as_str()) {
                None => None,
                Some(_) => Some(Self::start_cancel(
                    &self.inner,
                    &mut st,
                    &scoped_id,
                    reason,
                    now,
                )?),
            }
        };
        match receiver {
            None => self.get_job_in(ns, job_id, false).await,
            Some(receiver) => receiver
                .await
                .map_err(|_| RuntimeError::unavailable("runtime stopped"))?,
        }
    }

    fn start_cancel(
        inner: &Inner,
        st: &mut State,
        job_id: &str,
        reason: String,
        now: u64,
    ) -> Result<oneshot::Receiver<Result<JobView, RuntimeError>>, RuntimeError> {
        {
            let job = st.jobs.get_mut(job_id).expect("job");
            job.ensure_accessible()?;
            let (tx, rx) = oneshot::channel();
            if job.is_terminal() {
                let _ = tx.send(Ok(job.view(false)));
                return Ok(rx);
            }
            let reason = if reason.trim().is_empty() {
                "cancelled".to_string()
            } else {
                api::truncate_utf8(reason, api::MAX_ERROR_MESSAGE_BYTES)
            };
            job.cancel_requested.get_or_insert(reason);
            job.waiters.push(tx);
            inner.cancel_locked(st, job_id, now);
            Ok(rx)
        }
    }

    pub async fn list_jobs(&self, filter: JobFilter) -> Result<JobPage, RuntimeError> {
        let result = self.query_jobs(api::JobQuery {
            states: filter.states,
            interface: filter.interface,
            namespace: filter.namespace,
            limit: filter.limit,
            page_token: filter.page_token,
            ..Default::default()
        })?;
        Ok(JobPage {
            jobs: result.jobs,
            next_page_token: result.next_page_token,
        })
    }

    pub fn list_workers(&self) -> Vec<WorkerView> {
        let st = self.inner.lock();
        let mut live_keys = ahash::AHashSet::with_capacity(st.sessions.len());
        let mut workers: Vec<WorkerView> = st
            .sessions
            .values()
            .map(|session| {
                let first_seen = st.workers.get(&session.worker_key).map(|r| r.first_seen_ms);
                live_keys.insert(session.worker_key.clone());
                session.worker_view(first_seen)
            })
            .collect();
        for (key, record) in &st.workers {
            if record.offline_since_ms.is_some() && !live_keys.contains(key) {
                workers.push(state::offline_worker_view(record));
            }
        }
        drop(st);
        workers.sort_by(|a, b| {
            a.offline_since_ms
                .is_some()
                .cmp(&b.offline_since_ms.is_some())
                .then_with(|| a.worker_id.cmp(&b.worker_id))
                .then_with(|| a.session_id.cmp(&b.session_id))
        });
        workers
    }

    pub fn find_worker(&self, namespace: &str, worker_id: &str) -> Option<WorkerView> {
        let st = self.inner.lock();
        if let Some(session) = st
            .sessions
            .values()
            .filter(|session| session.namespace() == namespace && session.worker_id() == worker_id)
            .min_by(|a, b| a.id.cmp(&b.id))
        {
            let first_seen = st.workers.get(&session.worker_key).map(|r| r.first_seen_ms);
            return Some(session.worker_view(first_seen));
        }
        st.workers
            .get(&(Arc::from(namespace), Arc::from(worker_id)))
            .filter(|record| record.offline_since_ms.is_some())
            .map(state::offline_worker_view)
    }

    /// Removes an offline worker registration from memory and (when durable)
    /// from the journal. Rejects active sessions with `Conflict`.
    pub async fn forget_worker(
        &self,
        scope_namespace: Option<&str>,
        namespace: &str,
        worker_id: &str,
    ) -> Result<(), RuntimeError> {
        self.ensure_active_leader()?;
        if let Some(allowed) = scope_namespace
            && allowed != namespace
        {
            return Err(RuntimeError::not_found("worker", worker_id));
        }
        let key: (Arc<str>, Arc<str>) = (Arc::from(namespace), Arc::from(worker_id));
        {
            let st = self.inner.lock();
            if st.has_live_session(namespace, worker_id) {
                return Err(RuntimeError::conflict(format!(
                    "worker '{worker_id}' has an active session; wait until it is offline before forgetting"
                )));
            }
            if !st.workers.contains_key(&key) {
                return Err(RuntimeError::not_found("worker", worker_id));
            }
        }
        if let Some(journal) = &self.inner.journal {
            let term = self.inner.generation.load(Ordering::Acquire);
            let rx = journal.enqueue(
                term,
                crate::journal::JournalOp::WorkerForget {
                    namespace: namespace.to_owned(),
                    worker_id: worker_id.to_owned(),
                },
            )?;
            let outcome = rx.await.unwrap_or_else(|_| {
                crate::journal::CommitOutcome::Unknown("journal writer stopped".into())
            });
            match outcome {
                crate::journal::CommitOutcome::Committed => {}
                crate::journal::CommitOutcome::Fenced(reason) => {
                    self.inner.mark_lease_lost(&reason);
                    return Err(RuntimeError::unavailable(reason));
                }
                crate::journal::CommitOutcome::RolledBack(reason)
                | crate::journal::CommitOutcome::Unknown(reason) => {
                    return Err(RuntimeError::unavailable(reason));
                }
            }
        }
        {
            let mut st = self.inner.lock();
            if !st.has_live_session(namespace, worker_id) {
                st.workers.remove(&key);
            }
        }
        Ok(())
    }

    /// Immediately revokes and fences worker sessions (connected or in reconnect
    /// grace) whose signed token JTI has been revoked or whose credential has expired.
    pub fn disconnect_revoked_and_expired_sessions(&self, auth: &crate::auth::AuthPolicy) -> usize {
        let now = now_ms();
        let now_secs = now / 1000;
        let mut st = self.inner.lock();
        let victims: Vec<Arc<str>> = st
            .sessions
            .iter()
            .filter(|(_, session)| {
                session
                    .token_jti
                    .as_deref()
                    .is_some_and(|jti| auth.is_jti_revoked(jti))
                    || session.token_exp.is_some_and(|exp| exp <= now_secs)
            })
            .map(|(id, _)| Arc::clone(id))
            .collect();
        let count = victims.len();
        for session_id in victims {
            self.inner.revoke_session_locked(&mut st, &session_id, now);
        }
        if count > 0 {
            self.inner.dispatch_locked(&mut st, now);
        }
        count
    }

    fn health_locked(&self, st: &State, journal: api::JournalHealth) -> Health {
        let status = self.inner.leadership.check();
        let live = !matches!(status, LeaseStatus::Lost | LeaseStatus::Expired);
        let active = status == LeaseStatus::Active;
        Health {
            live,
            ready: live
                && active
                && !st.shutting_down
                && matches!(
                    journal,
                    api::JournalHealth::Disabled | api::JournalHealth::Healthy
                ),
            journal,
        }
    }

    pub fn health(&self) -> Health {
        // Trigger synchronous local lease-expiry fencing if needed before reading health.
        let _ = self.inner.has_valid_lease_now();
        let journal = self.inner.journal_health();
        let st = self.inner.lock();
        self.health_locked(&st, journal)
    }

    pub fn stats(&self) -> RuntimeStats {
        let now = now_ms();
        let mut st = self.inner.lock();
        let (stats, _) = self.stats_locked(&mut st, now, None);
        drop(st);
        RuntimeStats {
            journal: self.inner.journal.as_ref().map(|journal| journal.stats()),
            ..stats
        }
    }

    /// Reads health, runtime stats, and worker rollup under a single state lock
    /// without cloning or sorting `Vec<WorkerView>`.
    pub fn snapshot(&self) -> RuntimeSnapshot {
        let journal = self.inner.journal_health();
        let now = now_ms();
        let mut st = self.inner.lock();
        let health = self.health_locked(&st, journal);
        let (mut stats, workers) = self.stats_locked(&mut st, now, None);
        drop(st);
        stats.journal = self.inner.journal.as_ref().map(|journal| journal.stats());
        RuntimeSnapshot {
            health,
            stats,
            workers,
        }
    }

    /// Takes a tenant-isolated runtime snapshot restricted strictly to `namespace`.
    /// Global journal stats and global memory byte budgets are omitted (`None` / `0`).
    pub fn snapshot_namespace(&self, namespace: &str) -> RuntimeSnapshot {
        let journal = self.inner.journal_health();
        let now = now_ms();
        let mut st = self.inner.lock();
        let health = self.health_locked(&st, journal);
        let (stats, workers) = self.stats_locked(&mut st, now, Some(namespace));
        RuntimeSnapshot {
            health,
            stats,
            workers,
        }
    }

    fn stats_locked(
        &self,
        st: &mut State,
        now: u64,
        namespace_filter: Option<&str>,
    ) -> (RuntimeStats, WorkerStats) {
        let (counts, mut interfaces, retained_jobs) = match namespace_filter {
            Some(ns) => {
                if st.job_index.namespace_queued_count(ns) > 0 {
                    st.ensure_job_index(now);
                }
                let (counts, interfaces) = st.job_index.namespace_snapshot(ns, now);
                let retained = counts[2] + counts[3] + counts[4];
                (counts, interfaces, retained)
            }
            None => {
                if st.job_index.counts()[0] > 0 {
                    st.ensure_job_index(now);
                }
                (
                    st.job_index.counts(),
                    st.job_index.interfaces(now),
                    st.terminal_order.len(),
                )
            }
        };
        let [queued, running, succeeded, failed, cancelled] = counts;
        let generation = st.generation;
        let mut sessions_count = 0usize;
        let mut pools_tmp: AHashMap<(&str, &str, &str), PoolStats> = AHashMap::new();
        let mut session_lease_ifaces: AHashMap<&str, usize> = AHashMap::new();
        let mut workers = WorkerStats::default();
        for session in st.sessions.values() {
            if namespace_filter.is_some_and(|ns| session.namespace() != ns) {
                continue;
            }
            sessions_count += 1;
            let free = session.free_slots() as u64;
            workers.total += 1;
            workers.active_leases += session.active.len() as u64;
            workers.last_seen_at_ms = Some(
                workers
                    .last_seen_at_ms
                    .map_or(session.last_seen_ms, |max| max.max(session.last_seen_ms)),
            );
            if session.draining {
                workers.draining += 1;
            }
            if session.tx.is_some() && !session.draining {
                workers.healthy += 1;
                for (name, value) in &session.total_capacity {
                    let entry = workers.total_capacity.entry(name.clone()).or_insert(0);
                    *entry = entry.saturating_add(*value);
                }
            }
            if session.interfaces.len() > 1 && !session.active.is_empty() {
                session_lease_ifaces.clear();
                for lease_id in &session.active {
                    if let Some(iface) = st
                        .leases
                        .get(lease_id)
                        .and_then(|lease| st.jobs.get(&lease.job_id))
                        .map(|job| job.meta.demand.interface.as_str())
                    {
                        *session_lease_ifaces.entry(iface).or_insert(0) += 1;
                    }
                }
            }
            for interface in &session.interfaces {
                let entry = interfaces.entry(interface.clone()).or_default();
                entry.sessions += 1;
                entry.free_slots += free;
                entry.last_seen_at_ms = Some(
                    entry
                        .last_seen_at_ms
                        .map_or(session.last_seen_ms, |m| m.max(session.last_seen_ms)),
                );

                let active_leases = if session.active.is_empty() {
                    0
                } else if session.interfaces.len() == 1 {
                    session
                        .active
                        .iter()
                        .filter(|lease_id| {
                            st.leases
                                .get(*lease_id)
                                .and_then(|lease| st.jobs.get(&lease.job_id))
                                .is_some_and(|job| job.meta.demand.interface == *interface)
                        })
                        .count()
                } else {
                    session_lease_ifaces
                        .get(interface.as_str())
                        .copied()
                        .unwrap_or(0)
                };

                let pool_entry = pools_tmp
                    .entry((
                        session.namespace(),
                        interface.as_str(),
                        session.pool.as_str(),
                    ))
                    .or_default();
                pool_entry.sessions += 1;
                pool_entry.free_slots += free;
                pool_entry.active_leases += active_leases;
            }
        }
        for ((ns, wid), record) in &st.workers {
            if record.offline_since_ms.is_none() || st.has_live_session(ns, wid) {
                continue;
            }
            if namespace_filter.is_some_and(|filter| ns.as_ref() != filter) {
                continue;
            }
            workers.offline += 1;
            workers.last_seen_at_ms = Some(
                workers
                    .last_seen_at_ms
                    .map_or(record.last_seen_ms, |max| max.max(record.last_seen_ms)),
            );
            for interface in &record.interfaces {
                let entry = interfaces.entry(interface.clone()).or_default();
                entry.offline_workers += 1;
                entry.last_seen_at_ms = Some(
                    entry
                        .last_seen_at_ms
                        .map_or(record.last_seen_ms, |m| m.max(record.last_seen_ms)),
                );
            }
        }
        let live = self.inner.live();
        for (namespace, ifaces) in &st.queues {
            if namespace_filter.is_some_and(|ns| namespace != ns) {
                continue;
            }
            for (interface, queue) in ifaces {
                if queue.is_empty() {
                    continue;
                }
                let primary_pool = live
                    .interfaces
                    .get(interface)
                    .and_then(|policy| policy.pool_tiers.first())
                    .map(|tier| tier.pool.as_str())
                    .unwrap_or("");
                let entry = pools_tmp
                    .entry((namespace.as_str(), interface.as_str(), primary_pool))
                    .or_default();
                entry.desired_additional_slots =
                    queue.len().saturating_sub(entry.free_slots as usize);
            }
        }
        let pools: BTreeMap<(String, String, String), PoolStats> = pools_tmp
            .into_iter()
            .map(|((ns, iface, pool), stats)| {
                ((ns.to_string(), iface.to_string(), pool.to_string()), stats)
            })
            .collect();
        drop(live);
        let ((input_bytes, result_bytes, event_bytes), counters) = if namespace_filter.is_some() {
            Default::default()
        } else {
            (
                (
                    self.inner.input_budget.used(),
                    self.inner.result_budget.used(),
                    self.inner.event_budget.used(),
                ),
                st.counters,
            )
        };
        (
            RuntimeStats {
                generation,
                queued,
                running,
                succeeded,
                failed,
                cancelled,
                retained_jobs,
                sessions: sessions_count,
                interfaces,
                pools,
                journal: None,
                input_bytes,
                result_bytes,
                event_bytes,
                jobs_submitted_total: counters.jobs_submitted,
                jobs_succeeded_total: counters.jobs_succeeded,
                jobs_failed_total: counters.jobs_failed,
                jobs_cancelled_total: counters.jobs_cancelled,
                attempts_started_total: counters.attempts_started,
            },
            workers,
        )
    }

    /// Begins graceful draining before network listeners stop: immediately
    /// flips readiness to `false`, stops admitting/dispatching new work, and
    /// sends `Drain` frames to connected workers while their streams are still open.
    pub fn begin_drain(&self) {
        self.inner.leadership.begin_drain();
        let mut st = self.inner.lock();
        if st.shutting_down {
            return;
        }
        st.shutting_down = true;
        let now = now_ms();
        let sessions: Vec<Arc<str>> = st.sessions.keys().cloned().collect();
        for session_id in sessions {
            self.inner.send_locked(
                &mut st,
                &session_id,
                anyserve_proto::v2::server_message::Msg::Drain(anyserve_proto::v2::Drain {}),
                now,
            );
        }
    }

    /// Stops accepting work, asks workers to drain, flushes queued commits, and
    /// relinquishes leadership so a standby can take over immediately.
    pub async fn shutdown(&self) {
        let already_lost = self.inner.leadership.begin_shutdown();
        self.begin_drain();
        self.inner.leadership.deactivate_for_shutdown();
        if let Some(journal) = &self.inner.journal {
            if already_lost {
                // Fenced leader: bound teardown tightly so a blackholed DB socket
                // can never wedge process exit into a zombie state.
                let _ = tokio::time::timeout(Duration::from_secs(2), journal.close()).await;
            } else {
                journal.close().await;
            }
        }
        let lease = self.inner.leadership.take_lease_handle();
        if let Some(lease) = lease {
            if already_lost {
                // Dropping `LeaseHandle` stops renewal without waiting on an
                // unreachable database to relinquish an already-lost lease.
                drop(lease);
            } else {
                lease.relinquish().await;
            }
        }
        {
            let mut st = self.inner.lock();
            for session in st.sessions.values_mut() {
                session.tx = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn empty_uri_inputs_are_rejected_without_rejecting_empty_inline() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let mut spec = JobSpec::default();
        spec.demand.interface = "opaque-uri".into();
        spec.policy.durability = Some(Durability::Ephemeral);
        spec.inputs.push(api::Object::Uri {
            uri: String::new(),
            metadata: Default::default(),
        });
        assert_eq!(
            runtime
                .submit(SubmitRequest {
                    spec: spec.clone(),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .kind,
            crate::error::ErrorKind::InvalidArgument
        );
        assert_eq!(
            runtime
                .invoke(InvokeRequest {
                    spec: spec.clone(),
                    ..Default::default()
                })
                .await
                .err()
                .unwrap()
                .kind,
            crate::error::ErrorKind::InvalidArgument
        );
        spec.inputs = vec![
            api::Object::inline(bytes::Bytes::new()),
            api::Object::Uri {
                uri: "relative/video.mp4".into(),
                metadata: Default::default(),
            },
        ];
        runtime
            .submit(SubmitRequest {
                spec,
                ..Default::default()
            })
            .await
            .unwrap();
        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn interface_names_are_bounded_to_64_bytes_and_reject_whitespace_or_control_chars() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let exact_64 = format!("domain.action.{}.v1", "a".repeat(47));
        assert_eq!(exact_64.len(), api::MAX_INTERFACE_BYTES);
        let over_65 = format!("domain.action.{}.v1", "a".repeat(48));
        assert_eq!(over_65.len(), api::MAX_INTERFACE_BYTES + 1);

        // 64-byte domain.action.v1-style interface succeeds on Hello, Submit, and Invoke.
        let _session = runtime
            .open_session(anyserve_proto::v2::Hello {
                worker_id: "w-64".into(),
                interfaces: vec![exact_64.clone()],
                max_concurrency: 1,
                ..Default::default()
            })
            .unwrap();

        let mut ok_spec = JobSpec::default();
        ok_spec.demand.interface = exact_64.clone();
        ok_spec.policy.durability = Some(Durability::Ephemeral);
        let submitted = runtime
            .submit(SubmitRequest {
                spec: ok_spec.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(submitted.job.interface, exact_64);

        let exec = runtime
            .invoke(InvokeRequest {
                spec: ok_spec,
                ..Default::default()
            })
            .await
            .unwrap();
        drop(exec);

        // 65-byte, empty, whitespace, and ASCII control-character interfaces fail with InvalidArgument.
        for bad in [
            over_65.as_str(),
            "",
            "   ",
            "domain.action.v1 ",
            "domain action.v1",
            "domain\taction.v1",
            "domain\naction.v1",
            "domain\x00action.v1",
            "domain\x7faction.v1",
        ] {
            let hello_err = runtime
                .open_session(anyserve_proto::v2::Hello {
                    worker_id: "w-bad".into(),
                    interfaces: vec![bad.to_string()],
                    ..Default::default()
                })
                .err()
                .expect(bad);
            assert_eq!(hello_err.kind, crate::error::ErrorKind::InvalidArgument);

            let mut bad_spec = JobSpec::default();
            bad_spec.demand.interface = bad.to_string();
            bad_spec.policy.durability = Some(Durability::Ephemeral);
            let sub_err = runtime
                .submit(SubmitRequest {
                    spec: bad_spec.clone(),
                    ..Default::default()
                })
                .await
                .unwrap_err();
            assert_eq!(sub_err.kind, crate::error::ErrorKind::InvalidArgument);

            let inv_err = runtime
                .invoke(InvokeRequest {
                    spec: bad_spec,
                    ..Default::default()
                })
                .await
                .err()
                .expect(bad);
            assert_eq!(inv_err.kind, crate::error::ErrorKind::InvalidArgument);
        }

        runtime.shutdown().await;
    }

    #[test]
    fn cancelled_timers_leave_the_heap_without_firing() {
        let timers = Timers::new();
        timers.schedule(10, TimerKey::Dispatch);
        let dead: Vec<u64> = (0..TIMER_COMPACT_MIN + 2)
            .map(|_| timers.schedule(5, TimerKey::Dispatch))
            .collect();
        timers.cancel(&dead);
        timers.compact();
        {
            let inner = timers.lock();
            assert_eq!(inner.heap.len(), 1);
            assert_eq!(inner.keys.len(), 1);
            assert_eq!(inner.dead, 0);
        }
        // Cancelling again is harmless, and a cancelled entry still in the
        // heap is skipped when its time comes.
        let late = timers.schedule(7, TimerKey::Dispatch);
        timers.cancel(&[late, dead[0]]);
        assert_eq!(timers.lock().dead, 1);
        let due = timers.pop_due(10);
        assert!(matches!(due.as_slice(), [TimerKey::Dispatch]), "{due:?}");
        let inner = timers.lock();
        assert!(inner.heap.is_empty() && inner.keys.is_empty() && inner.dead == 0);
    }

    #[tokio::test]
    async fn standby_gate_takeover_fencing_and_graceful_relinquish() {
        use crate::journal::{BoxFuture, CommitOutcome, JournalOp};
        use std::sync::atomic::AtomicUsize;

        struct MockLeasedBackend {
            allow_acquire: AtomicBool,
            term: AtomicU64,
            lost_tx: watch::Sender<bool>,
            relinquished: Arc<AtomicUsize>,
            fence_next: AtomicBool,
        }

        impl JournalBackend for MockLeasedBackend {
            fn try_acquire_leadership(&self) -> BoxFuture<'_, anyhow::Result<Option<Leadership>>> {
                if !self.allow_acquire.load(Ordering::Acquire) {
                    return Box::pin(async { Ok(None) });
                }
                let term = self.term.fetch_add(1, Ordering::AcqRel) + 1;
                let lost_rx = self.lost_tx.subscribe();
                let rel = Arc::clone(&self.relinquished);
                let mut spec = JobSpec::default();
                spec.demand.interface = "demo.v1".into();
                spec.policy.durability = Some(Durability::Durable);
                let recovered = StoredJob {
                    job_id: identity::encode_scoped_id(DEFAULT_NAMESPACE, "recovered-1"),
                    state: JobState::Queued,
                    spec,
                    spec_hash: "h1".into(),
                    attempt_count: 0,
                    max_attempts: 3,
                    created_at_ms: 100,
                    updated_at_ms: 100,
                    error: None,
                    outputs: Vec::new(),
                    last_attempt_id: None,
                    last_worker_id: None,
                    failed_workers: Default::default(),
                };
                Box::pin(async move {
                    Ok(Some(Leadership {
                        term,
                        recovery: Recovery {
                            generation: term,
                            active: vec![recovered],
                            terminal: Vec::new(),
                            workers: Vec::new(),
                            live_settings_json: None,
                        },
                        lease: LeaseHandle::new(lost_rx, move || {
                            Box::pin(async move {
                                rel.fetch_add(1, Ordering::SeqCst);
                            })
                        }),
                    }))
                })
            }

            fn standby_poll_interval(&self) -> Duration {
                Duration::from_millis(15)
            }

            fn enqueue(
                &self,
                _term: u64,
                _op: JournalOp,
            ) -> Result<oneshot::Receiver<CommitOutcome>, RuntimeError> {
                let (tx, rx) = oneshot::channel();
                if self.fence_next.load(Ordering::Acquire) {
                    let _ = tx.send(CommitOutcome::Fenced("mock lease stolen".into()));
                } else {
                    let _ = tx.send(CommitOutcome::Committed);
                }
                Ok(rx)
            }
        }

        let (lost_tx, _) = watch::channel(false);
        let relinquished = Arc::new(AtomicUsize::new(0));
        let mock = Arc::new(MockLeasedBackend {
            allow_acquire: AtomicBool::new(false),
            term: AtomicU64::new(41),
            lost_tx: lost_tx.clone(),
            relinquished: Arc::clone(&relinquished),
            fence_next: AtomicBool::new(false),
        });

        // 1. Starts on standby: live=true, ready=false, RPCs fail with Unavailable.
        let runtime = Runtime::start_with_backend(
            RuntimeConfig::default(),
            Some(Arc::clone(&mock) as Arc<dyn JournalBackend>),
        )
        .await
        .unwrap();
        assert!(!runtime.is_leader_active());
        assert!(runtime.health().live);
        assert!(!runtime.health().ready);
        assert_eq!(
            runtime
                .list_jobs(JobFilter::default())
                .await
                .unwrap_err()
                .kind,
            crate::error::ErrorKind::PersistenceUnavailable
        );
        assert_eq!(
            runtime
                .open_session(anyserve_proto::v2::Hello {
                    interfaces: vec!["demo.v1".into()],
                    ..Default::default()
                })
                .err()
                .unwrap()
                .kind,
            crate::error::ErrorKind::PersistenceUnavailable
        );

        // 2. Grant leadership -> standby takes over, recovers queued job, flips ready=true.
        let mut leader_sub = runtime.subscribe_leadership();
        mock.allow_acquire.store(true, Ordering::Release);
        while !*leader_sub.borrow() {
            leader_sub.changed().await.unwrap();
        }
        assert!(runtime.is_leader_active());
        assert_eq!(runtime.generation(), 42);
        assert!(runtime.health().ready);
        let view = runtime.get_job("recovered-1", false).await.unwrap();
        assert_eq!(view.state, JobState::Queued);

        // 3. Graceful shutdown invokes relinquish() cleanly.
        runtime.shutdown().await;
        assert_eq!(relinquished.load(Ordering::SeqCst), 1);

        // 4. Fenced write or lease expiry triggers wait_for_lease_loss() immediately.
        let runtime2 = Runtime::start_with_backend(
            RuntimeConfig::default(),
            Some(Arc::clone(&mock) as Arc<dyn JournalBackend>),
        )
        .await
        .unwrap();
        assert_eq!(runtime2.generation(), 43);
        mock.fence_next.store(true, Ordering::Release);
        let mut spec = JobSpec::default();
        spec.demand.interface = "demo.v1".into();
        let err = runtime2
            .submit(SubmitRequest {
                spec,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.kind, crate::error::ErrorKind::PersistenceUnavailable);
        tokio::time::timeout(Duration::from_secs(2), runtime2.wait_for_lease_loss())
            .await
            .expect("fenced write must trigger lease loss notification");
        assert!(!runtime2.health().live);
        assert!(!runtime2.health().ready);
    }

    #[tokio::test]
    async fn local_monotonic_lease_deadline_fences_ephemeral_and_aborts_streams() {
        use crate::journal::{BoxFuture, CommitOutcome, JournalOp, LeaseDeadline};
        use futures::StreamExt;
        use std::time::Instant;

        struct ExpiringDeadlineBackend {
            ttl: Duration,
            _lost_keepalive: Mutex<Option<watch::Sender<bool>>>,
        }

        impl JournalBackend for ExpiringDeadlineBackend {
            fn try_acquire_leadership(&self) -> BoxFuture<'_, anyhow::Result<Option<Leadership>>> {
                let ttl = self.ttl;
                Box::pin(async move {
                    let (lost_tx, lost_rx) = watch::channel(false);
                    *self._lost_keepalive.lock() = Some(lost_tx);
                    let (stop_tx, _stop_rx) = watch::channel(false);
                    let deadline = Arc::new(LeaseDeadline::new(Instant::now() + ttl));
                    Ok(Some(Leadership {
                        term: 1,
                        recovery: Recovery {
                            generation: 1,
                            active: Vec::new(),
                            terminal: Vec::new(),
                            workers: Vec::new(),
                            live_settings_json: None,
                        },
                        lease: LeaseHandle::with_deadline(lost_rx, deadline, stop_tx, || {
                            Box::pin(async {})
                        }),
                    }))
                })
            }

            fn enqueue(
                &self,
                _term: u64,
                _op: JournalOp,
            ) -> Result<oneshot::Receiver<CommitOutcome>, RuntimeError> {
                let (tx, rx) = oneshot::channel();
                let _ = tx.send(CommitOutcome::Committed);
                Ok(rx)
            }
        }

        let backend = Arc::new(ExpiringDeadlineBackend {
            ttl: Duration::from_millis(80),
            _lost_keepalive: Mutex::new(None),
        });
        let runtime = Runtime::start_with_backend(
            RuntimeConfig::default(),
            Some(backend as Arc<dyn JournalBackend>),
        )
        .await
        .unwrap();

        // While within the local monotonic lease deadline, ephemeral jobs and watch succeed.
        let mut spec = JobSpec::default();
        spec.demand.interface = "demo.ephemeral.v1".into();
        spec.policy.durability = Some(Durability::Ephemeral);
        let accepted = runtime
            .submit(SubmitRequest {
                spec: spec.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        let mut watch_stream = runtime.watch(&accepted.job.job_id, 0).unwrap();
        let first_event = watch_stream.next().await.unwrap().unwrap();
        assert!(matches!(first_event.kind, EventKind::Accepted));

        // Sleep past the local monotonic deadline WITHOUT any async lost_tx signal.
        tokio::time::sleep(Duration::from_millis(120)).await;

        // Even ephemeral submission is synchronously fenced by the monotonic deadline!
        let err = runtime
            .submit(SubmitRequest {
                spec,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.kind, crate::error::ErrorKind::PersistenceUnavailable);
        assert!(!runtime.health().live);
        assert!(!runtime.health().ready);

        // The already-open Watch stream must terminate immediately with Unavailable instead of hanging!
        let next_watch = tokio::time::timeout(Duration::from_secs(1), watch_stream.next())
            .await
            .expect("watch stream must wake immediately on lease loss")
            .expect("watch stream must yield error");
        assert_eq!(
            next_watch.unwrap_err().kind,
            crate::error::ErrorKind::PersistenceUnavailable
        );
    }
}
