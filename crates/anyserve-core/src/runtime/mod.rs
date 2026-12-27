//! Execution runtime: one in-memory state machine for ephemeral and durable jobs,
//! worker sessions, and attempt streams backed by SQLite, PostgreSQL, or Cloudflare.

pub mod api;
pub(crate) mod events;
pub(crate) mod identity;
mod index;
pub(crate) mod machine;
mod query;
pub(crate) mod state;
pub(crate) mod worker;

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use ahash::{AHashMap, AHashSet};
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
use self::events::{
    ByteBudget, EntryQueue, InputLog, JobLog, LogEntry, LogReadError, LogSubscription, Permit,
};
use self::machine::{LeaseEnd, ms};
use self::state::{JobInit, Phase, State, TerminalPlan};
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
const TIMER_COMPACT_MIN: usize = 1_024;

#[derive(Clone, Debug)]
pub(crate) enum JournalStatus {
    Disabled,
    Healthy,
    Degraded(String),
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

#[derive(Default)]
struct TimerHeap {
    heap: BinaryHeap<Reverse<(u64, u64)>>,
    keys: AHashMap<u64, (u64, TimerKey)>,
    dead: usize,
    applied_seq: u64,
    pending_batches: BTreeMap<u64, state::OneOrMany<state::TimerOp>>,
}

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

    pub(crate) fn alloc_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn schedule(&self, at_ms: u64, key: TimerKey) -> u64 {
        let id = self.alloc_id();
        let mut inner = self.inner.lock();
        let earliest = inner.heap.peek().map(|Reverse((at, _))| *at);
        inner.heap.push(Reverse((at_ms, id)));
        inner.keys.insert(id, (at_ms, key));
        drop(inner);
        if earliest.is_none_or(|e| at_ms < e) {
            self.notify.notify_one();
        }
        id
    }

    fn apply_ops_locked(inner: &mut TimerHeap, ops: state::OneOrMany<state::TimerOp>) {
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

    pub(crate) fn apply_batch(&self, seq: u64, ops: state::OneOrMany<state::TimerOp>) {
        let should_notify = {
            let mut inner = self.inner.lock();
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
            inner
                .heap
                .peek()
                .map(|Reverse((at, _))| *at)
                .is_some_and(|at| prev_earliest.is_none_or(|p| at < p))
        };
        if should_notify {
            self.notify.notify_one();
        }
    }

    fn pop_due(&self, now: u64) -> Vec<TimerKey> {
        let mut inner = self.inner.lock();
        let mut due = Vec::new();
        while let Some(Reverse((at, id))) = inner.heap.peek().copied() {
            if at > now {
                break;
            }
            inner.heap.pop();
            match inner.keys.remove(&id) {
                Some((_, key)) => due.push(key),
                None => inner.dead = inner.dead.saturating_sub(1),
            }
        }
        due
    }

    fn compact_and_next_due(&self) -> Option<u64> {
        let (next, old_heap) = {
            let mut inner = self.inner.lock();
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
                let rebuilt: Vec<_> = inner
                    .keys
                    .iter()
                    .map(|(&id, &(at, _))| Reverse((at, id)))
                    .collect();
                Some(std::mem::replace(
                    &mut inner.heap,
                    BinaryHeap::from(rebuilt),
                ))
            };
            (inner.heap.peek().map(|Reverse((at, _))| *at), old)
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

const STATE_STANDBY: u8 = 0;
const STATE_ACTIVE: u8 = 1;
const STATE_ACTIVE_LEASED: u8 = 2;
const STATE_LOST: u8 = 3;

pub(crate) struct LeadershipGate {
    state: AtomicU8,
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
                state: AtomicU8::new(if initially_active {
                    STATE_ACTIVE
                } else {
                    STATE_STANDBY
                }),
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
        self.state.load(Ordering::Acquire) == STATE_LOST
    }

    fn is_stopped_or_lost(&self) -> bool {
        *self.stop_tx.borrow() || self.is_lease_lost()
    }

    pub(crate) fn check(&self) -> LeaseStatus {
        match self.state.load(Ordering::Acquire) {
            STATE_ACTIVE => LeaseStatus::Active,
            STATE_ACTIVE_LEASED => {
                if self
                    .lease_deadline
                    .load()
                    .as_ref()
                    .is_some_and(|d| d.is_expired())
                {
                    LeaseStatus::Expired
                } else {
                    LeaseStatus::Active
                }
            }
            STATE_STANDBY => LeaseStatus::Standby,
            _ => LeaseStatus::Lost,
        }
    }

    fn activate(&self, lease: LeaseHandle, deadline: Option<Arc<LeaseDeadline>>) {
        *self.lease_handle.lock() = Some(lease);
        let next = if deadline.is_some() {
            STATE_ACTIVE_LEASED
        } else {
            STATE_ACTIVE
        };
        self.lease_deadline.store(deadline);
        self.state.store(next, Ordering::Release);
        self.leadership_tx.send_replace(true);
    }

    fn try_begin_lease_loss(&self) -> bool {
        if self.state.swap(STATE_LOST, Ordering::AcqRel) == STATE_LOST {
            return false;
        }
        self.lease_deadline.store(None);
        self.leadership_tx.send_replace(false);
        self.stop_tx.send_replace(true);
        true
    }

    fn deactivate_for_shutdown(&self) {
        let _ = self
            .state
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                (cur != STATE_LOST && cur != STATE_STANDBY).then_some(STATE_STANDBY)
            });
        self.lease_deadline.store(None);
    }

    async fn wait_for_lease_loss(&self) {
        if self.is_lease_lost() {
            return;
        }
        let mut rx = self.lease_lost_tx.subscribe();
        while !*rx.borrow() && !self.is_lease_lost() {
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
    pub(crate) event_budget: Arc<ByteBudget>,
    pub(crate) input_budget: Arc<ByteBudget>,
    pub(crate) result_budget: Arc<ByteBudget>,
    pub(crate) me: Weak<Inner>,
}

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
            return;
        }
        let state::Released {
            jobs,
            events,
            payloads,
            outputs,
            index_trees,
            timer_ops,
            sends,
            wakers,
            consumed_notifies,
        } = std::mem::take(&mut st.released);
        let timer_batch = (!timer_ops.is_empty()).then(|| {
            st.timer_batch_seq += 1;
            (st.timer_batch_seq, timer_ops)
        });
        drop(st);
        if let Some((seq, ops)) = timer_batch {
            self.inner.timers.apply_batch(seq, ops);
        }
        if !sends.is_empty() {
            self.inner.flush_deferred_sends(sends);
        }
        for waker_set in wakers {
            waker_set.wake();
        }
        for log in consumed_notifies {
            log.notify_consumed();
        }
        drop((jobs, events, payloads, outputs, index_trees));
    }
}

fn relinquish_async(lease: LeaseHandle) {
    tokio::spawn(async move {
        lease.relinquish().await;
    });
}

impl Inner {
    pub(crate) fn postgres_config(&self) -> Option<&api::PostgresConfig> {
        self.config.journal.as_ref()?.postgres.as_ref()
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
        ops: &mut state::OneOrMany<state::TimerOp>,
        at_ms: u64,
        key: TimerKey,
    ) -> u64 {
        let id = self.timers.alloc_id();
        ops.push(state::TimerOp::Schedule { id, at_ms, key });
        id
    }

    pub(crate) fn cancel_timers_into(ops: &mut state::OneOrMany<state::TimerOp>, ids: &[u64]) {
        for &id in ids {
            ops.push(state::TimerOp::Cancel(id));
        }
    }

    pub(crate) fn schedule_timer_locked(&self, st: &mut State, at_ms: u64, key: TimerKey) -> u64 {
        self.schedule_timer_into(&mut st.released.timer_ops, at_ms, key)
    }

    pub(crate) fn cancel_timers_locked(&self, st: &mut State, ids: &[u64]) {
        Self::cancel_timers_into(&mut st.released.timer_ops, ids);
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
                if st
                    .jobs
                    .get(&job_id)
                    .is_some_and(|j| matches!(j.phase, Phase::Queued) && j.queued_since_ms == since)
                {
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
                if st.jobs.get(&job_id).is_some_and(|j| {
                    matches!(j.phase, Phase::Assigned | Phase::Running)
                        && j.attempt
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
            .and_then(|j| j.attempt.as_ref())
            .map(|a| Arc::clone(&a.lease_id));
        self.finish_job_locked(
            st,
            job_id,
            TerminalPlan {
                cancel_lease: lease.map(|l| (l, code.to_owned())),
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
        if st
            .sessions
            .get(session_id)
            .is_some_and(|s| s.tx.is_none() && s.connection == connection)
        {
            self.evict_session_locked(st, session_id, "worker session ended", now);
        }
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
                .filter(|(_, s)| s.token_exp.is_some_and(|exp| exp <= now_secs))
                .map(|(id, _)| Arc::clone(id))
                .collect();
            if !expired.is_empty() {
                for sid in expired {
                    self.revoke_session_locked(&mut st, &sid, now);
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
        let (Some(journal), Some(retention)) = (
            &self.journal,
            self.config.journal.as_ref().map(|c| c.retention),
        ) else {
            return;
        };
        if !self.has_valid_lease_now() {
            return;
        }
        let term = self.generation.load(Ordering::Acquire);
        match journal
            .purge(term, now_ms().saturating_sub(ms(retention)))
            .await
        {
            Ok(removed) if removed > 0 => tracing::info!(removed, "purged terminal journal jobs"),
            Ok(_) => {}
            Err(error) => tracing::warn!(%error, "journal purge failed"),
        }
    }

    pub(crate) fn activate_leadership(&self, leadership: Leadership) {
        if self.leadership.is_stopped_or_lost() {
            relinquish_async(leadership.lease);
            return;
        }
        let term = leadership.term;
        if let Some(json) = &leadership.recovery.live_settings_json {
            match serde_json::from_str::<LiveRuntimeSettings>(json)
                .map_err(|e| e.to_string())
                .and_then(|s| {
                    s.validate(self.config.max_attempts_limit)
                        .map(|()| s)
                        .map_err(|e| e.to_string())
                }) {
                Ok(settings) => self.live.store(Arc::new(settings)),
                Err(error) => {
                    tracing::warn!(%error, "ignoring invalid cluster_settings in journal")
                }
            }
        }
        self.generation.store(term, Ordering::Release);
        {
            let mut st = self.lock();
            if st.shutting_down {
                drop(st);
                relinquish_async(leadership.lease);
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
                relinquish_async(leadership.lease);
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
            self.leadership.stop_tx.subscribe(),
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
        self.set_journal_status(JournalStatus::Failed(reason.to_owned()));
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
        let (jobs, released) = (&mut st.jobs, &mut st.released);
        for job in jobs.values_mut() {
            let (wakers, notify_consumed) = job.log.abort_deferred(&reason_msg);
            released.push_wakers(wakers);
            if notify_consumed {
                released.consumed_notifies.push(Arc::clone(&job.log));
            }
            if let Some(input) = &job.input {
                input.abort();
            }
            for w in job.accept_waiters.drain(..).chain(job.waiters.drain(..)) {
                let _ = w.send(Err(err.clone()));
            }
            for w in job.finish_waiters.drain(..) {
                let _ = w.send(Err(err.clone()));
            }
        }
        self.leadership.lease_lost_tx.send_replace(true);
    }

    fn recover(&self, recovery: Recovery) -> Vec<crate::journal::JournalOp> {
        let mut st = self.lock();
        let now = now_ms();
        for stored in recovery.active {
            let job_id: Arc<str> = Arc::from(stored.job_id);
            let payload = stored
                .spec
                .inputs
                .iter()
                .map(api::Object::inline_len)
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
                stored.created_at_ms,
            );
            let job = st.jobs.get_mut(&job_id).expect("recovered job");
            job.log.mark_lost_before_base();
            job.attempt_count = stored.attempt_count;
            job.last_attempt_id = stored.last_attempt_id.map(Arc::<str>::from);
            job.last_worker_id = stored.last_worker_id.as_deref().map(Arc::<str>::from);
            job.failed_workers = stored.failed_workers;
            if stored.attempt_count > 0
                && let Some(wid) = stored.last_worker_id
            {
                job.failed_workers.insert(wid);
            }
            self.accepted_locked(&mut st, &job_id, now);
            let job = &st.jobs[&job_id];
            if job.attempt_count >= job.max_attempts {
                let msg = format!(
                    "{} attempts were started before the control plane restarted",
                    job.attempt_count
                );
                self.fail_job_locked(&mut st, &job_id, codes::ATTEMPTS_EXHAUSTED, &msg, now);
            }
        }
        let (retention, max_terminal) = {
            let live = self.live();
            (ms(live.terminal_retention), live.max_terminal_jobs)
        };
        let cutoff = now.saturating_sub(retention);
        if max_terminal > 0 && retention > 0 {
            for stored in recovery.terminal {
                if stored.state.is_terminal()
                    && stored.updated_at_ms >= cutoff
                    && !st.jobs.contains_key(stored.job_id.as_str())
                {
                    self.insert_recovered_terminal_locked(&mut st, stored);
                }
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
                    record.namespace = DEFAULT_NAMESPACE.to_owned();
                }
                let became_offline = record.offline_since_ms.is_none();
                if became_offline {
                    record.offline_since_ms = Some(now);
                    record.offline_reason = Some("control plane restarted".to_owned());
                    pending_worker_ops.push(crate::journal::JournalOp::WorkerUpsert(Box::new(
                        record.clone(),
                    )));
                }
                st.workers.insert(
                    (
                        Arc::from(record.namespace.as_str()),
                        Arc::from(record.worker_id.as_str()),
                    ),
                    record,
                );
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
        Ok(Some(leadership)) => match me.upgrade() {
            Some(inner) => {
                tracing::info!(term = leadership.term, "acquired control-plane leadership");
                inner.activate_leadership(leadership);
            }
            None => leadership.lease.relinquish().await,
        },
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
            res = lost.changed() => if res.is_err() {
                if !*stop.borrow() && let Some(inner) = me.upgrade() {
                    inner.mark_lease_lost("leadership renewal watcher terminated unexpectedly");
                }
                return;
            },
            res = stop.changed() => if res.is_err() || *stop.borrow() { return; },
        }
    }
}

async fn timer_loop(me: Weak<Inner>) {
    loop {
        let Some(inner) = me.upgrade() else { return };
        let due = inner.timers.pop_due(now_ms());
        inner.fire_due(due);
        let next = inner.timers.compact_and_next_due();
        let notify = Arc::clone(&inner.timers.notify);
        let wait = next
            .map_or(TIMER_MAX_SLEEP, |at| {
                Duration::from_millis(at.saturating_sub(now_ms()))
            })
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
        let Some(inner) = me.upgrade() else { return };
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

pub(crate) struct CancelOnDrop {
    me: Weak<Inner>,
    job_id: Arc<str>,
    log: Arc<JobLog>,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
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

#[derive(Clone)]
pub struct Runtime {
    pub(crate) inner: Arc<Inner>,
}

pub(crate) struct LogFollowStream {
    sub: LogSubscription,
    after: u64,
    track_consumed: bool,
    skip_gaps: bool,
    pending: EntryQueue,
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
        this.poll_next_entry(cx)
            .map(|opt| opt.map(|res| res.map(|e| e.into_execution_event(this.job_id()))))
    }
}

fn follow(sub: LogSubscription, after: u64, track_consumed: bool, skip_gaps: bool) -> EventStream {
    EventStream::live(LogFollowStream {
        sub,
        after,
        track_consumed,
        skip_gaps,
        pending: EntryQueue::new(),
        finished: false,
        done: false,
    })
}

fn view_from_stored(stored: StoredJob, include_outputs: bool) -> JobView {
    let (namespace, raw_id) = identity::decode_scoped_id(&stored.job_id);
    JobView {
        job_id: raw_id.to_owned(),
        namespace: namespace.to_owned(),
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
    validate_namespace(ns).map_err(|s| RuntimeError::invalid(s.message()))?;
    Ok(ns)
}

impl Runtime {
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
            Some(b) => b.try_acquire_leadership().await?,
            None => None,
        };
        let generation = match (&journal, &initial_leadership) {
            (_, Some(l)) => l.term,
            (Some(_), None) => 0,
            (None, None) => now_ms() / 1000,
        };
        let initially_active = journal.is_none() || initial_leadership.is_some();
        let status = if journal.is_some() {
            JournalStatus::Healthy
        } else {
            JournalStatus::Disabled
        };
        let (event_budget, input_budget, result_budget) = (
            config.max_event_bytes,
            config.max_pending_bytes,
            config.max_result_bytes,
        );
        let (leadership, stop_rx) = LeadershipGate::new(initially_active);
        let standby_backend = (!initially_active)
            .then(|| journal.as_ref().cloned())
            .flatten();
        let track_pending = config
            .tenant_quotas
            .prefix_overrides
            .iter()
            .any(|e| e.max_total_pending_jobs.is_some());
        let live_initial = LiveRuntimeSettings::from_config(&config);
        let inner = Arc::new_cyclic(|me| Inner {
            generation: AtomicU64::new(generation),
            leadership,
            purge_in_flight: AtomicBool::new(false),
            state: Mutex::new(State {
                generation,
                job_index: index::JobIndex::with_pending_namespace_tracking(track_pending),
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
        let mut st = self.inner.lock();
        let now = now_ms();
        self.inner.evict_terminal_locked(&mut st, now);
        self.inner
            .evict_excess_terminal_locked(&mut st, max_terminal);
        self.inner.dispatch_locked(&mut st, now);
        next
    }

    pub fn update_live_settings(
        &self,
        next: LiveRuntimeSettings,
    ) -> Result<LiveRuntimeSettings, RuntimeError> {
        next.validate(self.inner.config.max_attempts_limit)?;
        Ok(self.apply_live_settings(next))
    }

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
            .map(|s| {
                serde_json::to_string(s)
                    .map_err(|e| RuntimeError::invalid(format!("serialize runtime settings: {e}")))
            })
            .transpose()?;
        let term = self.inner.generation.load(Ordering::Acquire);
        let outcome = journal
            .save_cluster_settings_if_version(term, encoded.as_deref(), expected_version)
            .await
            .map_err(|e| RuntimeError::unavailable(format!("{e:#}")))?;
        match outcome {
            CommitOutcome::Committed => Ok(true),
            CommitOutcome::Fenced(r) => {
                self.inner.mark_lease_lost(&r);
                Err(RuntimeError::unavailable(r))
            }
            CommitOutcome::RolledBack(r) if r.contains("version conflict") => {
                Err(RuntimeError::conflict(r))
            }
            CommitOutcome::RolledBack(r) | CommitOutcome::Unknown(r) => {
                Err(RuntimeError::unavailable(r))
            }
        }
    }

    pub async fn persist_live_settings(
        &self,
        settings: &LiveRuntimeSettings,
    ) -> Result<bool, RuntimeError> {
        self.write_cluster_settings_if_version(Some(settings), None)
            .await
    }

    pub async fn persist_live_settings_if_version(
        &self,
        settings: &LiveRuntimeSettings,
        expected_version: Option<u64>,
    ) -> Result<bool, RuntimeError> {
        self.write_cluster_settings_if_version(Some(settings), expected_version)
            .await
    }

    pub async fn clear_persisted_live_settings(&self) -> Result<bool, RuntimeError> {
        self.write_cluster_settings_if_version(None, None).await
    }

    pub async fn clear_persisted_live_settings_if_version(
        &self,
        expected_version: Option<u64>,
    ) -> Result<bool, RuntimeError> {
        self.write_cluster_settings_if_version(None, expected_version)
            .await
    }

    pub async fn cluster_settings_version(&self) -> Result<Option<u64>, RuntimeError> {
        let Some(j) = &self.inner.journal else {
            return Ok(None);
        };
        j.cluster_settings_version()
            .await
            .map_err(|e| RuntimeError::unavailable(format!("read settings version: {e:#}")))
    }

    pub async fn refresh_persisted_live_settings(&self) -> Result<bool, RuntimeError> {
        let Some(j) = &self.inner.journal else {
            return Ok(false);
        };
        let Some(encoded) = j
            .load_cluster_settings()
            .await
            .map_err(|e| RuntimeError::unavailable(format!("read persisted settings: {e:#}")))?
        else {
            return Ok(false);
        };
        let settings: LiveRuntimeSettings = serde_json::from_str(&encoded)
            .map_err(|e| RuntimeError::unavailable(format!("decode persisted settings: {e}")))?;
        self.update_live_settings(settings)?;
        Ok(true)
    }

    pub async fn handoff_to(&self, target: &str) -> Result<(), RuntimeError> {
        self.ensure_active_leader()?;
        let journal =
            self.inner.journal.as_ref().ok_or_else(|| {
                RuntimeError::unavailable("shard handoff requires a durable journal")
            })?;
        let term = self.inner.generation.load(Ordering::Acquire);
        if !journal
            .handoff(term, target)
            .await
            .map_err(|e| RuntimeError::unavailable(format!("handoff shard: {e:#}")))?
        {
            return Err(RuntimeError::stale(
                "shard handoff was not accepted by the current lease",
            ));
        }
        self.inner.mark_lease_lost("shard handoff requested");
        self.shutdown().await;
        Ok(())
    }

    pub async fn leader_endpoint(&self) -> Option<String> {
        self.inner.journal.as_ref()?.leader_endpoint().await
    }

    pub fn subscribe_leadership(&self) -> watch::Receiver<bool> {
        self.inner.leadership.leadership_tx.subscribe()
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

    fn resolve_job_key<'a>(
        &self,
        namespace: &'a str,
        job_id: &str,
    ) -> Result<(&'a str, String), RuntimeError> {
        self.ensure_active_leader()?;
        let ns = check_namespace(namespace)?;
        Ok((ns, identity::encode_scoped_id(ns, job_id)))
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
        let ident = limits.max_identifier_bytes as usize;
        if spec.demand.affinity_key.len() > ident
            || spec.policy.fairness_key.len() > ident
            || spec.policy.concurrency_key.len() > ident
        {
            return Err(RuntimeError::invalid(format!(
                "routing keys must be at most {ident} bytes"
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
        if spec.demand.required_capacity.values().any(|v| *v < 0) {
            return Err(RuntimeError::invalid(
                "required capacity cannot be negative",
            ));
        }
        spec.policy.durability = Some(durability);
        spec.policy.priority = spec
            .policy
            .priority
            .min(self.inner.config.priority_levels.saturating_sub(1));
        let max_attempts = spec
            .policy
            .max_attempts
            .filter(|&a| a > 0)
            .unwrap_or(self.inner.live().default_max_attempts)
            .clamp(1, self.inner.config.max_attempts_limit.max(1));
        Ok((spec, max_attempts))
    }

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
                    let spec = spec.take().expect("inserted once");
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
            match next {
                Next::Done(outcome) => return Ok(*outcome),
                Next::ColdCheck => {
                    let stored = self
                        .inner
                        .journal
                        .as_ref()
                        .expect("journal")
                        .spec_hash(&scoped_id)
                        .await
                        .map_err(|e| RuntimeError::unavailable(format!("read journal: {e:#}")))?;
                    if let Some(existing) = stored {
                        conflict(&existing)?;
                        return Ok(SubmitOutcome {
                            job: self.get_job_in(namespace, &raw_id, false).await?,
                            created: false,
                        });
                    }
                    cold_checked = true;
                }
                Next::Wait(rx, created) => {
                    let job = rx
                        .await
                        .map_err(|_| RuntimeError::unavailable("runtime stopped"))??;
                    return Ok(SubmitOutcome { job, created });
                }
            }
        }
    }

    pub async fn invoke(&self, request: InvokeRequest) -> Result<Execution, RuntimeError> {
        self.ensure_active_leader()?;
        let namespace = check_namespace(request.namespace.as_deref().unwrap_or_default())?;
        let (spec, max_attempts) = self.normalize(request.spec, Durability::Ephemeral)?;
        let (meta, payload) = state::JobMeta::split_spec(spec);
        let payload_bytes = payload.as_ref().map_or(0, |p| p.payload_bytes());
        let assign_inline_bytes = payload.as_ref().map_or(0, |p| p.assign_inline_bytes());
        let id_now = now_ms();
        let raw_id = machine::new_id_arc_at(id_now);
        let scoped_id = identity::encode_scoped_arc(namespace, &raw_id);
        let attempt_id = machine::new_id_arc_at(id_now);
        let lease_id = machine::new_lease_id_at(&self.inner, id_now);
        let limits = &self.inner.config.limits;
        let input = (request.input == InputMode::Streaming).then(|| {
            Arc::new(InputLog::new(
                limits.max_inline_total_bytes.saturating_sub(payload_bytes),
                Arc::clone(&self.inner.input_budget),
            ))
        });
        let prealloc_log = Arc::new(JobLog::new_prealloc(
            Arc::clone(&raw_id),
            self.inner.generation.load(Ordering::Acquire) << 32,
            self.inner.config.event_log_max_events,
            self.inner.config.event_log_max_bytes,
            Arc::clone(&self.inner.event_budget),
        ));
        let prealloc_stream = Arc::new(state::AttemptStream::new(
            Arc::clone(&scoped_id),
            Arc::clone(&attempt_id),
            true,
            None,
        ));
        let (log, sub) = {
            let mut st = self.inner.lock();
            let now = now_ms();
            let input_permit = self
                .inner
                .admit_meta(&st, namespace, &meta, payload_bytes)?;
            let (mut meta_slot, mut payload_slot, mut permit_slot, mut log_slot) =
                (Some(meta), payload, Some(input_permit), Some(prealloc_log));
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
                        JobInit {
                            id: Arc::clone(&scoped_id),
                            raw_id: Arc::clone(&raw_id),
                            namespace: state::namespace_cow(namespace),
                            meta: meta_slot.expect("meta"),
                            payload: payload_slot,
                            durability: Durability::Ephemeral,
                            spec_hash: String::new(),
                            max_attempts,
                            phase: Phase::Accepting,
                            created_at_ms: now,
                            updated_at_ms: now,
                            log: log_slot.expect("log"),
                        },
                        input.clone(),
                        permit_slot.expect("permit"),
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

    pub fn watch_in(
        &self,
        namespace: &str,
        job_id: &str,
        after_sequence: u64,
    ) -> Result<EventStream, RuntimeError> {
        let (ns, scoped_id) = self.resolve_job_key(namespace, job_id)?;
        let st = self.inner.lock();
        if let Some(job) = st.jobs.get(scoped_id.as_str()) {
            job.ensure_accessible()?;
            if !job.cold_terminal {
                return Ok(follow(job.log.subscribe(), after_sequence, false, false));
            }
        }
        if self.inner.journal.is_none() {
            return Err(RuntimeError::not_found("job", job_id));
        }
        drop(st);
        let (runtime, ns, raw) = (self.clone(), ns.to_owned(), job_id.to_owned());
        Ok(EventStream::cold(async_stream::stream! {
            match runtime.get_job_in(&ns, &raw, true).await {
                Err(err) => yield Err(err),
                Ok(job) if !job.state.is_terminal() => yield Err(RuntimeError::unavailable(
                    "job is active but its event log is not retained",
                )),
                Ok(job) => match runtime.replayed_events(&job, after_sequence) {
                    Ok(events) => for event in events { yield Ok(event); },
                    Err(err) => yield Err(err),
                },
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

    pub async fn events_in(
        &self,
        namespace: &str,
        job_id: &str,
        after_sequence: u64,
    ) -> Result<(Vec<ExecutionEvent>, bool), RuntimeError> {
        let (ns, scoped_id) = self.resolve_job_key(namespace, job_id)?;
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

    pub fn spec(&self, job_id: &str) -> Result<Arc<JobSpec>, RuntimeError> {
        self.spec_in(DEFAULT_NAMESPACE, job_id)
    }

    pub fn spec_in(&self, namespace: &str, job_id: &str) -> Result<Arc<JobSpec>, RuntimeError> {
        let ns = check_namespace(namespace)?;
        let scoped_id = identity::encode_scoped_id(ns, job_id);
        let st = self.inner.lock();
        st.jobs
            .get(scoped_id.as_str())
            .map(|j| Arc::new(j.to_spec()))
            .ok_or_else(|| RuntimeError::not_found("job", job_id))
    }

    fn replayed_events(
        &self,
        job: &JobView,
        after_sequence: u64,
    ) -> Result<Vec<ExecutionEvent>, RuntimeError> {
        let base = self.generation() << 32;
        let (accepted_seq, finished_seq) = (base + 1, base + 0xFFFF_FFFF);
        if after_sequence > 0 && (after_sequence < base || after_sequence > finished_seq) {
            return Err(RuntimeError::cursor_expired(accepted_seq));
        }
        let mut out = Vec::with_capacity(2);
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
        let (_, scoped_id) = self.resolve_job_key(namespace, job_id)?;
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
            Err(err) => Err(err
                .downcast_ref::<RuntimeError>()
                .cloned()
                .unwrap_or_else(|| RuntimeError::unavailable(format!("read journal: {err:#}")))),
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
                            Arc::new(job.to_spec()),
                            Arc::clone(&job.log),
                        )
                    })
                }
                None => None,
            }
        };
        Ok(retained.map(|(job, spec, log)| JobInspection {
            job,
            spec: Some(spec),
            events: log.inspect_events(),
        }))
    }

    pub async fn inspect_job(&self, job_id: &str) -> Result<JobInspection, RuntimeError> {
        self.inspect_job_in(DEFAULT_NAMESPACE, job_id).await
    }

    pub async fn inspect_job_in(
        &self,
        namespace: &str,
        job_id: &str,
    ) -> Result<JobInspection, RuntimeError> {
        let (ns, scoped_id) = self.resolve_job_key(namespace, job_id)?;
        loop {
            if let Some(retained) = self.inspect_retained_job(&scoped_id)? {
                return Ok(retained);
            }
            let job = self.get_job_in(ns, job_id, true).await?;
            if !job.state.is_terminal() {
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

    pub async fn inspect_job_preview(&self, job_id: &str) -> Result<JobPreview, RuntimeError> {
        self.inspect_job_preview_in(DEFAULT_NAMESPACE, job_id).await
    }

    pub async fn inspect_job_preview_in(
        &self,
        namespace: &str,
        job_id: &str,
    ) -> Result<JobPreview, RuntimeError> {
        let (_, scoped_id) = self.resolve_job_key(namespace, job_id)?;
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
                .map_err(|e| RuntimeError::unavailable(format!("read journal preview: {e:#}")))?
                .ok_or_else(|| RuntimeError::not_found("job", job_id))?;
            if !stored.state.is_terminal() {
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

    pub async fn cancel(&self, job_id: &str, reason: String) -> Result<JobView, RuntimeError> {
        self.cancel_in(DEFAULT_NAMESPACE, job_id, reason).await
    }

    pub async fn cancel_in(
        &self,
        namespace: &str,
        job_id: &str,
        reason: String,
    ) -> Result<JobView, RuntimeError> {
        let (ns, scoped_id) = self.resolve_job_key(namespace, job_id)?;
        let receiver = {
            let mut st = self.inner.lock();
            if let Some(job) = st.jobs.get_mut(scoped_id.as_str()) {
                job.ensure_accessible()?;
                let (tx, rx) = oneshot::channel();
                if job.is_terminal() {
                    let _ = tx.send(Ok(job.view(false)));
                } else {
                    let reason = if reason.trim().is_empty() {
                        "cancelled".to_string()
                    } else {
                        api::truncate_utf8(reason, api::MAX_ERROR_MESSAGE_BYTES)
                    };
                    job.cancel_requested.get_or_insert(reason);
                    job.waiters.push(tx);
                    self.inner.cancel_locked(&mut st, &scoped_id, now_ms());
                }
                Some(rx)
            } else {
                None
            }
        };
        match receiver {
            None => self.get_job_in(ns, job_id, false).await,
            Some(rx) => rx
                .await
                .map_err(|_| RuntimeError::unavailable("runtime stopped"))?,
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
        let mut live_keys: AHashSet<(&str, &str)> = AHashSet::with_capacity(st.sessions.len());
        let mut workers: Vec<WorkerView> = st
            .sessions
            .values()
            .map(|s| {
                live_keys.insert((s.namespace(), s.worker_id()));
                s.worker_view(st.workers.get(&s.worker_key).map(|r| r.first_seen_ms))
            })
            .collect();
        for ((ns, wid), record) in &st.workers {
            if record.offline_since_ms.is_some()
                && !live_keys.contains(&(ns.as_ref(), wid.as_ref()))
            {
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
        if let Some(s) = st
            .sessions
            .values()
            .filter(|s| s.namespace() == namespace && s.worker_id() == worker_id)
            .min_by(|a, b| a.id.cmp(&b.id))
        {
            return Some(s.worker_view(st.workers.get(&s.worker_key).map(|r| r.first_seen_ms)));
        }
        st.workers
            .get(&(Arc::from(namespace), Arc::from(worker_id)))
            .filter(|r| r.offline_since_ms.is_some())
            .map(state::offline_worker_view)
    }

    pub async fn forget_worker(
        &self,
        scope_namespace: Option<&str>,
        namespace: &str,
        worker_id: &str,
    ) -> Result<(), RuntimeError> {
        self.ensure_active_leader()?;
        if scope_namespace.is_some_and(|allowed| allowed != namespace) {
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
            match rx
                .await
                .unwrap_or_else(|_| CommitOutcome::Unknown("journal writer stopped".into()))
            {
                CommitOutcome::Committed => {}
                CommitOutcome::Fenced(r) => {
                    self.inner.mark_lease_lost(&r);
                    return Err(RuntimeError::unavailable(r));
                }
                CommitOutcome::RolledBack(r) | CommitOutcome::Unknown(r) => {
                    return Err(RuntimeError::unavailable(r));
                }
            }
        }
        let mut st = self.inner.lock();
        if !st.has_live_session(namespace, worker_id) {
            st.workers.remove(&key);
        }
        Ok(())
    }

    pub fn disconnect_revoked_and_expired_sessions(&self, auth: &crate::auth::AuthPolicy) -> usize {
        let now = now_ms();
        let now_secs = now / 1000;
        let mut st = self.inner.lock();
        let victims: Vec<Arc<str>> = st
            .sessions
            .iter()
            .filter(|(_, s)| {
                s.token_jti
                    .as_deref()
                    .is_some_and(|jti| auth.is_jti_revoked(jti))
                    || s.token_exp.is_some_and(|exp| exp <= now_secs)
            })
            .map(|(id, _)| Arc::clone(id))
            .collect();
        let count = victims.len();
        for sid in victims {
            self.inner.revoke_session_locked(&mut st, &sid, now);
        }
        if count > 0 {
            self.inner.dispatch_locked(&mut st, now);
        }
        count
    }

    fn health_locked(&self, st: &State, journal: api::JournalHealth) -> Health {
        let status = self.inner.leadership.check();
        let live = !matches!(status, LeaseStatus::Lost | LeaseStatus::Expired);
        Health {
            live,
            ready: live
                && status == LeaseStatus::Active
                && !st.shutting_down
                && matches!(
                    journal,
                    api::JournalHealth::Disabled | api::JournalHealth::Healthy
                ),
            journal,
        }
    }

    pub fn health(&self) -> Health {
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
            journal: self.inner.journal.as_ref().map(|j| j.stats()),
            ..stats
        }
    }

    pub fn snapshot(&self) -> RuntimeSnapshot {
        let journal = self.inner.journal_health();
        let now = now_ms();
        let mut st = self.inner.lock();
        let health = self.health_locked(&st, journal);
        let (mut stats, workers) = self.stats_locked(&mut st, now, None);
        drop(st);
        stats.journal = self.inner.journal.as_ref().map(|j| j.stats());
        RuntimeSnapshot {
            health,
            stats,
            workers,
        }
    }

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
                let (c, ifaces) = st.job_index.namespace_snapshot(ns, now);
                (c, ifaces, c[2] + c[3] + c[4])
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
        let mut live_keys: AHashSet<(&str, &str)> = AHashSet::with_capacity(st.sessions.len());
        let mut workers = WorkerStats::default();
        for s in st.sessions.values() {
            live_keys.insert((s.namespace(), s.worker_id()));
            if namespace_filter.is_some_and(|ns| s.namespace() != ns) {
                continue;
            }
            sessions_count += 1;
            let free = s.free_slots() as u64;
            workers.total += 1;
            workers.active_leases += s.active.len() as u64;
            workers.last_seen_at_ms = Some(
                workers
                    .last_seen_at_ms
                    .map_or(s.last_seen_ms, |m| m.max(s.last_seen_ms)),
            );
            if s.draining {
                workers.draining += 1;
            } else if s.tx.is_some() {
                workers.healthy += 1;
                for (name, value) in &s.total_capacity {
                    let e = workers.total_capacity.entry(name.clone()).or_insert(0);
                    *e = e.saturating_add(*value);
                }
            }
            if s.interfaces.len() > 1 && !s.active.is_empty() {
                session_lease_ifaces.clear();
                for lease_id in &s.active {
                    if let Some(iface) = st
                        .leases
                        .get(lease_id)
                        .and_then(|l| st.jobs.get(&l.job_id))
                        .map(|j| j.meta.demand.interface.as_str())
                    {
                        *session_lease_ifaces.entry(iface).or_insert(0) += 1;
                    }
                }
            }
            for interface in &s.interfaces {
                let entry = interfaces.entry(interface.clone()).or_default();
                entry.sessions += 1;
                entry.free_slots += free;
                entry.last_seen_at_ms = Some(
                    entry
                        .last_seen_at_ms
                        .map_or(s.last_seen_ms, |m| m.max(s.last_seen_ms)),
                );
                let active_leases = if s.active.is_empty() {
                    0
                } else if s.interfaces.len() == 1 {
                    s.active
                        .iter()
                        .filter(|lid| {
                            st.leases
                                .get(*lid)
                                .and_then(|l| st.jobs.get(&l.job_id))
                                .is_some_and(|j| j.meta.demand.interface == *interface)
                        })
                        .count()
                } else {
                    session_lease_ifaces
                        .get(interface.as_str())
                        .copied()
                        .unwrap_or(0)
                };
                let pe = pools_tmp
                    .entry((s.namespace(), interface.as_str(), s.pool.as_str()))
                    .or_default();
                pe.sessions += 1;
                pe.free_slots += free;
                pe.active_leases += active_leases;
            }
        }
        for ((ns, wid), record) in &st.workers {
            if record.offline_since_ms.is_none()
                || live_keys.contains(&(ns.as_ref(), wid.as_ref()))
                || namespace_filter.is_some_and(|f| ns.as_ref() != f)
            {
                continue;
            }
            workers.offline += 1;
            workers.last_seen_at_ms = Some(
                workers
                    .last_seen_at_ms
                    .map_or(record.last_seen_ms, |m| m.max(record.last_seen_ms)),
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
                    .and_then(|p| p.pool_tiers.first())
                    .map_or("", |t| t.pool.as_str());
                let entry = pools_tmp
                    .entry((namespace.as_str(), interface.as_str(), primary_pool))
                    .or_default();
                entry.desired_additional_slots =
                    queue.len().saturating_sub(entry.free_slots as usize);
            }
        }
        let pools: BTreeMap<_, _> = pools_tmp
            .into_iter()
            .map(|((ns, iface, pool), stats)| {
                ((ns.to_owned(), iface.to_owned(), pool.to_owned()), stats)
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

    pub fn begin_drain(&self) {
        self.inner.leadership.leadership_tx.send_replace(false);
        let mut st = self.inner.lock();
        if st.shutting_down {
            return;
        }
        st.shutting_down = true;
        let now = now_ms();
        let sessions: Vec<Arc<str>> = st.sessions.keys().cloned().collect();
        for sid in sessions {
            self.inner.send_locked(
                &mut st,
                &sid,
                anyserve_proto::v2::server_message::Msg::Drain(anyserve_proto::v2::Drain {}),
                now,
            );
        }
    }

    pub async fn shutdown(&self) {
        let already_lost = self.inner.leadership.is_lease_lost();
        self.inner.leadership.stop_tx.send_replace(true);
        self.begin_drain();
        self.inner.leadership.deactivate_for_shutdown();
        if let Some(journal) = &self.inner.journal {
            if already_lost {
                let _ = tokio::time::timeout(Duration::from_secs(2), journal.close()).await;
            } else {
                journal.close().await;
            }
        }
        let lease = self.inner.leadership.lease_handle.lock().take();
        if let Some(lease) = lease {
            if already_lost {
                drop(lease);
            } else {
                lease.relinquish().await;
            }
        }
        let mut st = self.inner.lock();
        for session in st.sessions.values_mut() {
            session.tx = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn validation_live_settings_and_uri_inputs() {
        let rt = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let mut spec = JobSpec::default();
        spec.demand.interface = "demo".into();
        spec.policy.durability = Some(Durability::Ephemeral);
        spec.inputs.push(api::Object::Uri {
            uri: String::new(),
            metadata: Default::default(),
        });
        assert!(
            rt.submit(SubmitRequest {
                spec: spec.clone(),
                ..Default::default()
            })
            .await
            .is_err()
        );

        let mut next = rt.live_settings();
        next.default_max_attempts = 5;
        assert_eq!(
            rt.update_live_settings(next).unwrap().default_max_attempts,
            5
        );
        assert_eq!(rt.reset_live_settings().default_max_attempts, 3);
        rt.shutdown().await;
    }
}
