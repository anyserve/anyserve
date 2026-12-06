//! SQLite journal for durable jobs.
//!
//! It records three commit boundaries — acceptance, attempt start and terminal
//! outcome — as a recovery snapshot per job, not as an event history. A single
//! writer task owns the write connection and groups queued operations into one
//! WAL transaction; callers never hold runtime locks while it waits on fsync.

mod preview;

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use bytes::Bytes;
use fs2::FileExt;
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteConnection, SqliteJournalMode, SqlitePool, SqlitePoolOptions,
    SqliteSynchronous,
};
use sqlx::{Connection, QueryBuilder, Row, Sqlite, Transaction};
use tokio::sync::{mpsc, oneshot, watch};

use crate::error::RuntimeError;
use crate::runtime::api::{
    Demand, ErrorInfo, ExecutionPolicy, JobSpec, JobState, JournalConfig, JournalStats, Metadata,
    Object, ObjectPreview, WorkerRecord,
};
use crate::runtime::events::{ByteBudget, Permit, budgeted_bytes};

pub(crate) type BoxFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
pub(crate) type StoredJobPreview = (StoredJob, Vec<ObjectPreview>);

type RelinquishFn = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send + Sync>;

static MONOTONIC_EPOCH: OnceLock<Instant> = OnceLock::new();

fn monotonic_nanos(at: Instant) -> u64 {
    let origin = *MONOTONIC_EPOCH.get_or_init(Instant::now);
    let nanos = at.saturating_duration_since(origin).as_nanos();
    u64::try_from(nanos).unwrap_or(u64::MAX).max(1)
}

#[cfg(target_os = "linux")]
pub(crate) fn lease_clock_nanos() -> u64 {
    let mut timespec = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // CLOCK_BOOTTIME includes time spent suspended, which is the clock domain
    // required for a local lease deadline backed by PostgreSQL wall time.
    let result = unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut timespec) };
    if result == 0 {
        let seconds = u64::try_from(timespec.tv_sec).unwrap_or(0);
        let nanos = u64::try_from(timespec.tv_nsec).unwrap_or(0);
        seconds.saturating_mul(1_000_000_000).saturating_add(nanos)
    } else {
        monotonic_nanos(Instant::now())
    }
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn lease_clock_nanos() -> u64 {
    monotonic_nanos(Instant::now())
}

fn deadline_nanos(valid_until: Instant) -> u64 {
    let remaining = valid_until.saturating_duration_since(Instant::now());
    lease_clock_nanos().saturating_add(u64::try_from(remaining.as_nanos()).unwrap_or(u64::MAX))
}

/// Clock-skew safety margin subtracted from local lease validity so a leader
/// self-fences before remote wall-clock expiry even under clock drift or pauses.
pub(crate) fn lease_safety_margin(lease_duration: Duration) -> Duration {
    let ms = (lease_duration.as_millis() as u64 / 10).clamp(50, 1_000);
    Duration::from_millis(ms).min(lease_duration / 2)
}

/// Lock-free shared monotonic lease deadline updated by lease-renewal loops
/// and checked synchronously on control-plane hot paths.
pub(crate) struct LeaseDeadline {
    until_ns: AtomicU64,
}

impl LeaseDeadline {
    pub(crate) fn new(valid_until: Instant) -> Self {
        Self {
            until_ns: AtomicU64::new(deadline_nanos(valid_until)),
        }
    }

    pub(crate) fn extend_from_nanos(&self, started_ns: u64, duration: Duration) {
        let duration_ns = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        self.until_ns
            .store(started_ns.saturating_add(duration_ns), Ordering::Release);
    }

    pub(crate) fn expire_now(&self) {
        self.until_ns.store(1, Ordering::Release);
    }

    pub(crate) fn is_expired(&self) -> bool {
        lease_clock_nanos() >= self.until_ns.load(Ordering::Acquire)
    }
}

/// Ownership handle for an active scheduler lease.
pub(crate) struct LeaseHandle {
    lost: watch::Receiver<bool>,
    deadline: Option<Arc<LeaseDeadline>>,
    stop_on_drop: Option<watch::Sender<bool>>,
    _keep_alive: Option<watch::Sender<bool>>,
    relinquish: Mutex<Option<RelinquishFn>>,
}

impl Drop for LeaseHandle {
    fn drop(&mut self) {
        if let Some(stop) = self.stop_on_drop.take() {
            stop.send_replace(true);
        }
    }
}

impl LeaseHandle {
    /// Never-expiring local lease (for single-process file-locked SQLite).
    pub(crate) fn always_held() -> Self {
        let (tx, rx) = watch::channel(false);
        Self {
            lost: rx,
            deadline: None,
            stop_on_drop: None,
            _keep_alive: Some(tx),
            relinquish: Mutex::new(None),
        }
    }

    #[cfg(test)]
    pub(crate) fn new(
        lost: watch::Receiver<bool>,
        relinquish: impl FnOnce() -> BoxFuture<'static, ()> + Send + Sync + 'static,
    ) -> Self {
        Self {
            lost,
            deadline: None,
            stop_on_drop: None,
            _keep_alive: None,
            relinquish: Mutex::new(Some(Box::new(relinquish))),
        }
    }

    pub(crate) fn with_deadline(
        lost: watch::Receiver<bool>,
        deadline: Arc<LeaseDeadline>,
        stop_on_drop: watch::Sender<bool>,
        relinquish: impl FnOnce() -> BoxFuture<'static, ()> + Send + Sync + 'static,
    ) -> Self {
        Self {
            lost,
            deadline: Some(deadline),
            stop_on_drop: Some(stop_on_drop),
            _keep_alive: None,
            relinquish: Mutex::new(Some(Box::new(relinquish))),
        }
    }

    pub(crate) fn lost(&self) -> watch::Receiver<bool> {
        self.lost.clone()
    }

    pub(crate) fn deadline(&self) -> Option<Arc<LeaseDeadline>> {
        self.deadline.clone()
    }

    pub(crate) fn is_lost_or_expired(&self) -> bool {
        *self.lost.borrow() || self.deadline.as_ref().is_some_and(|d| d.is_expired())
    }

    pub(crate) async fn relinquish(&self) {
        if let Some(deadline) = &self.deadline {
            deadline.expire_now();
        }
        let callback = self
            .relinquish
            .lock()
            .expect("lease relinquish poisoned")
            .take();
        if let Some(cb) = callback {
            cb().await;
        }
    }
}

pub(crate) enum RenewOutcome {
    Renewed,
    Lost,
    Retry(String),
}

struct ActiveTerm {
    term: u64,
    lost_tx: watch::Sender<bool>,
    #[cfg(test)]
    stop_renew_tx: watch::Sender<bool>,
}

/// Tracks the active leader term so fenced writes/purges notify only the
/// matching lease-loss watcher, and owns the shared lease-renewal loop.
pub(crate) struct ActiveTermSlot {
    inner: Mutex<Option<ActiveTerm>>,
    #[cfg(test)]
    pause_renewal: std::sync::atomic::AtomicBool,
}

impl ActiveTermSlot {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(None),
            #[cfg(test)]
            pause_renewal: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub(crate) fn signal_lost(&self, term: u64) {
        if let Some(active) = self
            .inner
            .lock()
            .expect("active term slot poisoned")
            .as_ref()
            && active.term == term
        {
            active.lost_tx.send_replace(true);
        }
    }

    #[cfg(test)]
    pub(crate) fn set_pause_renewal(&self, paused: bool) {
        self.pause_renewal.store(paused, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn stop_renewal(&self) {
        if let Some(active) = self
            .inner
            .lock()
            .expect("active term slot poisoned")
            .as_ref()
        {
            active.stop_renew_tx.send_replace(true);
        }
    }

    pub(crate) fn spawn_lease_renewal<R, Q>(
        self: &Arc<Self>,
        term: u64,
        lease_duration: Duration,
        started: Instant,
        mut renew: R,
        relinquish: Q,
    ) -> LeaseHandle
    where
        R: FnMut(Duration) -> BoxFuture<'static, RenewOutcome> + Send + 'static,
        Q: Fn() -> BoxFuture<'static, ()> + Send + Sync + 'static,
    {
        let (lost_tx, lost_rx) = watch::channel(false);
        let (stop_renew_tx, mut stop) = watch::channel(false);
        *self.inner.lock().expect("active term slot poisoned") = Some(ActiveTerm {
            term,
            lost_tx: lost_tx.clone(),
            #[cfg(test)]
            stop_renew_tx: stop_renew_tx.clone(),
        });

        let safety_margin = lease_safety_margin(lease_duration);
        let effective_lease = lease_duration.saturating_sub(safety_margin);
        let effective_lease_ns = u64::try_from(effective_lease.as_nanos()).unwrap_or(u64::MAX);
        let mut confirmed_until = started + effective_lease;
        let lease_deadline = Arc::new(LeaseDeadline::new(confirmed_until));
        let relinquish = Arc::new(relinquish);

        let loop_deadline = Arc::clone(&lease_deadline);
        let loop_relinquish = Arc::clone(&relinquish);
        #[cfg(test)]
        let pause_slot = Arc::clone(self);
        tokio::spawn(async move {
            let renew_every =
                Duration::from_millis((lease_duration.as_millis() as u64 * 3 / 10).max(10));
            let mut consecutive_failures: u32 = 0;

            let expire_and_lose = |deadline: &LeaseDeadline, tx: &watch::Sender<bool>| {
                deadline.expire_now();
                tx.send_replace(true);
            };

            loop {
                #[cfg(test)]
                if pause_slot.pause_renewal.load(Ordering::Acquire) {
                    tokio::select! {
                        res = stop.changed() => {
                            if res.is_err() || *stop.borrow() {
                                return;
                            }
                        }
                        _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                    }
                    continue;
                }
                let sleep_until = confirmed_until.min(Instant::now() + renew_every);
                tokio::select! {
                    res = stop.changed() => {
                        if res.is_err() || *stop.borrow() {
                            return;
                        }
                    }
                    _ = tokio::time::sleep_until(sleep_until.into()) => {}
                }
                if *stop.borrow() {
                    return;
                }
                if loop_deadline.is_expired() || Instant::now() >= confirmed_until {
                    expire_and_lose(&loop_deadline, &lost_tx);
                    return;
                }

                loop {
                    if *stop.borrow() {
                        return;
                    }
                    let attempt_started = Instant::now();
                    let started_ns = lease_clock_nanos();
                    if loop_deadline.is_expired() || attempt_started >= confirmed_until {
                        expire_and_lose(&loop_deadline, &lost_tx);
                        return;
                    }
                    let remaining = confirmed_until.saturating_duration_since(attempt_started);
                    let req_timeout = remaining.min(renew_every.max(Duration::from_millis(250)));
                    let outcome = match tokio::time::timeout(req_timeout, renew(req_timeout)).await
                    {
                        Ok(outcome) => outcome,
                        Err(_) => RenewOutcome::Retry("lease renewal timed out".into()),
                    };

                    match outcome {
                        RenewOutcome::Renewed
                            if !loop_deadline.is_expired()
                                && lease_clock_nanos()
                                    < started_ns.saturating_add(effective_lease_ns)
                                && Instant::now() < confirmed_until =>
                        {
                            confirmed_until = attempt_started + effective_lease;
                            loop_deadline.extend_from_nanos(started_ns, effective_lease);
                            consecutive_failures = 0;
                            break;
                        }
                        RenewOutcome::Renewed => {
                            // Reply arrived past our local deadline even though the backend extended
                            // the lease; best-effort relinquish so standbys do not wait out a leak.
                            loop_deadline.expire_now();
                            let _ =
                                tokio::time::timeout(Duration::from_millis(500), loop_relinquish())
                                    .await;
                            lost_tx.send_replace(true);
                            return;
                        }
                        RenewOutcome::Lost => {
                            expire_and_lose(&loop_deadline, &lost_tx);
                            return;
                        }
                        RenewOutcome::Retry(err) => {
                            consecutive_failures = consecutive_failures.saturating_add(1);
                            let now = Instant::now();
                            if loop_deadline.is_expired() || now >= confirmed_until {
                                tracing::error!(
                                    consecutive_failures,
                                    error = %err,
                                    "lease renewal failed past lease expiration"
                                );
                                expire_and_lose(&loop_deadline, &lost_tx);
                                return;
                            }
                            tracing::warn!(
                                consecutive_failures,
                                error = %err,
                                "lease renewal failed; retrying before deadline"
                            );
                            let retry_delay = confirmed_until
                                .saturating_duration_since(now)
                                .min(Duration::from_millis(50));
                            tokio::select! {
                                res = stop.changed() => {
                                    if res.is_err() || *stop.borrow() {
                                        return;
                                    }
                                }
                                _ = tokio::time::sleep(retry_delay) => {}
                            }
                        }
                    }
                }
            }
        });

        let stop_on_drop = stop_renew_tx.clone();
        LeaseHandle::with_deadline(lost_rx, lease_deadline, stop_on_drop, move || {
            Box::pin(async move {
                stop_renew_tx.send_replace(true);
                let _ = tokio::time::timeout(Duration::from_secs(2), relinquish()).await;
            })
        })
    }
}

#[derive(Default)]
pub(crate) struct BatchMetrics {
    pending: AtomicUsize,
    stats: Mutex<JournalStats>,
}

impl BatchMetrics {
    pub(crate) fn inc_pending(&self) {
        self.pending.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn dec_pending(&self, count: usize) {
        self.pending.fetch_sub(count, Ordering::Relaxed);
    }

    pub(crate) fn record_batch(&self, batch_len: usize, committed: u64, elapsed: Duration) {
        {
            let mut stats = self.stats.lock().expect("journal stats poisoned");
            stats.committed_batches += 1;
            stats.committed_ops += committed;
            stats.last_batch_size = batch_len;
            stats.last_commit_micros = elapsed.as_micros() as u64;
        }
        self.dec_pending(batch_len);
    }

    pub(crate) fn snapshot(&self) -> JournalStats {
        let mut stats = self.stats.lock().expect("journal stats poisoned").clone();
        stats.pending_ops = self.pending.load(Ordering::Relaxed);
        stats
    }
}

#[derive(PartialEq, Eq, Hash)]
pub(crate) enum OpBatchKey {
    Job(String),
    Worker(String, String),
}

pub(crate) fn op_batch_key(op: &JournalOp) -> Option<OpBatchKey> {
    match op {
        JournalOp::Accept(r) => Some(OpBatchKey::Job(r.job_id.clone())),
        JournalOp::AttemptStart(r) => Some(OpBatchKey::Job(r.job_id.clone())),
        JournalOp::Terminal(r) => Some(OpBatchKey::Job(r.job_id.clone())),
        JournalOp::WorkerUpsert(r) => {
            Some(OpBatchKey::Worker(r.namespace.clone(), r.worker_id.clone()))
        }
        JournalOp::WorkerForget {
            namespace,
            worker_id,
        } => Some(OpBatchKey::Worker(namespace.clone(), worker_id.clone())),
        JournalOp::Probe => None,
    }
}

pub(crate) fn reply_batch_outcomes(
    replies: impl IntoIterator<Item = oneshot::Sender<CommitOutcome>>,
    outcomes: Option<Vec<CommitOutcome>>,
) {
    match outcomes {
        None => {
            for reply in replies {
                let _ = reply.send(CommitOutcome::Committed);
            }
        }
        Some(outcomes) => {
            for (reply, outcome) in replies.into_iter().zip(outcomes) {
                let _ = reply.send(outcome);
            }
        }
    }
}

pub(crate) fn finish_batch(
    metrics: &BatchMetrics,
    replies: impl ExactSizeIterator<Item = oneshot::Sender<CommitOutcome>>,
    outcomes: Option<Vec<CommitOutcome>>,
    elapsed: Duration,
) {
    let batch_len = replies.len();
    let committed = match &outcomes {
        None => batch_len as u64,
        Some(outcomes) => outcomes
            .iter()
            .filter(|outcome| **outcome == CommitOutcome::Committed)
            .count() as u64,
    };
    metrics.record_batch(batch_len, committed, elapsed);
    reply_batch_outcomes(replies, outcomes);
}

pub(crate) async fn isolate_failed_batch<'a, F, Fut>(
    ops: &'a [JournalOp],
    allow_split: bool,
    error: String,
    mut run_single: F,
) -> Vec<CommitOutcome>
where
    F: FnMut(&'a JournalOp) -> Fut,
    Fut: std::future::Future<Output = Option<Vec<CommitOutcome>>>,
{
    if !allow_split || ops.len() == 1 {
        return vec![CommitOutcome::RolledBack(error); ops.len()];
    }
    let mut out = Vec::with_capacity(ops.len());
    for op in ops {
        let outcome = run_single(op)
            .await
            .and_then(|mut outcomes| outcomes.pop())
            .unwrap_or(CommitOutcome::Committed);
        out.push(outcome);
    }
    out
}

pub(crate) enum WriteRequest {
    Op {
        term: u64,
        op: JournalOp,
        reply: oneshot::Sender<CommitOutcome>,
    },
    Close {
        reply: oneshot::Sender<()>,
    },
}

fn drain_term_op_batch(
    first_term: u64,
    first_op: JournalOp,
    first_reply: oneshot::Sender<CommitOutcome>,
    rx: &mut mpsc::Receiver<WriteRequest>,
    max_batch: usize,
) -> (
    Vec<JournalOp>,
    Vec<oneshot::Sender<CommitOutcome>>,
    Option<WriteRequest>,
) {
    let mut ops = vec![first_op];
    let mut replies = vec![first_reply];
    let mut seen_keys: Option<HashSet<OpBatchKey>> = None;
    let mut deferred = None;
    while ops.len() < max_batch {
        match rx.try_recv() {
            Ok(WriteRequest::Op {
                term: next_term,
                op: next_op,
                reply: next_reply,
            }) => {
                let seen =
                    seen_keys.get_or_insert_with(|| op_batch_key(&ops[0]).into_iter().collect());
                let next_key = op_batch_key(&next_op);
                if next_term != first_term
                    || next_key.as_ref().is_some_and(|key| seen.contains(key))
                {
                    deferred = Some(WriteRequest::Op {
                        term: next_term,
                        op: next_op,
                        reply: next_reply,
                    });
                    break;
                }
                if let Some(key) = next_key {
                    seen.insert(key);
                }
                ops.push(next_op);
                replies.push(next_reply);
            }
            Ok(other) => {
                deferred = Some(other);
                break;
            }
            Err(_) => break,
        }
    }
    (ops, replies, deferred)
}

/// Group-commit queue shared by term-fenced backends (PostgreSQL, Cloudflare).
pub(crate) struct JournalQueue {
    tx: mpsc::Sender<WriteRequest>,
    metrics: Arc<BatchMetrics>,
    backend_name: &'static str,
}

impl JournalQueue {
    pub(crate) fn spawn<F>(
        backend_name: &'static str,
        queue_capacity: usize,
        max_batch: usize,
        mut commit: F,
    ) -> Self
    where
        F: FnMut(u64, Vec<JournalOp>) -> BoxFuture<'static, Option<Vec<CommitOutcome>>>
            + Send
            + 'static,
    {
        let (tx, mut rx) = mpsc::channel(queue_capacity.max(1));
        let metrics = Arc::new(BatchMetrics::default());
        let loop_metrics = Arc::clone(&metrics);
        let max_batch = max_batch.max(1);
        tokio::spawn(async move {
            let mut deferred: Option<WriteRequest> = None;
            loop {
                let first = match deferred.take() {
                    Some(req) => req,
                    None => match rx.recv().await {
                        Some(req) => req,
                        None => break,
                    },
                };
                match first {
                    WriteRequest::Close { reply } => {
                        rx.close();
                        let mut close_replies = vec![reply];
                        let mut tail = rx.try_recv().ok();
                        while let Some(req) = tail.take() {
                            match req {
                                WriteRequest::Op { term, op, reply } => {
                                    let (ops, replies, next_deferred) =
                                        drain_term_op_batch(term, op, reply, &mut rx, max_batch);
                                    let started = Instant::now();
                                    let outcomes = commit(term, ops).await;
                                    finish_batch(
                                        &loop_metrics,
                                        replies.into_iter(),
                                        outcomes,
                                        started.elapsed(),
                                    );
                                    tail = next_deferred.or_else(|| rx.try_recv().ok());
                                }
                                WriteRequest::Close { reply } => {
                                    close_replies.push(reply);
                                    tail = rx.try_recv().ok();
                                }
                            }
                        }
                        for reply in close_replies {
                            let _ = reply.send(());
                        }
                        return;
                    }
                    WriteRequest::Op { term, op, reply } => {
                        let (ops, replies, next_deferred) =
                            drain_term_op_batch(term, op, reply, &mut rx, max_batch);
                        deferred = next_deferred;
                        let started = Instant::now();
                        let outcomes = commit(term, ops).await;
                        finish_batch(
                            &loop_metrics,
                            replies.into_iter(),
                            outcomes,
                            started.elapsed(),
                        );
                    }
                }
            }
        });
        Self {
            tx,
            metrics,
            backend_name,
        }
    }

    pub(crate) fn enqueue(
        &self,
        term: u64,
        op: JournalOp,
    ) -> Result<oneshot::Receiver<CommitOutcome>, RuntimeError> {
        let (reply, receiver) = oneshot::channel();
        self.metrics.inc_pending();
        match self.tx.try_send(WriteRequest::Op { term, op, reply }) {
            Ok(()) => Ok(receiver),
            Err(err) => {
                self.metrics.dec_pending(1);
                Err(match err {
                    mpsc::error::TrySendError::Full(_) => RuntimeError::exhausted(format!(
                        "{} journal commit queue is full",
                        self.backend_name
                    )),
                    mpsc::error::TrySendError::Closed(_) => RuntimeError::unavailable(format!(
                        "{} journal is closed",
                        self.backend_name
                    )),
                })
            }
        }
    }

    pub(crate) fn stats(&self) -> JournalStats {
        self.metrics.snapshot()
    }

    pub(crate) async fn close(&self, send_timeout: Option<Duration>, wait_timeout: Duration) {
        let (reply, receiver) = oneshot::channel();
        let sent = match send_timeout {
            Some(timeout) => {
                tokio::time::timeout(timeout, self.tx.send(WriteRequest::Close { reply }))
                    .await
                    .is_ok_and(|res| res.is_ok())
            }
            None => self.tx.send(WriteRequest::Close { reply }).await.is_ok(),
        };
        if sent {
            let _ = tokio::time::timeout(wait_timeout, receiver).await;
        }
    }
}

pub(crate) fn reserve_result_permit(
    result_budget: Arc<ByteBudget>,
    total_bytes: usize,
) -> Result<Permit> {
    let mut permit = Permit::new(result_budget);
    if !permit.grow(total_bytes) {
        return Err(
            RuntimeError::exhausted("result budget is exhausted; retry the read later").into(),
        );
    }
    Ok(permit)
}

pub(crate) fn budget_inline_object(object: &mut Object, permit: &mut Permit) {
    if let Object::Inline { data, .. } = object {
        let reserved = permit.split(data.len());
        *data = budgeted_bytes(std::mem::take(data), reserved);
    }
}

pub(crate) fn reserve_loaded_results(
    outputs: &mut [Object],
    result_budget: Arc<ByteBudget>,
) -> Result<()> {
    let total_bytes: usize = outputs
        .iter()
        .filter_map(|obj| match obj {
            Object::Inline { data, .. } => Some(data.len()),
            Object::Uri { .. } => None,
        })
        .sum();
    let mut permit = reserve_result_permit(result_budget, total_bytes)?;
    for obj in outputs {
        budget_inline_object(obj, &mut permit);
    }
    Ok(())
}

pub(crate) fn scoped_scan_cursor(
    before: Option<(u64, String)>,
    namespace: Option<&str>,
) -> Option<(u64, String)> {
    before.map(|(at, id)| match namespace {
        Some(ns) => (at, crate::runtime::identity::encode_scoped_id(ns, &id)),
        None => (at, id),
    })
}

pub(crate) fn terminal_recovery_bounds(terminal_recovery: TerminalRecovery) -> Option<(i64, i64)> {
    if terminal_recovery.limit == 0 || terminal_recovery.retention.is_zero() {
        return None;
    }
    let retention_ms = u64::try_from(terminal_recovery.retention.as_millis()).unwrap_or(u64::MAX);
    let cutoff_ms = crate::now_ms().saturating_sub(retention_ms);
    let limit = i64::try_from(terminal_recovery.limit).unwrap_or(i64::MAX);
    Some((cutoff_ms.min(i64::MAX as u64) as i64, limit))
}

pub(crate) fn attach_recovery_object<'r, R: Row>(
    batch: &mut [StoredJob],
    positions: &HashMap<String, usize>,
    row: &'r R,
) -> Result<()>
where
    for<'c> &'c str: sqlx::ColumnIndex<R>,
    &'r str: sqlx::Type<R::Database> + sqlx::Decode<'r, R::Database>,
    String: sqlx::Type<R::Database> + sqlx::Decode<'r, R::Database>,
    i64: sqlx::Type<R::Database> + sqlx::Decode<'r, R::Database>,
    Vec<u8>: sqlx::Type<R::Database> + sqlx::Decode<'r, R::Database>,
    Option<String>: sqlx::Decode<'r, R::Database>,
    Option<Vec<u8>>: sqlx::Decode<'r, R::Database>,
{
    let id: &str = row.try_get("job_id")?;
    let job = &mut batch[positions[id]];
    let object = object_from_row(row)?;
    match row.try_get::<&str, _>("role")? {
        ROLE_INPUT => job.spec.inputs.push(object),
        ROLE_PARAMS if row.try_get::<i64, _>("idx")? == 0 => {
            if let Object::Inline { data, .. } = object {
                job.spec.params = data;
            }
        }
        _ => {}
    }
    Ok(())
}

pub(crate) struct Leadership {
    pub term: u64,
    pub recovery: Recovery,
    pub lease: LeaseHandle,
}

/// Internal storage and leader-lease abstraction shared by SQLite and PostgreSQL.
pub(crate) trait JournalBackend: Send + Sync {
    /// Attempts once to acquire leadership and read a consistent recovery
    /// snapshot under `term`. Returns `Ok(None)` when another live instance
    /// currently holds the lease.
    fn try_acquire_leadership(&self) -> BoxFuture<'_, Result<Option<Leadership>>>;

    fn standby_poll_interval(&self) -> Duration {
        Duration::from_millis(200)
    }

    fn acquire_leadership(
        &self,
        mut stop: watch::Receiver<bool>,
    ) -> BoxFuture<'_, Result<Option<Leadership>>> {
        Box::pin(async move {
            loop {
                if *stop.borrow() {
                    return Ok(None);
                }
                match self.try_acquire_leadership().await {
                    Ok(Some(leadership)) => return Ok(Some(leadership)),
                    Ok(None) => {}
                    Err(error) => {
                        tracing::warn!(%error, "leadership acquisition attempt failed; retrying");
                    }
                }
                tokio::select! {
                    changed = stop.changed() => {
                        if changed.is_err() || *stop.borrow() {
                            return Ok(None);
                        }
                    }
                    _ = tokio::time::sleep(self.standby_poll_interval()) => {}
                }
            }
        })
    }

    fn enqueue(
        &self,
        term: u64,
        op: JournalOp,
    ) -> Result<oneshot::Receiver<CommitOutcome>, RuntimeError>;

    fn spec_hash<'a>(&'a self, _job_id: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        Box::pin(async { Ok(None) })
    }

    fn receipt<'a>(
        &'a self,
        _lease_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<(String, String)>>> {
        Box::pin(async { Ok(None) })
    }

    fn load_job<'a>(
        &'a self,
        _job_id: &'a str,
        _include_outputs: bool,
        _result_budget: Arc<ByteBudget>,
    ) -> BoxFuture<'a, Result<Option<StoredJob>>> {
        Box::pin(async { Ok(None) })
    }

    fn load_job_preview<'a>(
        &'a self,
        _job_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<StoredJobPreview>>> {
        Box::pin(async { Ok(None) })
    }

    fn scan_jobs<'a>(
        &'a self,
        _from_ms: u64,
        _to_ms: u64,
        _before: Option<(u64, String)>,
        _namespace: Option<&'a str>,
        _limit: usize,
    ) -> BoxFuture<'a, Result<Vec<StoredJob>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn purge<'a>(&'a self, _term: u64, _before_ms: u64) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }

    fn stats(&self) -> JournalStats {
        JournalStats::default()
    }

    /// Whether this backend persists live runtime settings across failovers.
    fn supports_cluster_settings(&self) -> bool {
        false
    }

    /// Persists or deletes (`None`) cluster-wide live runtime settings under
    /// the active leadership `term`.
    fn save_cluster_settings<'a>(
        &'a self,
        _term: u64,
        _settings_json: Option<&'a str>,
    ) -> BoxFuture<'a, Result<CommitOutcome>> {
        Box::pin(async { Ok(CommitOutcome::Committed) })
    }

    fn save_cluster_settings_if_version<'a>(
        &'a self,
        term: u64,
        settings_json: Option<&'a str>,
        _expected_version: Option<u64>,
    ) -> BoxFuture<'a, Result<CommitOutcome>> {
        self.save_cluster_settings(term, settings_json)
    }

    fn cluster_settings_version(&self) -> BoxFuture<'_, Result<Option<u64>>> {
        Box::pin(async { Ok(None) })
    }

    fn load_cluster_settings(&self) -> BoxFuture<'_, Result<Option<String>>> {
        Box::pin(async { Ok(None) })
    }

    fn handoff<'a>(&'a self, _term: u64, _target: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async { Ok(false) })
    }

    /// Best-effort lookup of the currently active leader's advertised endpoint
    /// for standby discovery headers and HA diagnostics.
    fn leader_endpoint(&self) -> BoxFuture<'_, Option<String>> {
        Box::pin(async { None })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

#[derive(Debug)]
pub(crate) enum JournalOp {
    Accept(Box<AcceptRecord>),
    AttemptStart(AttemptStartRecord),
    Terminal(Box<TerminalRecord>),
    /// Inserts or replaces the worker registry row keyed by
    /// `(namespace, worker_id)`. Idempotent.
    WorkerUpsert(Box<WorkerRecord>),
    /// Deletes the worker registry row keyed by `(namespace, worker_id)`.
    /// Idempotent; deleting a missing row is not an error.
    WorkerForget {
        namespace: String,
        worker_id: String,
    },
    /// Verifies that writes succeed again after a rollback.
    Probe,
}

#[derive(Debug)]
pub(crate) struct AcceptRecord {
    pub job_id: String,
    pub spec_hash: String,
    pub spec: Arc<JobSpec>,
    pub max_attempts: u32,
    pub created_at_ms: u64,
}

#[derive(Debug)]
pub(crate) struct AttemptStartRecord {
    pub job_id: String,
    /// The job's attempt count once this start is committed.
    pub attempt_number: u32,
    pub at_ms: u64,
    pub attempt_id: Option<String>,
    pub worker_id: Option<String>,
}

#[derive(Debug)]
pub(crate) struct TerminalRecord {
    pub job_id: String,
    pub state: JobState,
    pub outputs: Vec<Object>,
    pub error: Option<ErrorInfo>,
    pub attempt_id: Option<String>,
    pub worker_id: Option<String>,
    pub winning_lease_id: Option<String>,
    /// Server-computed digest of the winning outcome (`result_digest` column).
    pub outcome_digest: Option<String>,
    pub at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CommitOutcome {
    Committed,
    /// Leadership lease expired or was superseded; fence local state and exit.
    Fenced(String),
    /// Definitely not written.
    RolledBack(String),
    /// The commit failed and its effect could not be verified.
    Unknown(String),
}

/// A job as stored in the journal.
#[derive(Clone, Debug)]
pub(crate) struct StoredJob {
    pub job_id: String,
    pub state: JobState,
    pub spec: JobSpec,
    pub spec_hash: String,
    pub attempt_count: u32,
    pub max_attempts: u32,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub error: Option<ErrorInfo>,
    pub outputs: Vec<Object>,
    pub last_attempt_id: Option<String>,
    pub last_worker_id: Option<String>,
    pub failed_workers: std::collections::BTreeSet<String>,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct TerminalRecovery {
    pub limit: usize,
    pub retention: Duration,
}

pub(crate) struct Recovery {
    pub generation: u64,
    /// Unfinished jobs with their full input.
    pub active: Vec<StoredJob>,
    /// Recent completed durable jobs (metadata only, ordered oldest-first by
    /// `updated_at_ms`), restored into the in-memory read index without loading
    /// output payloads into memory.
    pub terminal: Vec<StoredJob>,
    /// Every persisted worker registry row (online at crash time or offline),
    /// in any order; the runtime applies retention and caps.
    pub workers: Vec<WorkerRecord>,
    /// Optional serialized `LiveRuntimeSettings` override stored in a shared
    /// cluster journal (PostgreSQL `cluster_settings`).
    pub live_settings_json: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct StoredSpec {
    pub demand: Demand,
    pub policy: ExecutionPolicy,
    pub metadata: Metadata,
}

#[derive(Serialize)]
pub(crate) struct StoredSpecRef<'a> {
    pub demand: &'a Demand,
    pub policy: &'a ExecutionPolicy,
    pub metadata: &'a Metadata,
}

pub(crate) fn metadata_to_json(metadata: &Metadata) -> Result<Cow<'_, str>> {
    if metadata.is_empty() {
        Ok(Cow::Borrowed("{}"))
    } else {
        Ok(Cow::Owned(serde_json::to_string(metadata)?))
    }
}

enum Request {
    Op {
        op: JournalOp,
        reply: oneshot::Sender<CommitOutcome>,
    },
    Purge {
        before_ms: u64,
        reply: oneshot::Sender<Result<usize>>,
    },
    PurgeOverCap {
        reply: oneshot::Sender<Result<usize>>,
    },
    Close {
        reply: oneshot::Sender<()>,
    },
}

pub(crate) struct Journal {
    tx: mpsc::Sender<Request>,
    read_pool: SqlitePool,
    metrics: Arc<BatchMetrics>,
    max_bytes: Option<u64>,
}

const SCHEMA: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS journal_meta (
        key TEXT PRIMARY KEY,
        value INTEGER NOT NULL
    )",
    "CREATE TABLE IF NOT EXISTS journal_jobs (
        job_id TEXT PRIMARY KEY,
        namespace TEXT NOT NULL DEFAULT 'default',
        state TEXT NOT NULL,
        spec_hash TEXT NOT NULL,
        spec_json TEXT NOT NULL,
        attempt_count INTEGER NOT NULL DEFAULT 0,
        max_attempts INTEGER NOT NULL,
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        error_json TEXT,
        winning_lease_id TEXT,
        result_digest TEXT,
        last_attempt_id TEXT,
        last_worker_id TEXT
    )",
    "DROP INDEX IF EXISTS journal_jobs_state_updated",
    "CREATE INDEX IF NOT EXISTS journal_jobs_recovery
        ON journal_jobs(created_at_ms, job_id) WHERE state = 'queued'",
    "CREATE INDEX IF NOT EXISTS journal_jobs_winner ON journal_jobs(winning_lease_id)
        WHERE winning_lease_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS journal_jobs_history ON journal_jobs(created_at_ms, job_id)
        WHERE state IN ('succeeded', 'failed', 'cancelled')",
    "CREATE INDEX IF NOT EXISTS journal_jobs_terminal_updated ON journal_jobs(updated_at_ms DESC, job_id DESC)
        WHERE state IN ('succeeded', 'failed', 'cancelled')",
    "CREATE TABLE IF NOT EXISTS journal_objects (
        job_id TEXT NOT NULL,
        role TEXT NOT NULL,
        idx INTEGER NOT NULL,
        uri TEXT,
        content BLOB,
        metadata_json TEXT NOT NULL,
        PRIMARY KEY (job_id, role, idx)
    )",
    // Metadata follows the BLOB in the table record. Cover large outputs so
    // previews avoid its overflow pages, without extra index writes for small
    // messages or URIs. Small outputs can be read whole within the preview cap.
    "CREATE INDEX IF NOT EXISTS journal_large_outputs_preview
        ON journal_objects(job_id, idx, uri, metadata_json, length(content))
        WHERE role = 'output' AND uri IS NULL AND length(content) > 4096",
    // Worker registry: one row per (namespace, worker_id), outliving sessions.
    "CREATE TABLE IF NOT EXISTS journal_workers (
        namespace TEXT NOT NULL,
        worker_id TEXT NOT NULL,
        record_json TEXT NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        PRIMARY KEY (namespace, worker_id)
    )",
];

/// Upper bound on worker registry rows read during recovery; the runtime
/// enforces the real retention and caps.
pub(crate) const MAX_RECOVERED_WORKERS: i64 = 20_000;

/// Decodes stored worker registry rows, skipping (and logging) corrupt ones.
pub(crate) fn decode_worker_records(rows: impl IntoIterator<Item = String>) -> Vec<WorkerRecord> {
    rows.into_iter()
        .filter_map(|json| match serde_json::from_str::<WorkerRecord>(&json) {
            Ok(record) if !record.worker_id.is_empty() => Some(record),
            Ok(_) => None,
            Err(error) => {
                tracing::warn!(%error, "skipping unreadable worker registry row");
                None
            }
        })
        .collect()
}

const ROLE_INPUT: &str = "input";
const ROLE_PARAMS: &str = "params";
const ROLE_OUTPUT: &str = "output";

impl Journal {
    pub(crate) async fn scan_jobs(
        &self,
        from_ms: u64,
        to_ms: u64,
        before: Option<(u64, String)>,
        namespace: Option<&str>,
        limit: usize,
    ) -> Result<Vec<StoredJob>> {
        let mut cursor = scoped_scan_cursor(before, namespace);
        let mut out = Vec::with_capacity(limit);
        let batch_size = limit.clamp(1, 251);
        loop {
            let mut query = QueryBuilder::<Sqlite>::new(JOB_COLUMNS);
            match namespace {
                Some(ns) => {
                    query
                        .push(" INDEXED BY journal_jobs_ns_history WHERE namespace = ")
                        .push_bind(ns)
                        .push(" AND");
                }
                None => {
                    query.push(" INDEXED BY journal_jobs_history WHERE");
                }
            }
            query
                .push(" state IN ('succeeded', 'failed', 'cancelled') AND created_at_ms >= ")
                .push_bind(from_ms as i64)
                .push(" AND created_at_ms < ")
                .push_bind(to_ms as i64);
            if let Some((at, id)) = &cursor {
                query
                    .push(" AND (created_at_ms, job_id) < (")
                    .push_bind(*at as i64)
                    .push(", ")
                    .push_bind(id)
                    .push(")");
            }
            let rows = query
                .push(" ORDER BY created_at_ms DESC, job_id DESC LIMIT ")
                .push_bind(batch_size as i64)
                .build()
                .fetch_all(&self.read_pool)
                .await?;
            let done = rows.len() < batch_size;
            for row in &rows {
                let job = job_from_row(row)?;
                cursor = Some((job.created_at_ms, job.job_id.clone()));
                if let Some(expected_ns) = namespace {
                    let (row_ns, _) = crate::runtime::identity::decode_scoped_id(&job.job_id);
                    if row_ns != expected_ns {
                        continue;
                    }
                }
                out.push(job);
                if out.len() >= limit {
                    return Ok(out);
                }
            }
            if done {
                break;
            }
        }
        Ok(out)
    }

    /// Opens (creating if needed) the journal, starts a new generation and
    /// loads what recovery needs. Only one process may hold a journal.
    #[cfg(test)]
    pub(crate) async fn open(config: &JournalConfig) -> Result<(Journal, Recovery)> {
        Self::open_with_recovery(config, TerminalRecovery::default()).await
    }

    pub(crate) async fn open_with_recovery(
        config: &JournalConfig,
        terminal_recovery: TerminalRecovery,
    ) -> Result<(Journal, Recovery)> {
        if let Some(parent) = config.path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create journal directory {}", parent.display()))?;
        }
        let lock = acquire_lock(&config.path)?;
        let options = SqliteConnectOptions::new()
            .filename(&config.path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(if config.full_sync {
                SqliteSynchronous::Full
            } else {
                SqliteSynchronous::Normal
            })
            .busy_timeout(Duration::from_secs(5))
            .pragma("cache_size", "-8192")
            .pragma("temp_store", "MEMORY")
            .pragma("mmap_size", "67108864")
            .pragma("wal_autocheckpoint", "4000");
        let mut conn = SqliteConnection::connect_with(&options)
            .await
            .with_context(|| format!("open journal {}", config.path.display()))?;
        for statement in SCHEMA {
            sqlx::query(statement)
                .execute(&mut conn)
                .await
                .with_context(|| format!("migrate journal: {statement}"))?;
        }
        migrate_namespace_column(&mut conn).await?;
        let generation = next_generation(&mut conn).await?;
        let recovery = load_recovery(&mut conn, generation, terminal_recovery).await?;
        let page_size: i64 = sqlx::query_scalar("PRAGMA page_size")
            .fetch_one(&mut conn)
            .await
            .context("read SQLite page_size")?;
        let page_size = u64::try_from(page_size).unwrap_or(4096).max(512);
        if let Some(max_bytes) = config.max_bytes {
            let max_pages = (max_bytes / page_size).max(1);
            sqlx::query(&format!("PRAGMA max_page_count = {max_pages}"))
                .execute(&mut conn)
                .await
                .context("configure SQLite max_page_count")?;
        }
        let read_pool = SqlitePoolOptions::new()
            .max_connections(4)
            .after_connect(|connection, _| {
                Box::pin(async move { preview::register(&mut connection.lock_handle().await?) })
            })
            .connect_with(options.clone().create_if_missing(false))
            .await
            .context("open journal read pool")?;

        let (tx, rx) = mpsc::channel(config.queue_capacity.max(1));
        let metrics = Arc::new(BatchMetrics::default());
        tokio::spawn(writer(
            conn,
            rx,
            config.max_batch.max(1),
            config.max_bytes,
            page_size,
            Arc::clone(&metrics),
            lock,
        ));
        Ok((
            Journal {
                tx,
                read_pool,
                metrics,
                max_bytes: config.max_bytes,
            },
            recovery,
        ))
    }

    /// Queues an operation without waiting. Fails fast when the queue is full
    /// or the writer is gone.
    pub(crate) fn enqueue(
        &self,
        op: JournalOp,
    ) -> Result<oneshot::Receiver<CommitOutcome>, RuntimeError> {
        let (reply, receiver) = oneshot::channel();
        self.metrics.inc_pending();
        match self.tx.try_send(Request::Op { op, reply }) {
            Ok(()) => Ok(receiver),
            Err(error) => {
                self.metrics.dec_pending(1);
                Err(match error {
                    mpsc::error::TrySendError::Full(_) => {
                        RuntimeError::exhausted("journal commit queue is full")
                    }
                    mpsc::error::TrySendError::Closed(_) => {
                        RuntimeError::unavailable("journal is closed")
                    }
                })
            }
        }
    }

    pub(crate) async fn load_job(
        &self,
        job_id: &str,
        include_outputs: bool,
        result_budget: Arc<ByteBudget>,
    ) -> Result<Option<StoredJob>> {
        let mut conn = self.read_pool.acquire().await.context("journal read")?;
        if !include_outputs {
            return load_job_record(&mut conn, job_id).await;
        }
        // Keep sizing and loading in the same snapshot, including across purge.
        let mut tx = conn.begin().await.context("begin journal read")?;
        let Some(mut job) = load_job_record(&mut tx, job_id).await? else {
            return Ok(None);
        };
        if job.state == JobState::Succeeded {
            let bytes: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(length(content)), 0) FROM journal_objects
                 WHERE job_id = ? AND role = 'output' AND uri IS NULL",
            )
            .bind(job_id)
            .fetch_one(&mut *tx)
            .await?;
            let mut permit = reserve_result_permit(
                result_budget,
                usize::try_from(bytes).context("journal result size")?,
            )?;
            let mut rows = sqlx::query(
                "SELECT uri, content, metadata_json FROM journal_objects
                 WHERE job_id = ? AND role = 'output' ORDER BY idx",
            )
            .bind(job_id)
            .fetch(&mut *tx);
            while let Some(row) = rows.try_next().await? {
                let mut object = object_from_row(&row)?;
                budget_inline_object(&mut object, &mut permit);
                job.outputs.push(object);
            }
        }
        tx.commit().await.context("finish journal read")?;
        Ok(Some(job))
    }

    /// Read lengths and prefixes in SQLite, so inspecting a large result never
    /// materializes its full blob or reserves the worker/client result budget.
    pub(crate) async fn load_job_preview(
        &self,
        job_id: &str,
    ) -> Result<Option<(StoredJob, Vec<ObjectPreview>)>> {
        let mut tx = self
            .read_pool
            .begin()
            .await
            .context("begin journal preview")?;
        let Some(job) = load_job_record(&mut tx, job_id).await? else {
            return Ok(None);
        };
        let mut outputs = Vec::new();
        if job.state == JobState::Succeeded {
            let mut rows = sqlx::query(
                "SELECT idx, uri, length(content) AS size_bytes,
                        anyserve_object_prefix(rowid) AS content, metadata_json
                 FROM journal_objects INDEXED BY journal_large_outputs_preview
                 WHERE job_id = ? AND role = 'output' AND uri IS NULL AND length(content) > 4096
                 UNION ALL
                 SELECT idx, uri, COALESCE(length(content), 0) AS size_bytes, content, metadata_json
                 FROM journal_objects
                 WHERE job_id = ? AND role = 'output'
                   AND (uri IS NOT NULL OR COALESCE(length(content), 0) <= 4096)
                 ORDER BY idx",
            )
            .bind(job_id)
            .bind(job_id)
            .fetch(&mut *tx);
            while let Some(row) = rows.try_next().await? {
                let prefix = object_from_row(&row)?;
                let size_bytes = if matches!(prefix, Object::Inline { .. }) {
                    Some(
                        usize::try_from(row.try_get::<i64, _>("size_bytes")?)
                            .context("journal preview size")?,
                    )
                } else {
                    None
                };
                outputs.push(ObjectPreview { prefix, size_bytes });
            }
        }
        tx.commit().await.context("finish journal preview")?;
        Ok(Some((job, outputs)))
    }

    /// Fingerprint of a stored job, if any.
    pub(crate) async fn spec_hash(&self, job_id: &str) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT spec_hash FROM journal_jobs WHERE job_id = ?")
            .bind(job_id)
            .fetch_optional(&self.read_pool)
            .await
            .context("look up journal job")
    }

    /// The completion receipt recorded for `lease_id`: job id and digest.
    pub(crate) async fn receipt(&self, lease_id: &str) -> Result<Option<(String, String)>> {
        let row = sqlx::query(
            "SELECT job_id, result_digest FROM journal_jobs
             WHERE winning_lease_id = ? AND winning_lease_id IS NOT NULL AND result_digest IS NOT NULL",
        )
        .bind(lease_id)
        .fetch_optional(&self.read_pool)
        .await
        .context("look up completion receipt")?;
        row.map(|row| Ok((row.try_get("job_id")?, row.try_get("result_digest")?)))
            .transpose()
    }

    /// Deletes terminal jobs last updated before `before_ms` and, when
    /// `max_bytes` is configured, oldest terminal jobs until used pages fall
    /// under the cap target. Each batch is its own short transaction so live
    /// commits are never starved behind a large purge.
    pub(crate) async fn purge(&self, before_ms: u64) -> Result<usize> {
        let mut removed = 0;
        loop {
            let (reply, receiver) = oneshot::channel();
            self.tx
                .send(Request::Purge { before_ms, reply })
                .await
                .map_err(|_| anyhow!("journal is closed"))?;
            let batch = receiver.await.map_err(|_| anyhow!("journal is closed"))??;
            removed += batch;
            if batch < PURGE_BATCH {
                break;
            }
        }
        if self.max_bytes.is_some() {
            loop {
                let (reply, receiver) = oneshot::channel();
                self.tx
                    .send(Request::PurgeOverCap { reply })
                    .await
                    .map_err(|_| anyhow!("journal is closed"))?;
                let batch = receiver.await.map_err(|_| anyhow!("journal is closed"))??;
                removed += batch;
                if batch == 0 {
                    break;
                }
            }
        }
        Ok(removed)
    }

    /// Finishes queued operations, then closes the database and its lock.
    pub(crate) async fn close(&self) {
        let (reply, receiver) = oneshot::channel();
        if self.tx.send(Request::Close { reply }).await.is_ok() {
            let _ = receiver.await;
        }
        self.read_pool.close().await;
    }

    pub(crate) fn stats(&self) -> JournalStats {
        self.metrics.snapshot()
    }
}

pub(crate) struct SqliteJournal {
    inner: Journal,
    term: u64,
    initial: Mutex<Option<Recovery>>,
}

impl SqliteJournal {
    pub(crate) async fn open_with_recovery(
        config: &JournalConfig,
        terminal_recovery: TerminalRecovery,
    ) -> Result<Arc<dyn JournalBackend>> {
        let (inner, recovery) = Journal::open_with_recovery(config, terminal_recovery).await?;
        let term = recovery.generation;
        Ok(Arc::new(Self {
            inner,
            term,
            initial: Mutex::new(Some(recovery)),
        }))
    }
}

impl JournalBackend for SqliteJournal {
    fn try_acquire_leadership(&self) -> BoxFuture<'_, Result<Option<Leadership>>> {
        let recovery = self.initial.lock().expect("sqlite initial poisoned").take();
        let term = self.term;
        Box::pin(async move {
            Ok(recovery.map(|recovery| Leadership {
                term,
                recovery,
                lease: LeaseHandle::always_held(),
            }))
        })
    }

    fn enqueue(
        &self,
        term: u64,
        op: JournalOp,
    ) -> Result<oneshot::Receiver<CommitOutcome>, RuntimeError> {
        if term != self.term {
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(CommitOutcome::Fenced(format!(
                "stale SQLite term {term} (current {})",
                self.term
            )));
            return Ok(rx);
        }
        self.inner.enqueue(op)
    }

    fn spec_hash<'a>(&'a self, job_id: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        Box::pin(self.inner.spec_hash(job_id))
    }

    fn receipt<'a>(&'a self, lease_id: &'a str) -> BoxFuture<'a, Result<Option<(String, String)>>> {
        Box::pin(self.inner.receipt(lease_id))
    }

    fn load_job<'a>(
        &'a self,
        job_id: &'a str,
        include_outputs: bool,
        result_budget: Arc<ByteBudget>,
    ) -> BoxFuture<'a, Result<Option<StoredJob>>> {
        Box::pin(self.inner.load_job(job_id, include_outputs, result_budget))
    }

    fn load_job_preview<'a>(
        &'a self,
        job_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<StoredJobPreview>>> {
        Box::pin(self.inner.load_job_preview(job_id))
    }

    fn scan_jobs<'a>(
        &'a self,
        from_ms: u64,
        to_ms: u64,
        before: Option<(u64, String)>,
        namespace: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<StoredJob>>> {
        Box::pin(
            self.inner
                .scan_jobs(from_ms, to_ms, before, namespace, limit),
        )
    }

    fn purge<'a>(&'a self, term: u64, before_ms: u64) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            if term != self.term {
                return Err(anyhow!("stale SQLite term {term}"));
            }
            self.inner.purge(before_ms).await
        })
    }

    fn stats(&self) -> JournalStats {
        self.inner.stats()
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.inner.close())
    }
}

fn acquire_lock(path: &Path) -> Result<File> {
    let mut lock_path = PathBuf::from(path.as_os_str());
    lock_path.as_mut_os_string().push(".lock");
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)
        .with_context(|| format!("open journal lock {}", lock_path.display()))?;
    file.try_lock_exclusive().with_context(|| {
        format!(
            "journal {} is held by another control-plane process",
            path.display()
        )
    })?;
    Ok(file)
}

/// Adds and backfills `journal_jobs.namespace` on journals created before it existed.
/// Fresh journals get the column from `SCHEMA`, and every insert writes it, so the
/// backfill runs once, atomically with the `ALTER`.
async fn migrate_namespace_column(conn: &mut SqliteConnection) -> Result<()> {
    let has_namespace = sqlx::query("PRAGMA table_info(journal_jobs)")
        .fetch_all(&mut *conn)
        .await
        .context("inspect journal_jobs columns")?
        .iter()
        .any(|row| {
            row.try_get::<String, _>("name")
                .is_ok_and(|name| name == "namespace")
        });
    if !has_namespace {
        let mut tx = conn.begin().await.context("begin namespace migration tx")?;
        sqlx::query(
            "ALTER TABLE journal_jobs ADD COLUMN namespace TEXT NOT NULL DEFAULT 'default'",
        )
        .execute(&mut *tx)
        .await
        .context("add namespace column to journal_jobs")?;
        sqlx::query(
            "UPDATE journal_jobs
             SET namespace = substr(job_id, 5, instr(substr(job_id, 5), ':') - 1)
             WHERE job_id GLOB '@ns:*:*' AND instr(substr(job_id, 5), ':') > 1",
        )
        .execute(&mut *tx)
        .await
        .context("backfill journal_jobs namespace")?;
        tx.commit().await.context("commit namespace migration tx")?;
    }
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS journal_jobs_ns_history
         ON journal_jobs(namespace, created_at_ms, job_id)
         WHERE state IN ('succeeded', 'failed', 'cancelled')",
    )
    .execute(&mut *conn)
    .await
    .context("create journal_jobs_ns_history index")?;
    Ok(())
}

async fn next_generation(conn: &mut SqliteConnection) -> Result<u64> {
    let mut tx = conn.begin().await.context("begin generation tx")?;
    sqlx::query(
        "INSERT INTO journal_meta (key, value) VALUES ('generation', 1)
         ON CONFLICT(key) DO UPDATE SET value = value + 1",
    )
    .execute(&mut *tx)
    .await
    .context("advance generation")?;
    let generation: i64 =
        sqlx::query_scalar("SELECT value FROM journal_meta WHERE key = 'generation'")
            .fetch_one(&mut *tx)
            .await
            .context("read generation")?;
    tx.commit().await.context("commit generation")?;
    Ok(generation as u64)
}

const JOB_COLUMNS: &str = "SELECT job_id, state, spec_hash, spec_json, attempt_count,
        max_attempts, created_at_ms, updated_at_ms, error_json, winning_lease_id,
        result_digest, last_attempt_id, last_worker_id
     FROM journal_jobs";
const JOB_COLUMNS_BY_ID: &str = "SELECT job_id, state, spec_hash, spec_json, attempt_count,
        max_attempts, created_at_ms, updated_at_ms, error_json, winning_lease_id,
        result_digest, last_attempt_id, last_worker_id
     FROM journal_jobs WHERE job_id = ?";

const RECOVERY_BATCH: usize = 256;

async fn load_job_record(conn: &mut SqliteConnection, job_id: &str) -> Result<Option<StoredJob>> {
    let row = sqlx::query(JOB_COLUMNS_BY_ID)
        .bind(job_id)
        .fetch_optional(conn)
        .await
        .context("load journal job")?;
    row.as_ref().map(job_from_row).transpose()
}

async fn load_recovery(
    conn: &mut SqliteConnection,
    generation: u64,
    terminal_recovery: TerminalRecovery,
) -> Result<Recovery> {
    let mut active = Vec::new();
    let mut cursor: Option<(u64, String)> = None;
    loop {
        let mut query = QueryBuilder::<Sqlite>::new(JOB_COLUMNS);
        query.push(" WHERE state = 'queued'");
        if let Some((created, id)) = &cursor {
            query
                .push(" AND (created_at_ms, job_id) > (")
                .push_bind(*created as i64)
                .push(", ")
                .push_bind(id)
                .push(")");
        }
        let rows = query
            .push(" ORDER BY created_at_ms, job_id LIMIT ")
            .push_bind(RECOVERY_BATCH as i64)
            .build()
            .fetch_all(&mut *conn)
            .await
            .context("load unfinished jobs")?;
        if rows.is_empty() {
            break;
        }
        let mut batch: Vec<StoredJob> = rows.iter().map(job_from_row).collect::<Result<_>>()?;
        let positions: std::collections::HashMap<String, usize> = batch
            .iter()
            .enumerate()
            .map(|(i, job)| (job.job_id.clone(), i))
            .collect();
        let mut objects = QueryBuilder::<Sqlite>::new(
            "SELECT job_id, role, idx, uri, content, metadata_json FROM journal_objects WHERE job_id IN (",
        );
        let mut ids = objects.separated(", ");
        for job in &batch {
            ids.push_bind(job.job_id.clone());
        }
        ids.push_unseparated(") AND role IN ('input', 'params') ORDER BY job_id, role, idx");
        // Bind owned ids so decoding can fill the batch while the query streams.
        let query = objects.build();
        let mut objects = query.fetch(&mut *conn);
        while let Some(row) = objects.try_next().await? {
            attach_recovery_object(&mut batch, &positions, &row)?;
        }
        let last = batch.last().expect("nonempty recovery batch");
        cursor = Some((last.created_at_ms, last.job_id.clone()));
        let done = batch.len() < RECOVERY_BATCH;
        active.extend(batch);
        if done {
            break;
        }
    }
    let mut terminal = Vec::new();
    if let Some((cutoff_ms, limit)) = terminal_recovery_bounds(terminal_recovery) {
        let mut query = QueryBuilder::<Sqlite>::new(JOB_COLUMNS);
        query
            .push(" WHERE state IN ('succeeded', 'failed', 'cancelled') AND updated_at_ms >= ")
            .push_bind(cutoff_ms)
            .push(" ORDER BY updated_at_ms DESC, job_id DESC LIMIT ")
            .push_bind(limit);
        let rows = query
            .build()
            .fetch_all(&mut *conn)
            .await
            .context("load recent terminal jobs")?;
        terminal = rows.iter().map(job_from_row).collect::<Result<_>>()?;
        terminal.reverse();
    }
    let worker_rows: Vec<String> = sqlx::query_scalar(
        "SELECT record_json FROM journal_workers ORDER BY updated_at_ms DESC LIMIT ?",
    )
    .bind(MAX_RECOVERED_WORKERS)
    .fetch_all(&mut *conn)
    .await
    .context("load worker registry")?;
    Ok(Recovery {
        generation,
        active,
        terminal,
        workers: decode_worker_records(worker_rows),
        live_settings_json: None,
    })
}

pub(crate) fn state_text(state: JobState) -> &'static str {
    match state {
        JobState::Queued => "queued",
        JobState::Running => "running",
        JobState::Succeeded => "succeeded",
        JobState::Failed => "failed",
        JobState::Cancelled => "cancelled",
    }
}

pub(crate) fn state_from_text(text: &str) -> Result<JobState> {
    Ok(match text {
        "queued" => JobState::Queued,
        "running" => JobState::Running,
        "succeeded" => JobState::Succeeded,
        "failed" => JobState::Failed,
        "cancelled" => JobState::Cancelled,
        other => return Err(anyhow!("unknown journal job state '{other}'")),
    })
}

pub(crate) fn job_from_row<'r, R: Row>(row: &'r R) -> Result<StoredJob>
where
    for<'c> &'c str: sqlx::ColumnIndex<R>,
    String: sqlx::Type<R::Database> + sqlx::Decode<'r, R::Database>,
    i64: sqlx::Type<R::Database> + sqlx::Decode<'r, R::Database>,
    Option<String>: sqlx::Decode<'r, R::Database>,
{
    let spec_json: String = row.try_get("spec_json")?;
    let stored: StoredSpec = serde_json::from_str(&spec_json).context("decode journal spec")?;
    let error_json: Option<String> = row.try_get("error_json")?;
    Ok(StoredJob {
        job_id: row.try_get("job_id")?,
        state: state_from_text(&row.try_get::<String, _>("state")?)?,
        spec: JobSpec {
            demand: stored.demand,
            inputs: Vec::new(),
            params: Bytes::new(),
            policy: stored.policy,
            metadata: stored.metadata,
        },
        spec_hash: row.try_get("spec_hash")?,
        attempt_count: row.try_get::<i64, _>("attempt_count")?.try_into()?,
        max_attempts: row.try_get::<i64, _>("max_attempts")?.try_into()?,
        created_at_ms: row.try_get::<i64, _>("created_at_ms")? as u64,
        updated_at_ms: row.try_get::<i64, _>("updated_at_ms")? as u64,
        error: error_json
            .map(|json| serde_json::from_str(&json))
            .transpose()
            .context("decode journal error")?,
        outputs: Vec::new(),
        last_attempt_id: row.try_get("last_attempt_id")?,
        last_worker_id: row.try_get("last_worker_id")?,
        failed_workers: Default::default(),
    })
}

pub(crate) fn object_from_row<'r, R: Row>(row: &'r R) -> Result<Object>
where
    for<'c> &'c str: sqlx::ColumnIndex<R>,
    String: sqlx::Type<R::Database> + sqlx::Decode<'r, R::Database>,
    Vec<u8>: sqlx::Type<R::Database> + sqlx::Decode<'r, R::Database>,
    Option<String>: sqlx::Decode<'r, R::Database>,
    Option<Vec<u8>>: sqlx::Decode<'r, R::Database>,
{
    let metadata: Metadata = serde_json::from_str(&row.try_get::<String, _>("metadata_json")?)?;
    Ok(match row.try_get::<Option<String>, _>("uri")? {
        Some(uri) => Object::Uri { uri, metadata },
        None => Object::Inline {
            data: Bytes::from(
                row.try_get::<Option<Vec<u8>>, _>("content")?
                    .unwrap_or_default(),
            ),
            metadata,
        },
    })
}

async fn insert_objects(
    tx: &mut Transaction<'_, Sqlite>,
    job_id: &str,
    role: &str,
    objects: &[Object],
) -> Result<()> {
    for (index, object) in objects.iter().enumerate() {
        let (uri, content, metadata) = match object {
            Object::Inline { data, metadata } => (None, Some(&data[..]), metadata),
            Object::Uri { uri, metadata } => (Some(uri.as_str()), None, metadata),
        };
        let metadata_json = metadata_to_json(metadata)?;
        sqlx::query(
            "INSERT INTO journal_objects (job_id, role, idx, uri, content, metadata_json)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(job_id)
        .bind(role)
        .bind(index as i64)
        .bind(uri)
        .bind(content)
        .bind(metadata_json.as_ref())
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

async fn apply_op(tx: &mut Transaction<'_, Sqlite>, op: &JournalOp) -> Result<()> {
    match op {
        JournalOp::Accept(record) => {
            let spec = &record.spec;
            let stored = StoredSpecRef {
                demand: &spec.demand,
                policy: &spec.policy,
                metadata: &spec.metadata,
            };
            let namespace = crate::runtime::identity::decode_scoped_id(&record.job_id).0;
            sqlx::query(
                "INSERT INTO journal_jobs (job_id, namespace, state, spec_hash, spec_json, attempt_count,
                    max_attempts, created_at_ms, updated_at_ms)
                 VALUES (?, ?, 'queued', ?, ?, 0, ?, ?, ?)",
            )
            .bind(&record.job_id)
            .bind(namespace)
            .bind(&record.spec_hash)
            .bind(serde_json::to_string(&stored)?)
            .bind(record.max_attempts as i64)
            .bind(record.created_at_ms as i64)
            .bind(record.created_at_ms as i64)
            .execute(&mut **tx)
            .await?;
            insert_objects(tx, &record.job_id, ROLE_INPUT, &spec.inputs).await?;
            if !spec.params.is_empty() {
                sqlx::query(
                    "INSERT INTO journal_objects (job_id, role, idx, uri, content, metadata_json)
                     VALUES (?, ?, 0, NULL, ?, '{}')",
                )
                .bind(&record.job_id)
                .bind(ROLE_PARAMS)
                .bind(&spec.params[..])
                .execute(&mut **tx)
                .await?;
            }
        }
        JournalOp::AttemptStart(record) => {
            let updated = sqlx::query(
                "UPDATE journal_jobs
                 SET attempt_count = attempt_count + 1,
                     updated_at_ms = ?,
                     last_attempt_id = COALESCE(?, last_attempt_id),
                     last_worker_id = COALESCE(?, last_worker_id)
                 WHERE job_id = ? AND state = 'queued'",
            )
            .bind(record.at_ms as i64)
            .bind(&record.attempt_id)
            .bind(&record.worker_id)
            .bind(&record.job_id)
            .execute(&mut **tx)
            .await?;
            if updated.rows_affected() != 1 {
                return Err(anyhow!(
                    "job '{}' is not open in the journal",
                    record.job_id
                ));
            }
        }
        JournalOp::Terminal(record) => {
            let updated = sqlx::query(
                "UPDATE journal_jobs SET state = ?, updated_at_ms = ?, error_json = ?,
                    winning_lease_id = ?, result_digest = ?, last_attempt_id = ?, last_worker_id = ?
                 WHERE job_id = ? AND state = 'queued'",
            )
            .bind(state_text(record.state))
            .bind(record.at_ms as i64)
            .bind(
                record
                    .error
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()?,
            )
            .bind(&record.winning_lease_id)
            .bind(&record.outcome_digest)
            .bind(&record.attempt_id)
            .bind(&record.worker_id)
            .bind(&record.job_id)
            .execute(&mut **tx)
            .await?;
            if updated.rows_affected() != 1 {
                return Err(anyhow!(
                    "job '{}' is not open in the journal",
                    record.job_id
                ));
            }
            insert_objects(tx, &record.job_id, ROLE_OUTPUT, &record.outputs).await?;
        }
        JournalOp::Probe => {
            sqlx::query("UPDATE journal_meta SET value = value WHERE key = 'generation'")
                .execute(&mut **tx)
                .await?;
        }
        JournalOp::WorkerUpsert(record) => {
            let record_json = serde_json::to_string(record.as_ref())?;
            sqlx::query(
                "INSERT INTO journal_workers (namespace, worker_id, record_json, updated_at_ms)
                 VALUES (?, ?, ?, ?)
                 ON CONFLICT(namespace, worker_id) DO UPDATE SET
                    record_json = excluded.record_json,
                    updated_at_ms = excluded.updated_at_ms",
            )
            .bind(&record.namespace)
            .bind(&record.worker_id)
            .bind(record_json)
            .bind(record.updated_at_ms() as i64)
            .execute(&mut **tx)
            .await?;
        }
        JournalOp::WorkerForget {
            namespace,
            worker_id,
        } => {
            sqlx::query("DELETE FROM journal_workers WHERE namespace = ? AND worker_id = ?")
                .bind(namespace)
                .bind(worker_id)
                .execute(&mut **tx)
                .await?;
        }
    }
    Ok(())
}

/// Whether `op` is visible in the database; used after an ambiguous commit.
async fn verify(conn: &mut SqliteConnection, op: &JournalOp) -> Result<bool> {
    Ok(match op {
        JournalOp::Accept(record) => {
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM journal_jobs WHERE job_id = ?")
                .bind(&record.job_id)
                .fetch_one(&mut *conn)
                .await?
                > 0
        }
        // Only one start per job is ever in flight, and the count moves only
        // when a start commits.
        JournalOp::AttemptStart(record) => {
            sqlx::query_scalar::<_, i64>("SELECT attempt_count FROM journal_jobs WHERE job_id = ?")
                .bind(&record.job_id)
                .fetch_optional(&mut *conn)
                .await?
                .is_some_and(|count| count >= i64::from(record.attempt_number))
        }
        JournalOp::Terminal(record) => {
            sqlx::query_scalar::<_, String>("SELECT state FROM journal_jobs WHERE job_id = ?")
                .bind(&record.job_id)
                .fetch_optional(&mut *conn)
                .await?
                .is_some_and(|state| state == state_text(record.state))
        }
        JournalOp::Probe => false,
        JournalOp::WorkerUpsert(record) => {
            let expected = serde_json::to_string(record.as_ref())?;
            sqlx::query_scalar::<_, String>(
                "SELECT record_json FROM journal_workers WHERE namespace = ? AND worker_id = ?",
            )
            .bind(&record.namespace)
            .bind(&record.worker_id)
            .fetch_optional(&mut *conn)
            .await?
            .is_some_and(|stored| stored == expected)
        }
        JournalOp::WorkerForget {
            namespace,
            worker_id,
        } => {
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM journal_workers WHERE namespace = ? AND worker_id = ?",
            )
            .bind(namespace)
            .bind(worker_id)
            .fetch_one(&mut *conn)
            .await?
                == 0
        }
    })
}

enum Failure {
    /// A statement failed; the transaction never committed.
    Statement(String),
    /// COMMIT itself failed; the outcome must be verified.
    Commit(String),
}

async fn apply_batch(conn: &mut SqliteConnection, ops: &[JournalOp]) -> Result<(), Failure> {
    let mut tx = conn
        .begin()
        .await
        .map_err(|error| Failure::Statement(error.to_string()))?;
    for op in ops {
        apply_op(&mut tx, op)
            .await
            .map_err(|error| Failure::Statement(format!("{error:#}")))?;
    }
    tx.commit()
        .await
        .map_err(|error| Failure::Commit(error.to_string()))
}

async fn resolve_commit_failure(
    conn: &mut SqliteConnection,
    ops: &[JournalOp],
    error: &str,
) -> Vec<CommitOutcome> {
    let mut outcomes = Vec::with_capacity(ops.len());
    for op in ops {
        outcomes.push(match verify(conn, op).await {
            Ok(true) => CommitOutcome::Committed,
            Ok(false) => CommitOutcome::RolledBack(error.to_string()),
            Err(verify_error) => CommitOutcome::Unknown(format!(
                "commit failed ({error}) and could not be verified: {verify_error:#}"
            )),
        });
    }
    outcomes
}

async fn commit_batch(
    conn: &mut SqliteConnection,
    ops: &[JournalOp],
) -> Option<Vec<CommitOutcome>> {
    match apply_batch(conn, ops).await {
        Ok(()) => None,
        Err(Failure::Commit(error)) => Some(resolve_commit_failure(conn, ops, &error).await),
        Err(Failure::Statement(error)) if ops.len() == 1 => {
            Some(vec![CommitOutcome::RolledBack(error)])
        }
        // Isolate the failing operation so it cannot sink the others.
        Err(Failure::Statement(_)) => {
            let mut outcomes = Vec::with_capacity(ops.len());
            for op in ops {
                let single = std::slice::from_ref(op);
                outcomes.push(match apply_batch(conn, single).await {
                    Ok(()) => CommitOutcome::Committed,
                    Err(Failure::Statement(error)) => CommitOutcome::RolledBack(error),
                    Err(Failure::Commit(error)) => {
                        resolve_commit_failure(conn, single, &error).await.remove(0)
                    }
                });
            }
            Some(outcomes)
        }
    }
}

/// Terminal jobs deleted per retention purge transaction.
const PURGE_BATCH: usize = 500;
/// Terminal jobs deleted per `max_bytes` eviction batch.
const MAX_BYTES_PURGE_BATCH: usize = 32;
/// Target utilization percentage of `max_bytes` after eviction.
const MAX_BYTES_TARGET_PCT: u64 = 85;
/// Cap emergency batches per `SQLITE_FULL` event so live commits are not starved.
const EMERGENCY_PURGE_MAX_BATCHES: usize = 64;

fn is_sqlite_full(reason: &str) -> bool {
    reason.contains("database or disk is full")
        || reason.contains("SQLITE_FULL")
        || reason.contains("(code: 13)")
}

async fn db_used_bytes(conn: &mut SqliteConnection, page_size: u64) -> Result<u64> {
    let page_count: i64 = sqlx::query_scalar("PRAGMA page_count")
        .fetch_one(&mut *conn)
        .await?;
    let freelist_count: i64 = sqlx::query_scalar("PRAGMA freelist_count")
        .fetch_one(&mut *conn)
        .await?;
    let used_pages = u64::try_from(page_count.saturating_sub(freelist_count).max(0)).unwrap_or(0);
    Ok(used_pages.saturating_mul(page_size))
}

async fn delete_job_ids(tx: &mut Transaction<'_, Sqlite>, removed: &[String]) -> Result<()> {
    for prefix in [
        "DELETE FROM journal_objects WHERE job_id IN (",
        "DELETE FROM journal_jobs WHERE job_id IN (",
    ] {
        let mut query = QueryBuilder::<Sqlite>::new(prefix);
        let mut ids = query.separated(", ");
        for job_id in removed {
            ids.push_bind(job_id);
        }
        ids.push_unseparated(")");
        query.build().execute(&mut **tx).await?;
    }
    Ok(())
}

async fn wal_checkpoint_passive(conn: &mut SqliteConnection) {
    let _ = sqlx::query("PRAGMA wal_checkpoint(PASSIVE)")
        .execute(&mut *conn)
        .await;
}

async fn purge(conn: &mut SqliteConnection, before_ms: u64) -> Result<usize> {
    let mut tx = conn.begin().await?;
    let removed: Vec<String> = sqlx::query_scalar(
        "SELECT job_id FROM journal_jobs
         WHERE state IN ('succeeded', 'failed', 'cancelled') AND updated_at_ms < ?
         LIMIT ?",
    )
    .bind(before_ms as i64)
    .bind(PURGE_BATCH as i64)
    .fetch_all(&mut *tx)
    .await?;
    if removed.is_empty() {
        return Ok(0);
    }
    delete_job_ids(&mut tx, &removed).await?;
    tx.commit().await?;
    wal_checkpoint_passive(conn).await;
    Ok(removed.len())
}

async fn purge_over_cap_batch(
    conn: &mut SqliteConnection,
    max_bytes: u64,
    page_size: u64,
    force: bool,
) -> Result<usize> {
    let target = max_bytes.saturating_mul(MAX_BYTES_TARGET_PCT) / 100;
    if !force && db_used_bytes(conn, page_size).await? <= target {
        return Ok(0);
    }
    let mut tx = conn.begin().await?;
    let removed: Vec<String> = sqlx::query_scalar(
        "SELECT job_id FROM journal_jobs
         WHERE state IN ('succeeded', 'failed', 'cancelled')
         ORDER BY updated_at_ms ASC, job_id ASC
         LIMIT ?",
    )
    .bind(MAX_BYTES_PURGE_BATCH as i64)
    .fetch_all(&mut *tx)
    .await?;
    if removed.is_empty() {
        return Ok(0);
    }
    delete_job_ids(&mut tx, &removed).await?;
    tx.commit().await?;
    wal_checkpoint_passive(conn).await;
    Ok(removed.len())
}

async fn emergency_purge_on_full(conn: &mut SqliteConnection, max_bytes: u64, page_size: u64) {
    let mut total = 0usize;
    for batch_idx in 0..EMERGENCY_PURGE_MAX_BATCHES {
        match purge_over_cap_batch(conn, max_bytes, page_size, batch_idx == 0).await {
            Ok(0) => break,
            Ok(n) => total += n,
            Err(error) => {
                tracing::warn!(%error, "emergency SQLite max_bytes purge failed");
                break;
            }
        }
    }
    if total > 0 {
        tracing::info!(
            removed = total,
            "purged oldest terminal journal jobs after SQLITE_FULL"
        );
    }
}

async fn flush_batch(
    conn: &mut SqliteConnection,
    ops: &mut Vec<JournalOp>,
    replies: &mut Vec<oneshot::Sender<CommitOutcome>>,
    metrics: &BatchMetrics,
) -> bool {
    let started = Instant::now();
    let outcomes = commit_batch(conn, ops).await;
    ops.clear();
    let elapsed = started.elapsed();
    let hit_full = outcomes.as_ref().is_some_and(|outcomes| {
        outcomes
            .iter()
            .any(|o| matches!(o, CommitOutcome::RolledBack(reason) if is_sqlite_full(reason)))
    });
    finish_batch(metrics, replies.drain(..), outcomes, elapsed);
    hit_full
}

/// Brief adaptive group-commit coalesce window used only when concurrent
/// writers are active (`prev_batch_size > 1`), leaving single-client latency
/// untouched while amortizing WAL fsyncs under load.
const GROUP_COMMIT_COALESCE: Duration = Duration::from_micros(500);

fn drain_ready_ops(
    rx: &mut mpsc::Receiver<Request>,
    ops: &mut Vec<JournalOp>,
    replies: &mut Vec<oneshot::Sender<CommitOutcome>>,
    max_batch: usize,
) -> Option<Request> {
    while ops.len() < max_batch {
        match rx.try_recv() {
            Ok(Request::Op { op, reply }) => {
                ops.push(op);
                replies.push(reply);
            }
            Ok(other) => return Some(other),
            Err(_) => break,
        }
    }
    None
}

async fn writer(
    mut conn: SqliteConnection,
    mut rx: mpsc::Receiver<Request>,
    max_batch: usize,
    max_bytes: Option<u64>,
    page_size: u64,
    metrics: Arc<BatchMetrics>,
    _lock: File,
) {
    let mut deferred = None;
    let mut ops = Vec::with_capacity(max_batch.max(1));
    let mut replies = Vec::with_capacity(max_batch.max(1));
    let mut prev_batch_size = 0usize;
    loop {
        let request = match deferred.take() {
            Some(request) => request,
            None => match rx.recv().await {
                Some(request) => request,
                None => break,
            },
        };
        match request {
            Request::Close { reply } => {
                // Finish everything queued before the close request, batched.
                while let Ok(request) = rx.try_recv() {
                    if let Request::Op { op, reply } = request {
                        ops.push(op);
                        replies.push(reply);
                        if ops.len() >= max_batch {
                            let _ = flush_batch(&mut conn, &mut ops, &mut replies, &metrics).await;
                        }
                    }
                }
                if !ops.is_empty() {
                    let _ = flush_batch(&mut conn, &mut ops, &mut replies, &metrics).await;
                }
                rx.close();
                let _ = conn.close().await;
                let _ = reply.send(());
                return;
            }
            Request::Purge { before_ms, reply } => {
                let _ = reply.send(purge(&mut conn, before_ms).await);
            }
            Request::PurgeOverCap { reply } => {
                let res = match max_bytes {
                    Some(cap) => purge_over_cap_batch(&mut conn, cap, page_size, false).await,
                    None => Ok(0),
                };
                let _ = reply.send(res);
            }
            Request::Op { op, reply } => {
                ops.push(op);
                replies.push(reply);
                deferred = drain_ready_ops(&mut rx, &mut ops, &mut replies, max_batch);
                if prev_batch_size > 1 && deferred.is_none() && ops.len() < max_batch {
                    let deadline = tokio::time::Instant::now() + GROUP_COMMIT_COALESCE;
                    while ops.len() < max_batch {
                        match tokio::time::timeout_at(deadline, rx.recv()).await {
                            Ok(Some(Request::Op { op, reply })) => {
                                ops.push(op);
                                replies.push(reply);
                                deferred =
                                    drain_ready_ops(&mut rx, &mut ops, &mut replies, max_batch);
                                if deferred.is_some() {
                                    break;
                                }
                            }
                            Ok(Some(other)) => {
                                deferred = Some(other);
                                break;
                            }
                            Ok(None) | Err(_) => break,
                        }
                    }
                }
                let flushed = ops.len();
                let hit_full = flush_batch(&mut conn, &mut ops, &mut replies, &metrics).await;
                prev_batch_size = flushed;
                if hit_full && let Some(cap) = max_bytes {
                    emergency_purge_on_full(&mut conn, cap, page_size).await;
                }
            }
        }
    }
    let _ = conn.close().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::api::INSPECTION_PREVIEW_BYTES;

    fn config(name: &str) -> JournalConfig {
        JournalConfig::new(
            std::env::temp_dir()
                .join(format!("anyserve-journal-{}", uuid::Uuid::new_v4()))
                .join(format!("{name}.sqlite")),
        )
    }

    async fn connect(config: &JournalConfig) -> SqliteConnection {
        let options = SqliteConnectOptions::new()
            .filename(&config.path)
            .create_if_missing(true);
        SqliteConnection::connect_with(&options).await.unwrap()
    }

    fn start(job_id: &str, attempt_number: u32) -> JournalOp {
        JournalOp::AttemptStart(AttemptStartRecord {
            job_id: job_id.to_string(),
            attempt_number,
            at_ms: 2,
            attempt_id: None,
            worker_id: None,
        })
    }

    async fn commit(journal: &Journal, op: JournalOp) -> CommitOutcome {
        journal.enqueue(op).unwrap().await.unwrap()
    }

    #[tokio::test]
    async fn an_attempt_start_is_verified_from_the_job_row() {
        let config = config("verify");
        let (journal, _) = Journal::open(&config).await.unwrap();
        let accept = JournalOp::Accept(Box::new(AcceptRecord {
            job_id: "j".to_string(),
            spec_hash: String::new(),
            spec: Arc::new(JobSpec::default()),
            max_attempts: 3,
            created_at_ms: 1,
        }));
        assert_eq!(commit(&journal, accept).await, CommitOutcome::Committed);
        let mut conn = connect(&config).await;
        assert!(!verify(&mut conn, &start("j", 1)).await.unwrap());
        assert_eq!(
            commit(&journal, start("j", 1)).await,
            CommitOutcome::Committed
        );
        assert!(verify(&mut conn, &start("j", 1)).await.unwrap());
        assert!(!verify(&mut conn, &start("j", 2)).await.unwrap());
        assert!(!verify(&mut conn, &start("missing", 1)).await.unwrap());
        conn.close().await.unwrap();
        journal.close().await;
    }

    async fn finished_fixture(config: &JournalConfig) -> Journal {
        let (journal, _) = Journal::open(config).await.unwrap();
        assert_eq!(
            commit(
                &journal,
                JournalOp::Accept(Box::new(AcceptRecord {
                    job_id: "result".into(),
                    spec_hash: "hash".into(),
                    spec: Arc::new(JobSpec::default()),
                    max_attempts: 3,
                    created_at_ms: 1,
                }))
            )
            .await,
            CommitOutcome::Committed
        );
        assert_eq!(
            commit(
                &journal,
                JournalOp::Terminal(Box::new(TerminalRecord {
                    job_id: "result".into(),
                    state: JobState::Succeeded,
                    outputs: vec![
                        Object::inline(vec![1; 40]),
                        Object::inline(vec![2; 60]),
                        Object::Uri {
                            uri: "s3://result".into(),
                            metadata: Metadata::new()
                        }
                    ],
                    error: None,
                    attempt_id: None,
                    worker_id: None,
                    winning_lease_id: None,
                    outcome_digest: None,
                    at_ms: 2,
                }))
            )
            .await,
            CommitOutcome::Committed
        );
        journal
    }

    #[tokio::test]
    async fn cold_results_hold_budget_until_each_objects_last_reference() {
        let config = config("read-budget");
        let journal = finished_fixture(&config).await;
        let budget = Arc::new(ByteBudget::new(100));
        let job = journal
            .load_job("result", true, Arc::clone(&budget))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(budget.used(), 100);
        let held = job.outputs[0].clone();
        let refused = journal
            .load_job("result", true, Arc::clone(&budget))
            .await
            .unwrap_err();
        assert_eq!(
            refused.downcast_ref::<RuntimeError>().unwrap().kind,
            crate::error::ErrorKind::ResourceExhausted
        );
        // Reading just the state does not need payload capacity.
        assert!(
            journal
                .load_job("result", false, Arc::clone(&budget))
                .await
                .unwrap()
                .unwrap()
                .outputs
                .is_empty()
        );
        drop(job);
        assert_eq!(budget.used(), 40);
        drop(held);
        assert_eq!(budget.used(), 0);
        let again = journal
            .load_job("result", true, Arc::clone(&budget))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(again.outputs.len(), 3);
        drop(again);
        assert_eq!(budget.used(), 0);
        journal.close().await;
    }

    #[tokio::test]
    async fn concurrent_cold_reads_share_one_budget() {
        let journal = finished_fixture(&config("concurrent-read-budget")).await;
        let budget = Arc::new(ByteBudget::new(200));
        let reads = futures::future::join_all(
            (0..16).map(|_| journal.load_job("result", true, Arc::clone(&budget))),
        )
        .await;
        assert_eq!(reads.iter().filter(|read| read.is_ok()).count(), 2);
        assert!(
            reads
                .iter()
                .filter_map(|read| read.as_ref().err())
                .all(|error| error.downcast_ref::<RuntimeError>().unwrap().kind
                    == crate::error::ErrorKind::ResourceExhausted)
        );
        assert_eq!(budget.used(), 200);
        drop(reads);
        assert_eq!(budget.used(), 0);
        journal.close().await;
    }

    #[tokio::test]
    async fn cold_previews_match_live_prefixes_without_changing_full_results() {
        let config = config("read-preview");
        let journal = finished_fixture(&config).await;
        let mut conn = connect(&config).await;
        assert!(journal.load_job_preview("missing").await.unwrap().is_none());
        // A failed native BLOB open is a SQL error, and the connection remains usable.
        assert!(
            sqlx::query("SELECT anyserve_object_prefix(-1)")
                .execute(&journal.read_pool)
                .await
                .is_err()
        );
        for size in [
            0,
            INSPECTION_PREVIEW_BYTES,
            INSPECTION_PREVIEW_BYTES + 1,
            5 * 1024 * 1024,
        ] {
            sqlx::query("UPDATE journal_objects SET content = ? WHERE job_id = 'result' AND role = 'output' AND idx = 0")
                .bind(vec![b'x'; size]).execute(&mut conn).await.unwrap();
            let budget = Arc::new(ByteBudget::new((size + 60) as u64));
            let full = journal
                .load_job("result", true, Arc::clone(&budget))
                .await
                .unwrap()
                .unwrap();
            let (record, previews) = journal.load_job_preview("result").await.unwrap().unwrap();
            assert!(record.outputs.is_empty());
            assert_eq!(
                previews,
                full.outputs
                    .iter()
                    .map(ObjectPreview::from)
                    .collect::<Vec<_>>()
            );
            assert_eq!(previews[0].size_bytes, Some(size));
            assert_eq!(
                previews[0].prefix.inline_len(),
                size.min(INSPECTION_PREVIEW_BYTES)
            );
            assert_eq!(full.outputs[0].inline_len(), size);
            assert_eq!(budget.used(), (size + 60) as u64);
            drop(full);
            assert_eq!(budget.used(), 0);
        }
        conn.close().await.unwrap();
        journal.close().await;
    }

    #[tokio::test]
    async fn opening_an_existing_journal_adds_the_preview_index() {
        let config = config("preview-migration");
        let journal = finished_fixture(&config).await;
        journal.close().await;
        let mut conn = connect(&config).await;
        sqlx::query("UPDATE journal_objects SET content = ? WHERE role = 'output' AND idx = 0")
            .bind(vec![1u8; 8192])
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query("DROP INDEX journal_large_outputs_preview")
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
        let (journal, _) = Journal::open(&config).await.unwrap();
        let (_, outputs) = journal.load_job_preview("result").await.unwrap().unwrap();
        assert_eq!(
            outputs[0].prefix,
            Object::inline(vec![1; INSPECTION_PREVIEW_BYTES])
        );
        assert_eq!(outputs[0].size_bytes, Some(8192));
        assert_eq!(outputs[1].size_bytes, Some(60));
        assert!(matches!(&outputs[2].prefix, Object::Uri { uri, .. } if uri == "s3://result"));
        journal.close().await;
    }

    #[tokio::test]
    async fn archive_scan_uses_creation_cursor_and_never_loads_objects() {
        let config = config("archive-scan");
        let journal = finished_fixture(&config).await;
        let mut conn = connect(&config).await;
        sqlx::query("UPDATE journal_objects SET content = ? WHERE job_id = 'result' AND role = 'output' AND idx = 0")
            .bind(vec![7u8; 5 * 1024 * 1024]).execute(&mut conn).await.unwrap();
        for (id, at, state) in [
            ("z", 2, "failed"),
            ("y", 2, "cancelled"),
            ("x", 2, "succeeded"),
            ("queued", 2, "queued"),
            ("future", 3, "succeeded"),
        ] {
            sqlx::query("INSERT INTO journal_jobs(job_id, state, spec_hash, spec_json, max_attempts, created_at_ms, updated_at_ms)
                SELECT ?, ?, spec_hash, spec_json, max_attempts, ?, 99 FROM journal_jobs WHERE job_id = 'result'")
                .bind(id).bind(state).bind(at).execute(&mut conn).await.unwrap();
        }
        let page = journal.scan_jobs(1, 3, None, None, 2).await.unwrap();
        assert_eq!(
            page.iter()
                .map(|job| job.job_id.as_str())
                .collect::<Vec<_>>(),
            ["z", "y"]
        );
        sqlx::query("DELETE FROM journal_jobs WHERE job_id = 'y'")
            .execute(&mut conn)
            .await
            .unwrap();
        let page = journal
            .scan_jobs(1, 3, Some((2, "y".into())), None, 2)
            .await
            .unwrap();
        assert_eq!(
            page.iter()
                .map(|job| job.job_id.as_str())
                .collect::<Vec<_>>(),
            ["x", "result"]
        );
        assert!(page.iter().all(|job| job.outputs.is_empty()
            && job.spec.inputs.is_empty()
            && job.spec.params.is_empty()));
        let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as("EXPLAIN QUERY PLAN SELECT job_id FROM journal_jobs INDEXED BY journal_jobs_history WHERE state IN ('succeeded','failed','cancelled') AND created_at_ms >= 1 AND created_at_ms < 3 ORDER BY created_at_ms DESC, job_id DESC LIMIT 2")
            .fetch_all(&mut conn).await.unwrap();
        assert!(
            plan.iter()
                .any(|row| row.3.contains("journal_jobs_history")),
            "{plan:?}"
        );
        assert!(
            !plan.iter().any(|row| row.3.contains("TEMP B-TREE")),
            "{plan:?}"
        );
        conn.close().await.unwrap();
        journal.close().await;
    }

    #[tokio::test]
    async fn failed_cold_reads_release_partial_results_and_unused_budget() {
        let config = config("failed-read-budget");
        let journal = finished_fixture(&config).await;
        let mut conn = connect(&config).await;
        sqlx::query("UPDATE journal_objects SET metadata_json = 'invalid' WHERE role = 'output' AND idx = 1")
            .execute(&mut conn).await.unwrap();
        let budget = Arc::new(ByteBudget::new(100));
        assert!(
            journal
                .load_job("result", true, Arc::clone(&budget))
                .await
                .is_err()
        );
        assert_eq!(budget.used(), 0);
        conn.close().await.unwrap();
        journal.close().await;
    }

    #[tokio::test]
    async fn recovery_batches_preserve_order_payloads_and_attempts() {
        let config = config("batched-recovery");
        let (journal, _) = Journal::open(&config).await.unwrap();
        journal.close().await;
        let mut conn = connect(&config).await;
        let mut tx = conn.begin().await.unwrap();
        let mut expected = Vec::new();
        for i in (0..RECOVERY_BATCH * 2 + 37).rev() {
            let id = format!("job-{i:04}");
            let created = (i % 2) as u64;
            let mut spec = JobSpec::default();
            spec.demand.interface = format!("interface-{}", i % 3);
            spec.metadata.insert("ordinal".into(), i.to_string());
            if i % 3 != 0 {
                spec.inputs = vec![
                    Object::inline(vec![i as u8; 3]),
                    Object::inline(vec![0; 17]),
                    Object::Uri {
                        uri: format!("s3://input/{i}"),
                        metadata: [("type".into(), "blob".into())].into(),
                    },
                ];
                spec.params = Bytes::from(format!("params-{i}"));
            }
            apply_op(
                &mut tx,
                &JournalOp::Accept(Box::new(AcceptRecord {
                    job_id: id.clone(),
                    spec_hash: format!("hash-{i}"),
                    spec: Arc::new(spec.clone()),
                    max_attempts: 5,
                    created_at_ms: created,
                })),
            )
            .await
            .unwrap();
            apply_op(&mut tx, &start(&id, 1)).await.unwrap();
            if i % 19 == 0 {
                apply_op(
                    &mut tx,
                    &JournalOp::Terminal(Box::new(TerminalRecord {
                        job_id: id,
                        state: JobState::Cancelled,
                        outputs: Vec::new(),
                        error: None,
                        attempt_id: None,
                        worker_id: None,
                        winning_lease_id: None,
                        outcome_digest: None,
                        at_ms: 3,
                    })),
                )
                .await
                .unwrap();
            } else {
                expected.push((created, id, spec));
            }
        }
        tx.commit().await.unwrap();
        expected.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        let recovery = load_recovery(&mut conn, 7, TerminalRecovery::default())
            .await
            .unwrap();
        assert_eq!(recovery.generation, 7);
        assert_eq!(recovery.active.len(), expected.len());
        for (job, (created, id, spec)) in recovery.active.iter().zip(&expected) {
            assert_eq!(
                (&job.created_at_ms, &job.job_id, &job.spec),
                (created, id, spec)
            );
            assert_eq!(job.attempt_count, 1);
            assert_eq!(job.max_attempts, 5);
            assert!(job.outputs.is_empty());
        }
        sqlx::query("DELETE FROM journal_jobs")
            .execute(&mut conn)
            .await
            .unwrap();
        assert!(
            load_recovery(&mut conn, 8, TerminalRecovery::default())
                .await
                .unwrap()
                .active
                .is_empty()
        );
        conn.close().await.unwrap();
    }

    #[tokio::test]
    async fn batched_purge_deletes_only_old_terminal_jobs_and_objects() {
        let config = config("purge-batch");
        let journal = finished_fixture(&config).await;
        let mut conn = connect(&config).await;
        sqlx::query(
            "INSERT INTO journal_jobs(job_id, state, spec_hash, spec_json, max_attempts, created_at_ms, updated_at_ms)
             SELECT 'recent', 'failed', spec_hash, spec_json, max_attempts, 10, 1000 FROM journal_jobs WHERE job_id = 'result'",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO journal_jobs(job_id, state, spec_hash, spec_json, max_attempts, created_at_ms, updated_at_ms)
             SELECT 'still-queued', 'queued', spec_hash, spec_json, max_attempts, 1, 1 FROM journal_jobs WHERE job_id = 'result'",
        )
        .execute(&mut conn)
        .await
        .unwrap();

        assert_eq!(journal.purge(500).await.unwrap(), 1);
        assert_eq!(journal.purge(500).await.unwrap(), 0);
        let remaining: Vec<String> =
            sqlx::query_scalar("SELECT job_id FROM journal_jobs ORDER BY job_id")
                .fetch_all(&mut conn)
                .await
                .unwrap();
        assert_eq!(remaining, vec!["recent", "still-queued"]);
        let obj_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM journal_objects WHERE job_id = 'result'")
                .fetch_one(&mut conn)
                .await
                .unwrap();
        assert_eq!(obj_count, 0);
        conn.close().await.unwrap();
        journal.close().await;
    }

    #[tokio::test]
    async fn legacy_sqlite_migration_adds_and_backfills_namespace_column() {
        let cfg = config("ns-migrate");
        std::fs::create_dir_all(cfg.path.parent().unwrap()).unwrap();
        let options = SqliteConnectOptions::new()
            .filename(&cfg.path)
            .create_if_missing(true);
        let mut raw = SqliteConnection::connect_with(&options).await.unwrap();
        // Simulate pre-namespace schema without the namespace column.
        sqlx::query(
            "CREATE TABLE journal_jobs (
                job_id TEXT PRIMARY KEY,
                state TEXT NOT NULL,
                spec_hash TEXT NOT NULL,
                spec_json TEXT NOT NULL,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                error_json TEXT,
                winning_lease_id TEXT,
                result_digest TEXT,
                last_attempt_id TEXT,
                last_worker_id TEXT
            )",
        )
        .execute(&mut raw)
        .await
        .unwrap();
        let spec_json = serde_json::to_string(&StoredSpec {
            demand: Demand {
                interface: "echo".into(),
                ..Default::default()
            },
            policy: ExecutionPolicy::default(),
            metadata: Metadata::new(),
        })
        .unwrap();
        sqlx::query(
            "INSERT INTO journal_jobs(job_id, state, spec_hash, spec_json, max_attempts, created_at_ms, updated_at_ms)
             VALUES ('@ns:alpha:j1', 'succeeded', 'h1', ?, 1, 100, 101),
                    ('@ns:beta:j2', 'succeeded', 'h2', ?, 1, 102, 103)",
        )
        .bind(&spec_json)
        .bind(&spec_json)
        .execute(&mut raw)
        .await
        .unwrap();
        raw.close().await.unwrap();

        let (journal, _) = Journal::open(&cfg).await.unwrap();
        let alpha_jobs = journal
            .scan_jobs(0, 1000, None, Some("alpha"), 10)
            .await
            .unwrap();
        assert_eq!(alpha_jobs.len(), 1);
        assert_eq!(alpha_jobs[0].job_id, "@ns:alpha:j1");
        let beta_jobs = journal
            .scan_jobs(0, 1000, None, Some("beta"), 10)
            .await
            .unwrap();
        assert_eq!(beta_jobs.len(), 1);
        assert_eq!(beta_jobs[0].job_id, "@ns:beta:j2");
        journal.close().await;
    }

    #[tokio::test]
    async fn legacy_migration_succeeds_under_tight_max_bytes_and_purges_oldest_terminal_jobs() {
        let mut cfg = config("tight-max-bytes");
        std::fs::create_dir_all(cfg.path.parent().unwrap()).unwrap();
        let options = SqliteConnectOptions::new()
            .filename(&cfg.path)
            .create_if_missing(true);
        let mut raw = SqliteConnection::connect_with(&options).await.unwrap();
        sqlx::query(
            "CREATE TABLE journal_jobs (
                job_id TEXT PRIMARY KEY,
                state TEXT NOT NULL,
                spec_hash TEXT NOT NULL,
                spec_json TEXT NOT NULL,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                error_json TEXT,
                winning_lease_id TEXT,
                result_digest TEXT,
                last_attempt_id TEXT,
                last_worker_id TEXT
            )",
        )
        .execute(&mut raw)
        .await
        .unwrap();
        sqlx::query(
            "CREATE TABLE journal_objects (
                job_id TEXT NOT NULL,
                role TEXT NOT NULL,
                idx INTEGER NOT NULL,
                uri TEXT,
                content BLOB,
                metadata_json TEXT NOT NULL,
                PRIMARY KEY (job_id, role, idx)
            )",
        )
        .execute(&mut raw)
        .await
        .unwrap();
        let spec_json = serde_json::to_string(&StoredSpec {
            demand: Demand {
                interface: "echo".into(),
                ..Default::default()
            },
            policy: ExecutionPolicy::default(),
            metadata: Metadata::new(),
        })
        .unwrap();
        // Seed legacy DB with ~160 KiB of terminal payloads + scoped IDs, then open with a tight 128 KiB cap.
        for i in 0..16u64 {
            let job_id = if i == 0 {
                "@ns:alpha:j0".to_string()
            } else if i == 1 {
                "@ns:default:@ns:weird:id".to_string()
            } else {
                format!("legacy-{i:02}")
            };
            sqlx::query(
                "INSERT INTO journal_jobs(job_id, state, spec_hash, spec_json, max_attempts, created_at_ms, updated_at_ms)
                 VALUES (?, 'succeeded', 'h', ?, 1, ?, ?)",
            )
            .bind(&job_id)
            .bind(&spec_json)
            .bind((100 + i) as i64)
            .bind((1000 + i) as i64)
            .execute(&mut raw)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO journal_objects(job_id, role, idx, uri, content, metadata_json)
                 VALUES (?, 'output', 0, NULL, ?, '{}')",
            )
            .bind(&job_id)
            .bind(vec![b'x'; 10 * 1024])
            .execute(&mut raw)
            .await
            .unwrap();
        }
        raw.close().await.unwrap();

        cfg.max_bytes = Some(128 * 1024);
        let (journal, _) = Journal::open(&cfg).await.unwrap();
        // Single-SQL namespace backfill populated alpha and default properly despite tight max_bytes.
        let alpha = journal
            .scan_jobs(0, 1000, None, Some("alpha"), 10)
            .await
            .unwrap();
        assert_eq!(alpha.len(), 1);
        assert_eq!(alpha[0].job_id, "@ns:alpha:j0");

        // Purge with before_ms = 0 deletes nothing by age, but max_bytes cap evicts oldest terminal jobs.
        let evicted = journal.purge(0).await.unwrap();
        assert!(
            evicted > 0,
            "expected max_bytes purge to evict oldest terminal jobs"
        );
        let mut verify_conn = connect(&cfg).await;
        let used = db_used_bytes(&mut verify_conn, 4096).await.unwrap();
        assert!(
            used <= 128 * 1024 * MAX_BYTES_TARGET_PCT / 100,
            "expected used bytes ({used}) <= 85% of 128 KiB"
        );
        verify_conn.close().await.unwrap();

        // After eviction, new durable commits succeed cleanly under max_bytes.
        assert_eq!(
            commit(
                &journal,
                JournalOp::Accept(Box::new(AcceptRecord {
                    job_id: "fresh-after-purge".into(),
                    spec_hash: "hf".into(),
                    spec: Arc::new(JobSpec::default()),
                    max_attempts: 1,
                    created_at_ms: 2000,
                }))
            )
            .await,
            CommitOutcome::Committed
        );
        journal.close().await;
    }

    #[tokio::test]
    async fn sqlite_scan_job_metadata_paginates_past_250_rows() {
        use crate::runtime::Runtime;
        use crate::runtime::api::{JobScan, RuntimeConfig};

        let mut cfg = config("scan-260");
        cfg.full_sync = false;
        let (journal, _) = Journal::open(&cfg).await.unwrap();
        journal.close().await;

        let mut conn = connect(&cfg).await;
        let spec_json = serde_json::to_string(&StoredSpec {
            demand: Demand {
                interface: "echo".into(),
                ..Default::default()
            },
            policy: ExecutionPolicy::default(),
            metadata: Metadata::new(),
        })
        .unwrap();
        let mut tx = conn.begin().await.unwrap();
        for i in 0..260i64 {
            sqlx::query(
                "INSERT INTO journal_jobs(job_id, namespace, state, spec_hash, spec_json, max_attempts, created_at_ms, updated_at_ms)
                 VALUES (?, 'default', 'succeeded', 'h', ?, 1, ?, ?)",
            )
            .bind(format!("j-{i:03}"))
            .bind(&spec_json)
            .bind(1_000 + i)
            .bind(2_000 + i)
            .execute(&mut *tx)
            .await
            .unwrap();
        }
        tx.commit().await.unwrap();
        conn.close().await.unwrap();

        let runtime = Runtime::start(RuntimeConfig {
            journal: Some(cfg),
            ..Default::default()
        })
        .await
        .unwrap();
        let page1 = runtime
            .scan_job_metadata(JobScan {
                archived: true,
                from_ms: 500,
                to_ms: 5_000,
                limit: 250,
                cursor: None,
                namespace: None,
            })
            .await
            .unwrap();
        assert_eq!(page1.jobs.len(), 250);
        assert!(page1.next_page_token.is_some());
        let page2 = runtime
            .scan_job_metadata(JobScan {
                archived: true,
                from_ms: 500,
                to_ms: 5_000,
                limit: 250,
                cursor: page1.next_page_token,
                namespace: None,
            })
            .await
            .unwrap();
        assert_eq!(page2.jobs.len(), 10);
        assert!(page2.next_page_token.is_none());
        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn sqlite_worker_registry_upserts_replaces_forgets_and_recovers() {
        let cfg = config("worker_reg");
        let (journal, recovery) = Journal::open(&cfg).await.unwrap();
        assert!(recovery.workers.is_empty());

        let w1 = WorkerRecord {
            namespace: "default".into(),
            worker_id: "jetson-01".into(),
            pool: "edge".into(),
            interfaces: vec!["vision.detect.v1".into()],
            attributes: Metadata::from([("arch".into(), "arm64".into())]),
            total_capacity: crate::runtime::api::Capacity::from([("gpu".into(), 1)]),
            max_concurrency: 4,
            first_seen_ms: 1_000,
            last_seen_ms: 1_500,
            last_session_id: "sess-1".into(),
            last_connected_at_ms: 1_000,
            offline_since_ms: None,
            offline_reason: None,
        };
        let w2 = WorkerRecord {
            namespace: "tenant-a".into(),
            worker_id: "rk3588-02".into(),
            pool: "npu".into(),
            interfaces: vec!["vision.embed.v1".into()],
            max_concurrency: 2,
            first_seen_ms: 2_000,
            last_seen_ms: 2_500,
            last_session_id: "sess-2".into(),
            last_connected_at_ms: 2_000,
            offline_since_ms: Some(2_600),
            offline_reason: Some("disconnected".into()),
            ..Default::default()
        };
        assert_eq!(
            commit(&journal, JournalOp::WorkerUpsert(Box::new(w1.clone()))).await,
            CommitOutcome::Committed
        );
        assert_eq!(
            commit(&journal, JournalOp::WorkerUpsert(Box::new(w2.clone()))).await,
            CommitOutcome::Committed
        );

        let mut w1_offline = w1.clone();
        w1_offline.last_seen_ms = 3_000;
        w1_offline.offline_since_ms = Some(3_100);
        w1_offline.offline_reason = Some("worker session ended".into());
        assert_eq!(
            commit(
                &journal,
                JournalOp::WorkerUpsert(Box::new(w1_offline.clone()))
            )
            .await,
            CommitOutcome::Committed
        );

        assert_eq!(
            commit(
                &journal,
                JournalOp::WorkerForget {
                    namespace: "tenant-a".into(),
                    worker_id: "rk3588-02".into(),
                }
            )
            .await,
            CommitOutcome::Committed
        );
        // Forgetting a missing worker is idempotent.
        assert_eq!(
            commit(
                &journal,
                JournalOp::WorkerForget {
                    namespace: "tenant-a".into(),
                    worker_id: "rk3588-02".into(),
                }
            )
            .await,
            CommitOutcome::Committed
        );

        let mut verify_conn = connect(&cfg).await;
        assert!(
            verify(
                &mut verify_conn,
                &JournalOp::WorkerUpsert(Box::new(w1_offline.clone()))
            )
            .await
            .unwrap()
        );
        assert!(
            verify(
                &mut verify_conn,
                &JournalOp::WorkerForget {
                    namespace: "tenant-a".into(),
                    worker_id: "rk3588-02".into(),
                }
            )
            .await
            .unwrap()
        );
        verify_conn.close().await.unwrap();
        journal.close().await;

        let (reopened, rec2) = Journal::open(&cfg).await.unwrap();
        assert_eq!(rec2.workers, vec![w1_offline]);
        reopened.close().await;
    }

    #[tokio::test]
    async fn active_term_slot_expires_deadline_on_loss_and_relinquishes_late_renewal() {
        use std::sync::atomic::AtomicBool;

        // 1. RenewOutcome::Lost must immediately expire the local LeaseDeadline and signal loss.
        let slot = Arc::new(ActiveTermSlot::new());
        let lease = slot.spawn_lease_renewal(
            1,
            Duration::from_millis(200),
            Instant::now(),
            |_timeout| Box::pin(async { RenewOutcome::Lost }),
            || Box::pin(async {}),
        );
        let mut lost_rx = lease.lost();
        tokio::time::timeout(Duration::from_secs(2), lost_rx.changed())
            .await
            .expect("Lost outcome must signal lease loss")
            .unwrap();
        assert!(*lost_rx.borrow());
        assert!(lease.deadline().unwrap().is_expired());

        // 2. A Renewed reply arriving after local deadline expiry must trigger best-effort relinquish.
        let slot2 = Arc::new(ActiveTermSlot::new());
        let relinquished = Arc::new(AtomicBool::new(false));
        let rel_flag = Arc::clone(&relinquished);
        let (renew_started_tx, renew_started_rx) = oneshot::channel::<()>();
        let started_tx = Arc::new(Mutex::new(Some(renew_started_tx)));
        let (allow_renew_tx, allow_renew_rx) = oneshot::channel::<()>();
        let allow_rx = Arc::new(tokio::sync::Mutex::new(Some(allow_renew_rx)));
        let lease2 = slot2.spawn_lease_renewal(
            2,
            Duration::from_millis(200),
            Instant::now(),
            move |_timeout| {
                let started_tx = Arc::clone(&started_tx);
                let allow_rx = Arc::clone(&allow_rx);
                Box::pin(async move {
                    if let Some(tx) = started_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    if let Some(rx) = allow_rx.lock().await.take() {
                        let _ = rx.await;
                    }
                    RenewOutcome::Renewed
                })
            },
            move || {
                let rel_flag = Arc::clone(&rel_flag);
                Box::pin(async move {
                    rel_flag.store(true, Ordering::SeqCst);
                })
            },
        );
        let mut lost_rx2 = lease2.lost();
        // Wait until renewal is in flight, expire local deadline, then let renewal return Renewed.
        tokio::time::timeout(Duration::from_secs(2), renew_started_rx)
            .await
            .expect("renewal must start")
            .unwrap();
        lease2.deadline().unwrap().expire_now();
        let _ = allow_renew_tx.send(());
        tokio::time::timeout(Duration::from_secs(2), lost_rx2.changed())
            .await
            .expect("late renewal past local deadline must signal lease loss")
            .unwrap();
        assert!(*lost_rx2.borrow());
        assert!(relinquished.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn journal_queue_splits_duplicate_job_and_worker_keys_across_batches() {
        let batches: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));
        let batches_rec = Arc::clone(&batches);
        let (first_started_tx, first_started_rx) = oneshot::channel::<()>();
        let started_tx = Arc::new(Mutex::new(Some(first_started_tx)));
        let (gate_tx, gate_rx) = oneshot::channel::<()>();
        let gate = Arc::new(tokio::sync::Mutex::new(Some(gate_rx)));
        let queue = JournalQueue::spawn("Test", 16, 8, move |_term, ops| {
            let batches_rec = Arc::clone(&batches_rec);
            let started_tx = Arc::clone(&started_tx);
            let gate = Arc::clone(&gate);
            Box::pin(async move {
                if let Some(tx) = started_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = gate.lock().await.take() {
                    let _ = rx.await;
                }
                batches_rec.lock().unwrap().push(ops.len());
                None
            })
        });

        let w = WorkerRecord {
            namespace: "ns".into(),
            worker_id: "w1".into(),
            ..Default::default()
        };
        // Wait until the writer task has pulled r0 and blocked on gate before queueing r1..r3.
        let r0 = queue.enqueue(1, JournalOp::Probe).unwrap();
        tokio::time::timeout(Duration::from_secs(2), first_started_rx)
            .await
            .expect("writer must pick up first op")
            .unwrap();
        let r1 = queue
            .enqueue(1, JournalOp::WorkerUpsert(Box::new(w.clone())))
            .unwrap();
        let r2 = queue
            .enqueue(
                1,
                JournalOp::WorkerForget {
                    namespace: "ns".into(),
                    worker_id: "w1".into(),
                },
            )
            .unwrap();
        let r3 = queue.enqueue(1, start("job-1", 1)).unwrap();
        let _ = gate_tx.send(());

        for r in [r0, r1, r2, r3] {
            assert_eq!(r.await.unwrap(), CommitOutcome::Committed);
        }
        queue.close(None, Duration::from_secs(2)).await;

        // Batch 1 is [Probe];
        // Batch 2 is [WorkerUpsert(ns,w1)] (stopped before duplicate WorkerForget(ns,w1));
        // Batch 3 is [WorkerForget(ns,w1), AttemptStart(job-1)].
        let recorded = batches.lock().unwrap().clone();
        assert_eq!(recorded, vec![1, 1, 2]);
        assert_eq!(queue.stats().committed_ops, 4);
        assert_eq!(queue.stats().committed_batches, 3);
    }
}
