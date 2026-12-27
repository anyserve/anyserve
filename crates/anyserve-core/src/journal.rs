//! SQLite journal and shared lease/batching abstractions for durable jobs.

mod sqlite_writer;

use std::borrow::Cow;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use ahash::AHashSet;
use anyhow::{Context, Result, anyhow};
use bytes::Bytes;
use fs2::FileExt;
use futures::TryStreamExt;
use libsqlite3_sys as ffi;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sqlx::sqlite::{
    LockedSqliteHandle, SqliteConnectOptions, SqliteConnection, SqliteJournalMode, SqlitePool,
    SqlitePoolOptions, SqliteSynchronous,
};
use sqlx::{Connection, QueryBuilder, Row, Sqlite};
use tokio::sync::{Notify, mpsc, oneshot, watch};

use crate::error::RuntimeError;
use crate::runtime::api::{
    Demand, ErrorInfo, ExecutionPolicy, INSPECTION_PREVIEW_BYTES, JobSpec, JobState, JournalConfig,
    JournalStats, Metadata, Object, ObjectPreview, WorkerRecord,
};
use crate::runtime::events::{ByteBudget, Permit, budgeted_bytes};

pub(crate) type BoxFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
pub(crate) type StoredJobPreview = (StoredJob, Vec<ObjectPreview>);
type RelinquishFn = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send + Sync>;

static MONOTONIC_EPOCH: OnceLock<Instant> = OnceLock::new();

fn monotonic_nanos(at: Instant) -> u64 {
    let origin = *MONOTONIC_EPOCH.get_or_init(Instant::now);
    u64::try_from(at.saturating_duration_since(origin).as_nanos())
        .unwrap_or(u64::MAX)
        .max(1)
}

#[cfg(target_os = "linux")]
pub(crate) fn lease_clock_nanos() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    if unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut ts) } == 0 {
        let secs = u64::try_from(ts.tv_sec).unwrap_or(0);
        let nanos = u64::try_from(ts.tv_nsec).unwrap_or(0);
        secs.saturating_mul(1_000_000_000).saturating_add(nanos)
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

pub(crate) fn lease_safety_margin(lease_duration: Duration) -> Duration {
    let ms = (lease_duration.as_millis() as u64 / 10).clamp(50, 1_000);
    Duration::from_millis(ms).min(lease_duration / 2)
}

/// Lock-free shared monotonic lease deadline checked on control-plane hot paths.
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
        let callback = self.relinquish.lock().take();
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
}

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
        if let Some(active) = self.inner.lock().as_ref()
            && active.term == term
        {
            active.lost_tx.send_replace(true);
        }
    }

    #[cfg(test)]
    pub(crate) fn set_pause_renewal(&self, paused: bool) {
        self.pause_renewal.store(paused, Ordering::SeqCst);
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
        *self.inner.lock() = Some(ActiveTerm {
            term,
            lost_tx: lost_tx.clone(),
        });

        let effective_lease = lease_duration.saturating_sub(lease_safety_margin(lease_duration));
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
            let expire_and_lose = |d: &LeaseDeadline, tx: &watch::Sender<bool>| {
                d.expire_now();
                tx.send_replace(true);
            };
            loop {
                #[cfg(test)]
                if pause_slot.pause_renewal.load(Ordering::Acquire) {
                    tokio::select! {
                        res = stop.changed() => if res.is_err() || *stop.borrow() { return; },
                        _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                    }
                    continue;
                }
                let sleep_until = confirmed_until.min(Instant::now() + renew_every);
                tokio::select! {
                    res = stop.changed() => if res.is_err() || *stop.borrow() { return; },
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
                    let outcome = tokio::time::timeout(req_timeout, renew(req_timeout))
                        .await
                        .unwrap_or_else(|_| RenewOutcome::Retry("lease renewal timed out".into()));
                    match outcome {
                        RenewOutcome::Renewed => {
                            if !loop_deadline.is_expired()
                                && lease_clock_nanos()
                                    < started_ns.saturating_add(effective_lease_ns)
                                && Instant::now() < confirmed_until
                            {
                                confirmed_until = attempt_started + effective_lease;
                                loop_deadline.extend_from_nanos(started_ns, effective_lease);
                                consecutive_failures = 0;
                                break;
                            }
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
                                tracing::error!(consecutive_failures, error = %err, "lease renewal failed past expiration");
                                expire_and_lose(&loop_deadline, &lost_tx);
                                return;
                            }
                            tracing::warn!(consecutive_failures, error = %err, "lease renewal failed; retrying");
                            let delay = confirmed_until
                                .saturating_duration_since(now)
                                .min(Duration::from_millis(50));
                            tokio::select! {
                                res = stop.changed() => if res.is_err() || *stop.borrow() { return; },
                                _ = tokio::time::sleep(delay) => {}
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
            let mut stats = self.stats.lock();
            stats.committed_batches += 1;
            stats.committed_ops += committed;
            stats.last_batch_size = batch_len;
            stats.last_commit_micros = elapsed.as_micros() as u64;
        }
        self.dec_pending(batch_len);
    }

    pub(crate) fn snapshot(&self) -> JournalStats {
        let mut stats = self.stats.lock().clone();
        stats.pending_ops = self.pending.load(Ordering::Relaxed);
        stats
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum OpBatchKeyRef<'a> {
    Job(&'a str),
    Worker(&'a str, &'a str),
}

pub(crate) fn op_batch_key_ref(op: &JournalOp) -> Option<OpBatchKeyRef<'_>> {
    match op {
        JournalOp::Accept(r) => Some(OpBatchKeyRef::Job(&r.job_id)),
        JournalOp::AttemptStart(r) => Some(OpBatchKeyRef::Job(&r.job_id)),
        JournalOp::Terminal(r) => Some(OpBatchKeyRef::Job(&r.job_id)),
        JournalOp::WorkerUpsert(r) => Some(OpBatchKeyRef::Worker(&r.namespace, &r.worker_id)),
        JournalOp::WorkerForget {
            namespace,
            worker_id,
        } => Some(OpBatchKeyRef::Worker(namespace, worker_id)),
        JournalOp::Probe => None,
    }
}

const BATCH_KEY_LINEAR_LIMIT: usize = 16;

pub(crate) struct BatchKeyIndex {
    hashes: AHashSet<u64>,
    populated: bool,
}

impl BatchKeyIndex {
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            hashes: if capacity > BATCH_KEY_LINEAR_LIMIT {
                AHashSet::with_capacity(capacity)
            } else {
                AHashSet::new()
            },
            populated: false,
        }
    }

    pub(crate) fn clear(&mut self) {
        if self.populated {
            self.hashes.clear();
            self.populated = false;
        }
    }

    #[inline]
    fn hash_key(&self, key: OpBatchKeyRef<'_>) -> u64 {
        self.hashes.hasher().hash_one(key)
    }

    pub(crate) fn try_admit(&mut self, existing_ops: &[JournalOp], candidate: &JournalOp) -> bool {
        let Some(key) = op_batch_key_ref(candidate) else {
            return true;
        };
        if !self.populated && existing_ops.len() <= BATCH_KEY_LINEAR_LIMIT {
            return !existing_ops
                .iter()
                .any(|e| op_batch_key_ref(e) == Some(key));
        }
        if !self.populated {
            for e in existing_ops {
                if let Some(k) = op_batch_key_ref(e) {
                    let h = self.hash_key(k);
                    self.hashes.insert(h);
                }
            }
            self.populated = true;
        }
        let h = self.hash_key(key);
        if !self.hashes.insert(h)
            && existing_ops
                .iter()
                .any(|e| op_batch_key_ref(e) == Some(key))
        {
            return false;
        }
        true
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
        Some(list) => list
            .iter()
            .filter(|o| **o == CommitOutcome::Committed)
            .count() as u64,
    };
    metrics.record_batch(batch_len, committed, elapsed);
    match outcomes {
        None => {
            for reply in replies {
                let _ = reply.send(CommitOutcome::Committed);
            }
        }
        Some(list) => {
            for (reply, outcome) in replies.into_iter().zip(list) {
                let _ = reply.send(outcome);
            }
        }
    }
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
            .and_then(|mut list| list.pop())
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
    seen_keys: &mut BatchKeyIndex,
    max_batch: usize,
) -> (
    Vec<JournalOp>,
    Vec<oneshot::Sender<CommitOutcome>>,
    Option<WriteRequest>,
) {
    seen_keys.clear();
    let mut ops = vec![first_op];
    let mut replies = vec![first_reply];
    let mut deferred = None;
    while ops.len() < max_batch {
        match rx.try_recv() {
            Ok(WriteRequest::Op { term, op, reply }) => {
                if term != first_term || !seen_keys.try_admit(&ops, &op) {
                    deferred = Some(WriteRequest::Op { term, op, reply });
                    break;
                }
                ops.push(op);
                replies.push(reply);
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
            let mut seen_keys = BatchKeyIndex::with_capacity(max_batch);
            let mut closing = false;
            let mut close_replies = Vec::new();
            loop {
                let next = deferred
                    .take()
                    .or_else(|| if closing { rx.try_recv().ok() } else { None });
                let req = match next {
                    Some(req) => req,
                    None if closing => break,
                    None => match rx.recv().await {
                        Some(req) => req,
                        None => break,
                    },
                };
                match req {
                    WriteRequest::Close { reply } => {
                        if !closing {
                            closing = true;
                            rx.close();
                        }
                        close_replies.push(reply);
                    }
                    WriteRequest::Op { term, op, reply } => {
                        let (ops, replies, next_deferred) = drain_term_op_batch(
                            term,
                            op,
                            reply,
                            &mut rx,
                            &mut seen_keys,
                            max_batch,
                        );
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
            for reply in close_replies {
                let _ = reply.send(());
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
            Some(t) => tokio::time::timeout(t, self.tx.send(WriteRequest::Close { reply }))
                .await
                .is_ok_and(|res| res.is_ok()),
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

pub(crate) trait JournalBackend: Send + Sync {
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
                        if changed.is_err() || *stop.borrow() { return Ok(None); }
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

    fn supports_accept_and_start(&self) -> bool {
        false
    }

    fn supports_cluster_settings(&self) -> bool {
        false
    }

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
    WorkerUpsert(Box<WorkerRecord>),
    WorkerForget {
        namespace: String,
        worker_id: String,
    },
    Probe,
}

#[derive(Clone, Debug)]
pub(crate) struct InitialAttempt {
    pub attempt_id: String,
    pub worker_id: String,
}

#[derive(Debug)]
pub(crate) struct AcceptRecord {
    pub job_id: String,
    pub spec_hash: String,
    pub spec: Arc<JobSpec>,
    pub max_attempts: u32,
    pub created_at_ms: u64,
    pub initial_attempt: Option<InitialAttempt>,
}

#[derive(Debug)]
pub(crate) struct AttemptStartRecord {
    pub job_id: String,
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
    pub outcome_digest: Option<String>,
    pub at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CommitOutcome {
    Committed,
    Fenced(String),
    RolledBack(String),
    Unknown(String),
}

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
    pub active: Vec<StoredJob>,
    pub terminal: Vec<StoredJob>,
    pub workers: Vec<WorkerRecord>,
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

/// Registers `anyserve_object_prefix(rowid)` using incremental BLOB I/O so
/// previews never materialize full SQLite BLOBs.
fn register_preview_udf(handle: &mut LockedSqliteHandle<'_>) -> Result<(), sqlx::Error> {
    let code = unsafe {
        ffi::sqlite3_create_function_v2(
            handle.as_raw_handle().as_ptr(),
            c"anyserve_object_prefix".as_ptr(),
            1,
            ffi::SQLITE_UTF8 | ffi::SQLITE_DIRECTONLY,
            std::ptr::null_mut(),
            Some(read_blob_prefix),
            None,
            None,
            None,
        )
    };
    if code != ffi::SQLITE_OK {
        return Err(sqlx::Error::Protocol(format!(
            "register journal preview: SQLite error {code}"
        )));
    }
    Ok(())
}

unsafe extern "C" fn read_blob_prefix(
    context: *mut ffi::sqlite3_context,
    _argc: i32,
    argv: *mut *mut ffi::sqlite3_value,
) {
    unsafe {
        let db = ffi::sqlite3_context_db_handle(context);
        let rowid = ffi::sqlite3_value_int64(*argv);
        let mut blob = std::ptr::null_mut();
        let code = ffi::sqlite3_blob_open(
            db,
            c"main".as_ptr(),
            c"journal_objects".as_ptr(),
            c"content".as_ptr(),
            rowid,
            0,
            &mut blob,
        );
        if code != ffi::SQLITE_OK {
            ffi::sqlite3_result_error_code(context, code);
            return;
        }
        let mut buffer = [0u8; INSPECTION_PREVIEW_BYTES];
        let size = ffi::sqlite3_blob_bytes(blob).min(INSPECTION_PREVIEW_BYTES as i32);
        let read = ffi::sqlite3_blob_read(blob, buffer.as_mut_ptr().cast(), size, 0);
        let close = ffi::sqlite3_blob_close(blob);
        if read != ffi::SQLITE_OK {
            ffi::sqlite3_result_error_code(context, read);
        } else if close != ffi::SQLITE_OK {
            ffi::sqlite3_result_error_code(context, close);
        } else {
            ffi::sqlite3_result_blob(
                context,
                buffer.as_ptr().cast(),
                size,
                ffi::SQLITE_TRANSIENT(),
            );
        }
    }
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
    "CREATE INDEX IF NOT EXISTS journal_large_outputs_preview
        ON journal_objects(job_id, idx, uri, metadata_json, length(content))
        WHERE role = 'output' AND uri IS NULL AND length(content) > 4096",
    "CREATE TABLE IF NOT EXISTS journal_workers (
        namespace TEXT NOT NULL,
        worker_id TEXT NOT NULL,
        record_json TEXT NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        PRIMARY KEY (namespace, worker_id)
    )",
];

pub(crate) const MAX_RECOVERED_WORKERS: i64 = 20_000;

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

pub(crate) struct SqliteJournal {
    writer: sqlite_writer::SqliteWriter,
    read_pool: SqlitePool,
    metrics: Arc<BatchMetrics>,
    max_bytes: Option<u64>,
    checkpoint_stop: watch::Sender<bool>,
    checkpoint_notify: Arc<Notify>,
    checkpoint_task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    term: u64,
    initial: Mutex<Option<Recovery>>,
}

impl Drop for SqliteJournal {
    fn drop(&mut self) {
        let _ = self.checkpoint_stop.send_replace(true);
        self.checkpoint_notify.notify_one();
    }
}

impl SqliteJournal {
    pub(crate) async fn open_with_recovery(
        config: &JournalConfig,
        terminal_recovery: TerminalRecovery,
    ) -> Result<Arc<dyn JournalBackend>> {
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
            .pragma("wal_autocheckpoint", "0");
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
        let _ = conn.close().await;

        let read_pool = SqlitePoolOptions::new()
            .max_connections(4)
            .after_connect(|connection, _| {
                Box::pin(async move { register_preview_udf(&mut connection.lock_handle().await?) })
            })
            .connect_with(options.clone().create_if_missing(false))
            .await
            .context("open journal read pool")?;

        let metrics = Arc::new(BatchMetrics::default());
        let checkpoint_notify = Arc::new(Notify::new());
        let (checkpoint_stop, mut checkpoint_stop_rx) = watch::channel(false);
        let writer = sqlite_writer::SqliteWriter::spawn(
            sqlite_writer::SqliteWriterConfig {
                path: config.path.clone(),
                full_sync: config.full_sync,
                queue_capacity: config.queue_capacity.max(1),
                max_batch: config.max_batch.max(1),
                max_bytes: config.max_bytes,
                page_size,
            },
            Arc::clone(&metrics),
            Arc::clone(&checkpoint_notify),
            lock,
        )?;
        let cp_pool = read_pool.clone();
        let cp_notify = Arc::clone(&checkpoint_notify);
        let checkpoint_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cp_notify.notified() => {}
                    res = checkpoint_stop_rx.changed() => if res.is_err() || *checkpoint_stop_rx.borrow() { return; },
                }
                if *checkpoint_stop_rx.borrow() {
                    return;
                }
                let _ = sqlx::query("PRAGMA wal_checkpoint(PASSIVE)")
                    .execute(&cp_pool)
                    .await;
            }
        });
        let term = recovery.generation;
        Ok(Arc::new(Self {
            writer,
            read_pool,
            metrics,
            max_bytes: config.max_bytes,
            checkpoint_stop,
            checkpoint_notify,
            checkpoint_task: tokio::sync::Mutex::new(Some(checkpoint_task)),
            term,
            initial: Mutex::new(Some(recovery)),
        }))
    }
}

impl JournalBackend for SqliteJournal {
    fn try_acquire_leadership(&self) -> BoxFuture<'_, Result<Option<Leadership>>> {
        let recovery = self.initial.lock().take();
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
        self.writer.enqueue(op)
    }

    fn spec_hash<'a>(&'a self, job_id: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        Box::pin(async move {
            sqlx::query_scalar("SELECT spec_hash FROM journal_jobs WHERE job_id = ?")
                .bind(job_id)
                .fetch_optional(&self.read_pool)
                .await
                .context("look up journal job")
        })
    }

    fn receipt<'a>(&'a self, lease_id: &'a str) -> BoxFuture<'a, Result<Option<(String, String)>>> {
        Box::pin(async move {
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
        })
    }

    fn load_job<'a>(
        &'a self,
        job_id: &'a str,
        include_outputs: bool,
        result_budget: Arc<ByteBudget>,
    ) -> BoxFuture<'a, Result<Option<StoredJob>>> {
        Box::pin(async move {
            let mut conn = self.read_pool.acquire().await.context("journal read")?;
            if !include_outputs {
                return load_job_record(&mut conn, job_id).await;
            }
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
        })
    }

    fn load_job_preview<'a>(
        &'a self,
        job_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<StoredJobPreview>>> {
        Box::pin(async move {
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
                    let size_bytes = matches!(prefix, Object::Inline { .. })
                        .then(|| {
                            usize::try_from(row.try_get::<i64, _>("size_bytes")?)
                                .context("preview size")
                        })
                        .transpose()?;
                    outputs.push(ObjectPreview { prefix, size_bytes });
                }
            }
            tx.commit().await.context("finish journal preview")?;
            Ok(Some((job, outputs)))
        })
    }

    fn scan_jobs<'a>(
        &'a self,
        from_ms: u64,
        to_ms: u64,
        before: Option<(u64, String)>,
        namespace: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<StoredJob>>> {
        Box::pin(async move {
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
                    if let Some(expected_ns) = namespace
                        && crate::runtime::identity::decode_scoped_id(&job.job_id).0 != expected_ns
                    {
                        continue;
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
        })
    }

    fn purge<'a>(&'a self, term: u64, before_ms: u64) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            if term != self.term {
                return Err(anyhow!("stale SQLite term {term}"));
            }
            let mut removed = 0;
            loop {
                let batch = self.writer.purge_age(before_ms).await?;
                removed += batch;
                if batch < sqlite_writer::PURGE_BATCH {
                    break;
                }
            }
            if self.max_bytes.is_some() {
                loop {
                    let batch = self.writer.purge_over_cap().await?;
                    removed += batch;
                    if batch == 0 {
                        break;
                    }
                }
            }
            Ok(removed)
        })
    }

    fn stats(&self) -> JournalStats {
        self.metrics.snapshot()
    }

    fn supports_accept_and_start(&self) -> bool {
        true
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.checkpoint_stop.send_replace(true);
            self.checkpoint_notify.notify_one();
            if let Some(handle) = self.checkpoint_task.lock().await.take() {
                let _ = handle.await;
            }
            self.read_pool.close().await;
            self.writer.close().await;
        })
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

async fn migrate_namespace_column(conn: &mut SqliteConnection) -> Result<()> {
    let has_namespace = sqlx::query("PRAGMA table_info(journal_jobs)")
        .fetch_all(&mut *conn)
        .await
        .context("inspect journal_jobs columns")?
        .iter()
        .any(|row| {
            row.try_get::<String, _>("name")
                .is_ok_and(|n| n == "namespace")
        });
    if !has_namespace {
        let mut tx = conn.begin().await.context("begin namespace migration tx")?;
        sqlx::query(
            "ALTER TABLE journal_jobs ADD COLUMN namespace TEXT NOT NULL DEFAULT 'default'",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE journal_jobs
             SET namespace = substr(job_id, 5, instr(substr(job_id, 5), ':') - 1)
             WHERE job_id GLOB '@ns:*:*' AND instr(substr(job_id, 5), ':') > 1",
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
    }
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS journal_jobs_ns_history
         ON journal_jobs(namespace, created_at_ms, job_id)
         WHERE state IN ('succeeded', 'failed', 'cancelled')",
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

async fn next_generation(conn: &mut SqliteConnection) -> Result<u64> {
    let mut tx = conn.begin().await?;
    sqlx::query(
        "INSERT INTO journal_meta (key, value) VALUES ('generation', 1)
         ON CONFLICT(key) DO UPDATE SET value = value + 1",
    )
    .execute(&mut *tx)
    .await?;
    let generation: i64 =
        sqlx::query_scalar("SELECT value FROM journal_meta WHERE key = 'generation'")
            .fetch_one(&mut *tx)
            .await?;
    tx.commit().await?;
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
        let positions: HashMap<String, usize> = batch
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
        let query = objects.build();
        let mut stream = query.fetch(&mut *conn);
        while let Some(row) = stream.try_next().await? {
            attach_recovery_object(&mut batch, &positions, &row)?;
        }
        let last = batch.last().expect("nonempty batch");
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
        let rows = query.build().fetch_all(&mut *conn).await?;
        terminal = rows.iter().map(job_from_row).collect::<Result<_>>()?;
        terminal.reverse();
    }
    let worker_rows: Vec<String> = sqlx::query_scalar(
        "SELECT record_json FROM journal_workers ORDER BY updated_at_ms DESC LIMIT ?",
    )
    .bind(MAX_RECOVERED_WORKERS)
    .fetch_all(&mut *conn)
    .await?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sqlite_journal_round_trip_preview_purge_and_lock() {
        let dir = std::env::temp_dir().join(format!("anyserve-j-{}", uuid::Uuid::new_v4()));
        let path = dir.join("journal.sqlite");
        let cfg = JournalConfig::new(&path);

        let j = SqliteJournal::open_with_recovery(&cfg, TerminalRecovery::default())
            .await
            .unwrap();
        // Exclusive lock prevents second process from opening the same journal.
        assert!(
            SqliteJournal::open_with_recovery(&cfg, TerminalRecovery::default())
                .await
                .is_err()
        );
        let leader = j.try_acquire_leadership().await.unwrap().unwrap();
        assert_eq!(leader.term, 1);

        let mut spec = JobSpec::default();
        spec.demand.interface = "demo".into();
        spec.inputs.push(Object::inline(Bytes::from_static(b"in")));
        spec.params = Bytes::from_static(b"p");
        let r1 = j
            .enqueue(
                leader.term,
                JournalOp::Accept(Box::new(AcceptRecord {
                    job_id: "j1".into(),
                    spec_hash: "h1".into(),
                    spec: Arc::new(spec),
                    max_attempts: 3,
                    created_at_ms: 100,
                    initial_attempt: None,
                })),
            )
            .unwrap()
            .await
            .unwrap();
        assert_eq!(r1, CommitOutcome::Committed);
        let big = vec![b'z'; INSPECTION_PREVIEW_BYTES + 128];
        let r2 = j
            .enqueue(
                leader.term,
                JournalOp::Terminal(Box::new(TerminalRecord {
                    job_id: "j1".into(),
                    state: JobState::Succeeded,
                    outputs: vec![Object::inline(Bytes::from(big))],
                    error: None,
                    attempt_id: Some("a1".into()),
                    worker_id: Some("w1".into()),
                    winning_lease_id: Some("l1".into()),
                    outcome_digest: Some("d1".into()),
                    at_ms: 200,
                })),
            )
            .unwrap()
            .await
            .unwrap();
        assert_eq!(r2, CommitOutcome::Committed);

        assert_eq!(
            j.receipt("l1").await.unwrap(),
            Some(("j1".into(), "d1".into()))
        );
        let (_, previews) = j.load_job_preview("j1").await.unwrap().unwrap();
        assert_eq!(previews.len(), 1);
        assert_eq!(previews[0].size_bytes, Some(INSPECTION_PREVIEW_BYTES + 128));
        assert_eq!(previews[0].prefix.inline_len(), INSPECTION_PREVIEW_BYTES);

        assert_eq!(j.purge(leader.term, 300).await.unwrap(), 1);
        assert!(j.spec_hash("j1").await.unwrap().is_none());
        j.close().await;

        let j2 = SqliteJournal::open_with_recovery(&cfg, TerminalRecovery::default())
            .await
            .unwrap();
        assert_eq!(j2.try_acquire_leadership().await.unwrap().unwrap().term, 2);
        j2.close().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
