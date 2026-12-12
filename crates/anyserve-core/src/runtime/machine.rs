//! The single execution state machine. Every transition runs under the runtime
//! lock and performs only non-blocking side effects: sending to worker
//! sessions, appending to event logs, scheduling timers and queueing journal
//! commits. Commit results come back through continuations owned by the
//! runtime, never through the RPC that caused them.

use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use ahash::AHashSet;
use anyserve_proto::v2 as pb;
use bytes::Bytes;
use uuid::Uuid;

use super::api::{
    Durability, ErrorInfo, EventKind, InterfacePolicy, JobSpec, JobState, JournalHealth, PoolTier,
    codes,
};
use super::events::{FinishedData, JobLog, LogSubscription, Permit};
use super::identity::{decode_scoped_id, hex};
use super::input::InputLog;
use super::state::{
    Attempt, AttemptStream, DeferredAssign, DeferredControlMsg, DeferredSend, FinishStatus, Job,
    JobInit, JobMeta, JobPayload, JobWaiter, Lease, LeaseDigest, OneOrMany, Phase, QueueKey,
    Session, State, TerminalPlan, namespace_cow,
};
use super::{Inner, JournalStatus, TimerKey};
use crate::error::RuntimeError;
use crate::journal::{
    AcceptRecord, AttemptStartRecord, CommitOutcome, InitialAttempt, JournalOp, TerminalRecord,
};
use crate::sharding::encode_lease_id;

/// Jobs examined per interface on each dispatch pass.
const DISPATCH_SCAN: usize = 256;
/// Delay before retrying work after a journal rollback.
const ROLLBACK_RETRY_MS: u64 = 1_000;
/// Terminal jobs past their retention evicted per maintenance pass, so one
/// pass never holds the lock for a whole backlog.
const MAINTENANCE_EVICTIONS: usize = 1_024;

/// Milliseconds of `duration`, saturating instead of wrapping.
pub(crate) fn ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

struct FastUuidRng {
    s: [u64; 4],
    last_ms: u64,
    seq: u16,
}

impl FastUuidRng {
    fn seeded() -> Self {
        let a = Uuid::new_v4().into_bytes();
        let b = Uuid::new_v4().into_bytes();
        let mut s = [
            u64::from_le_bytes(a[0..8].try_into().expect("8 bytes")),
            u64::from_le_bytes(a[8..16].try_into().expect("8 bytes")),
            u64::from_le_bytes(b[0..8].try_into().expect("8 bytes")),
            u64::from_le_bytes(b[8..16].try_into().expect("8 bytes")),
        ];
        if s == [0; 4] {
            s = [
                0x9E37_79B9_7F4A_7C15,
                0xBF58_476D_1CE4_E5B9,
                0x94D0_49BB_1331_11EB,
                0x5DEE_CE66_D1CE_4E5B,
            ];
        }
        Self {
            s,
            last_ms: 0,
            seq: 0,
        }
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        let result = self.s[0]
            .wrapping_add(self.s[3])
            .rotate_left(23)
            .wrapping_add(self.s[0]);
        let t = self.s[1] << 17;
        self.s[2] ^= self.s[0];
        self.s[3] ^= self.s[1];
        self.s[1] ^= self.s[2];
        self.s[0] ^= self.s[3];
        self.s[2] ^= t;
        self.s[3] = self.s[3].rotate_left(45);
        result
    }

    #[inline]
    fn next_uuid_buf_at(&mut self, now_ms: u64) -> [u8; 36] {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        const POS: [usize; 16] = [0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34];
        let ms = now_ms & 0x0000_FFFF_FFFF_FFFF;
        if ms > self.last_ms {
            self.last_ms = ms;
            self.seq = (self.next_u64() & 0x03ff) as u16;
        } else {
            self.seq = (self.seq + 1) & 0x0fff;
            if self.seq == 0 {
                self.last_ms = (self.last_ms + 1) & 0x0000_FFFF_FFFF_FFFF;
            }
        }
        let mut bytes = [0u8; 16];
        bytes[0..6].copy_from_slice(&self.last_ms.to_be_bytes()[2..8]);
        bytes[6] = 0x70 | ((self.seq >> 8) as u8 & 0x0f);
        bytes[7] = (self.seq & 0xff) as u8;
        bytes[8..16].copy_from_slice(&self.next_u64().to_le_bytes());
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        let mut out = [b'-'; 36];
        for (i, &byte) in bytes.iter().enumerate() {
            let p = POS[i];
            out[p] = HEX[(byte >> 4) as usize];
            out[p + 1] = HEX[(byte & 0x0f) as usize];
        }
        out
    }
}

thread_local! {
    static FAST_UUID_RNG: RefCell<FastUuidRng> = RefCell::new(FastUuidRng::seeded());
}

fn with_uuid_str_at<R>(now_ms: u64, f: impl FnOnce(&str) -> R) -> R {
    let buf = FAST_UUID_RNG.with(|rng| rng.borrow_mut().next_uuid_buf_at(now_ms));
    let s = std::str::from_utf8(&buf).expect("UUID hex bytes are ASCII");
    f(s)
}

pub(crate) fn new_id() -> String {
    with_uuid_str_at(crate::now_ms(), str::to_owned)
}

pub(crate) fn new_id_arc() -> Arc<str> {
    new_id_arc_at(crate::now_ms())
}

pub(crate) fn new_id_arc_at(now_ms: u64) -> Arc<str> {
    with_uuid_str_at(now_ms, |s| Arc::from(s))
}

pub(crate) fn new_lease_id(inner: &Inner) -> Arc<str> {
    new_lease_id_at(inner, crate::now_ms())
}

pub(crate) fn new_lease_id_at(inner: &Inner, now_ms: u64) -> Arc<str> {
    match inner.postgres_config().filter(|pg| pg.shard_count > 1) {
        Some(postgres) => with_uuid_str_at(now_ms, |raw| {
            Arc::from(encode_lease_id(postgres.shard_id, raw))
        }),
        None => new_id_arc_at(now_ms),
    }
}

fn spec_payload_bytes(spec: &JobSpec) -> u64 {
    spec.inputs
        .iter()
        .map(|o| o.inline_len() as u64)
        .sum::<u64>()
        + spec.params.len() as u64
}

pub(crate) fn to_proto_map<V: Clone>(map: &BTreeMap<String, V>) -> HashMap<String, V> {
    map.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

fn notify_job_waiters(waiters: &mut Vec<JobWaiter>, job: &Job) {
    if waiters.is_empty() {
        return;
    }
    if waiters.len() == 1 {
        let _ = waiters.pop().expect("non-empty").send(Ok(job.view(false)));
        return;
    }
    let view = job.view(false);
    for waiter in waiters.drain(..) {
        let _ = waiter.send(Ok(view.clone()));
    }
}

impl Inner {
    pub(crate) fn set_journal_status(&self, next: JournalStatus) {
        let mut status = self.journal_status.lock();
        self.journal_healthy.store(
            matches!(next, JournalStatus::Healthy),
            std::sync::atomic::Ordering::Release,
        );
        *status = next;
    }

    pub(crate) fn journal_writable(&self) -> bool {
        self.journal_healthy
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn journal_health(&self) -> JournalHealth {
        match &*self.journal_status.lock() {
            JournalStatus::Disabled => JournalHealth::Disabled,
            JournalStatus::Healthy => JournalHealth::Healthy,
            JournalStatus::Degraded(reason) | JournalStatus::Failed(reason) => {
                JournalHealth::Unavailable(reason.clone())
            }
        }
    }

    fn record_commit(&self, outcome: &CommitOutcome) {
        if matches!(outcome, CommitOutcome::Committed)
            && self
                .journal_healthy
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return;
        }
        if let CommitOutcome::Fenced(reason) = outcome {
            self.mark_lease_lost(reason);
            return;
        }
        let mut status = self.journal_status.lock();
        match outcome {
            CommitOutcome::Fenced(_) => unreachable!(),
            CommitOutcome::Committed => {
                if matches!(*status, JournalStatus::Degraded(_)) {
                    tracing::info!("journal writes succeed again");
                    self.journal_healthy
                        .store(true, std::sync::atomic::Ordering::Release);
                    *status = JournalStatus::Healthy;
                    // Durable jobs were held back from dispatch meanwhile.
                    self.timers.schedule(crate::now_ms(), TimerKey::Dispatch);
                }
            }
            CommitOutcome::RolledBack(reason) => {
                if !matches!(*status, JournalStatus::Failed(_)) {
                    tracing::warn!(reason = %reason, "journal commit rolled back");
                    self.journal_healthy
                        .store(false, std::sync::atomic::Ordering::Release);
                    *status = JournalStatus::Degraded(reason.clone());
                }
            }
            CommitOutcome::Unknown(reason) => {
                tracing::error!(
                    reason = %reason,
                    "journal commit outcome unknown; durable work stops until restart"
                );
                self.journal_healthy
                    .store(false, std::sync::atomic::Ordering::Release);
                *status = JournalStatus::Failed(reason.clone());
            }
        }
    }

    pub(crate) fn worker_registry_enabled(&self) -> bool {
        self.config.max_offline_workers > 0 && !self.config.worker_retention.is_zero()
    }

    /// Best-effort persistence for worker registry mutations: respects leader
    /// fencing without letting registry write pressure fail durable jobs.
    pub(crate) fn persist_worker_op(&self, op: JournalOp) {
        let Some(journal) = &self.journal else {
            return;
        };
        if !self.has_valid_lease_now() {
            return;
        }
        let term = self.generation.load(std::sync::atomic::Ordering::Acquire);
        let receiver = match journal.enqueue(term, op) {
            Ok(rx) => rx,
            Err(error) => {
                tracing::debug!(%error, "skipping best-effort worker registry persist");
                return;
            }
        };
        let me = self.me.clone();
        tokio::spawn(async move {
            match receiver.await {
                Ok(CommitOutcome::Committed) => {}
                Ok(CommitOutcome::Fenced(reason)) => {
                    if let Some(inner) = me.upgrade() {
                        inner.mark_lease_lost(&reason);
                    }
                }
                Ok(other) => {
                    tracing::warn!(outcome = ?other, "worker registry persist did not commit");
                }
                Err(_) => {}
            }
        });
    }

    /// Enforces `worker_retention` and `max_offline_workers` against offline
    /// worker records, returning `WorkerForget` ops for evicted rows.
    pub(crate) fn evict_offline_workers_locked(&self, st: &mut State, now: u64) -> Vec<JournalOp> {
        if st.workers.is_empty() {
            return Vec::new();
        }
        let retention_ms = ms(self.config.worker_retention);
        let max_offline = self.config.max_offline_workers;
        let cutoff = now.saturating_sub(retention_ms);

        let mut expired: Vec<(Arc<str>, Arc<str>)> = Vec::new();
        let mut kept_offline: Vec<(u64, u64, Arc<str>, Arc<str>)> = Vec::new();
        for ((ns, wid), record) in &st.workers {
            let Some(offline_since) = record.offline_since_ms else {
                continue;
            };
            if st.has_live_session(ns, wid) {
                continue;
            }
            if retention_ms == 0 || max_offline == 0 || offline_since < cutoff {
                expired.push((Arc::clone(ns), Arc::clone(wid)));
            } else {
                kept_offline.push((
                    offline_since,
                    record.last_seen_ms,
                    Arc::clone(ns),
                    Arc::clone(wid),
                ));
            }
        }

        let mut ops = Vec::new();
        for key in expired {
            st.workers.remove(&key);
            ops.push(JournalOp::WorkerForget {
                namespace: key.0.to_string(),
                worker_id: key.1.to_string(),
            });
        }
        if kept_offline.len() > max_offline {
            kept_offline.sort();
            let overflow = kept_offline.len() - max_offline;
            for (_, _, ns, wid) in kept_offline.into_iter().take(overflow) {
                let key = (ns, wid);
                st.workers.remove(&key);
                ops.push(JournalOp::WorkerForget {
                    namespace: key.0.to_string(),
                    worker_id: key.1.to_string(),
                });
            }
        }
        ops
    }

    pub(crate) fn finish_removed_session_locked(
        &self,
        st: &mut State,
        session_id: &str,
        reason: &str,
        now: u64,
    ) {
        let Some(removed) = st.remove_session(session_id) else {
            return;
        };
        let retain = self.worker_registry_enabled();
        if let Some(op) = st.mark_worker_session_ended(&removed, reason, now, retain) {
            self.persist_worker_op(op);
        }
        for op in self.evict_offline_workers_locked(st, now) {
            self.persist_worker_op(op);
        }
    }

    /// Queues `op`; `then` runs with the outcome once the writer is done,
    /// independently of whoever triggered the operation.
    pub(crate) fn commit(
        &self,
        op: JournalOp,
        then: impl FnOnce(&Arc<Inner>, CommitOutcome) + Send + 'static,
    ) -> Result<(), RuntimeError> {
        let journal = self
            .journal
            .as_ref()
            .ok_or_else(|| RuntimeError::unavailable("durable execution requires a journal"))?;
        let term = self.generation.load(std::sync::atomic::Ordering::Acquire);
        let receiver = journal.enqueue(term, op)?;
        let me = self.me.clone();
        tokio::spawn(async move {
            let outcome = receiver
                .await
                .unwrap_or_else(|_| CommitOutcome::Unknown("journal writer stopped".to_string()));
            if let Some(inner) = me.upgrade() {
                inner.record_commit(&outcome);
                then(&inner, outcome);
            }
        });
        Ok(())
    }

    pub(crate) fn new_log(&self, st: &State, job_id: Arc<str>) -> Arc<JobLog> {
        Arc::new(JobLog::new(
            job_id,
            st.generation << 32,
            self.config.event_log_max_events,
            self.config.event_log_max_bytes,
            Arc::clone(&self.event_budget),
        ))
    }

    pub(crate) fn queue_timeout(&self, job: &Job) -> Option<Duration> {
        job.meta.policy.queue_timeout.or_else(|| {
            self.live()
                .interfaces
                .get(&job.meta.demand.interface)
                .and_then(|policy| policy.queue_timeout)
        })
    }

    pub(crate) fn max_queue(&self, interface: &str) -> usize {
        let live = self.live();
        live.interfaces
            .get(interface)
            .and_then(|policy| policy.max_queue)
            .unwrap_or(live.default_max_queue)
    }

    pub(crate) fn max_in_flight_per_key(&self, interface: &str) -> Option<usize> {
        let live = self.live();
        live.interfaces
            .get(interface)
            .and_then(|policy| policy.max_in_flight_per_key)
            .or(live.default_max_in_flight_per_key)
    }

    pub(crate) fn session_reconnect_grace(&self, session: &super::state::Session) -> Duration {
        let live = self.live();
        let mut override_grace: Option<Duration> = None;
        for interface in &session.interfaces {
            if let Some(policy) = live.interfaces.get(interface)
                && let Some(grace) = policy
                    .pool_tiers
                    .iter()
                    .find(|tier| tier.pool == session.pool)
                    .and_then(|tier| tier.reconnect_grace)
            {
                override_grace = Some(match override_grace {
                    Some(prev) => prev.min(grace),
                    None => grace,
                });
            }
        }
        override_grace
            .or(live.reconnect_grace)
            .unwrap_or(live.heartbeat_timeout)
    }

    pub(crate) fn release_attempt_concurrency_locked(&self, st: &mut State, job_id: &str) {
        let Some(job) = st.jobs.get_mut(job_id) else {
            return;
        };
        if let Some(attempt) = job.attempt.as_mut()
            && std::mem::replace(&mut attempt.concurrency_counted, false)
        {
            State::dec_in(
                &mut st.in_flight_concurrency,
                &job.namespace,
                &job.meta.policy.concurrency_key,
            );
        }
    }

    /// Admission checks shared by every new job. On success the job's input
    /// bytes are reserved from the input budget by the returned permit.
    pub(crate) fn admit(
        &self,
        st: &State,
        namespace: &str,
        spec: &JobSpec,
    ) -> Result<Permit, RuntimeError> {
        self.admit_interface(
            st,
            namespace,
            &spec.demand.interface,
            spec_payload_bytes(spec),
        )
    }

    pub(crate) fn admit_meta(
        &self,
        st: &State,
        namespace: &str,
        meta: &JobMeta,
        payload_bytes: u64,
    ) -> Result<Permit, RuntimeError> {
        self.admit_interface(st, namespace, &meta.demand.interface, payload_bytes)
    }

    fn admit_interface(
        &self,
        st: &State,
        namespace: &str,
        interface: &str,
        payload_bytes: u64,
    ) -> Result<Permit, RuntimeError> {
        if st.shutting_down {
            return Err(RuntimeError::unavailable("runtime is shutting down"));
        }
        if st.unfinished_jobs >= self.live().max_pending_jobs {
            return Err(RuntimeError::exhausted("unfinished job limit reached"));
        }
        let quotas = self.config.tenant_quotas.resolve_for(namespace);
        if let Some(ns_pending_limit) = quotas.max_pending_jobs_per_namespace
            && st.job_index.namespace_pending_count(namespace) >= ns_pending_limit
        {
            return Err(RuntimeError::exhausted(format!(
                "unfinished job limit reached for namespace '{namespace}'"
            )));
        }
        if let (Some(prefix), Some(prefix_pending_limit)) =
            (quotas.matched_prefix, quotas.max_total_pending_jobs)
            && st.job_index.prefix_pending_count(prefix) >= prefix_pending_limit
        {
            return Err(RuntimeError::exhausted(format!(
                "unfinished job limit reached for namespace prefix '{prefix}'"
            )));
        }
        if let Some(ns_iface_limit) = quotas.max_interfaces_per_namespace {
            let already_tracked = st.queue(namespace, interface).is_some()
                || st.accepting_count(namespace, interface) > 0;
            if !already_tracked {
                let queued_ifaces = st.queues.get(namespace);
                let mut distinct = queued_ifaces.map_or(0, |m| m.len());
                if let Some(accepting_ifaces) = st.accepting.get(namespace) {
                    for iface in accepting_ifaces.keys() {
                        if queued_ifaces.is_none_or(|q| !q.contains_key(iface)) {
                            distinct += 1;
                        }
                    }
                }
                if distinct >= ns_iface_limit {
                    return Err(RuntimeError::exhausted(format!(
                        "queued interface limit reached for namespace '{namespace}'"
                    )));
                }
            }
        }
        let queued = st.queue(namespace, interface).map(|q| q.len()).unwrap_or(0)
            + st.accepting_count(namespace, interface);
        if queued >= self.max_queue(interface) {
            return Err(RuntimeError::exhausted(format!(
                "queue for interface '{interface}' is full"
            )));
        }
        let mut permit = Permit::new(Arc::clone(&self.input_budget));
        if !permit.grow(payload_bytes as usize) {
            return Err(RuntimeError::exhausted("input budget is exhausted"));
        }
        Ok(permit)
    }

    /// Inserts a new job. Ephemeral jobs are queued at once; durable ones wait
    /// in `Accepting` for the caller to start their acceptance commit.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_job(
        &self,
        st: &mut State,
        job_id: Arc<str>,
        spec: JobSpec,
        durability: Durability,
        spec_hash: String,
        max_attempts: u32,
        input: Option<Arc<InputLog>>,
        input_permit: Permit,
        now: u64,
    ) {
        let (namespace, raw_id_str) = decode_scoped_id(&job_id);
        let namespace = namespace_cow(namespace);
        let raw_id = if job_id.as_ref() == raw_id_str {
            Arc::clone(&job_id)
        } else {
            Arc::from(raw_id_str)
        };
        let (meta, payload) = JobMeta::split_spec(spec);
        let log = self.new_log(st, Arc::clone(&raw_id));
        self.insert_job_parts(
            st,
            JobInit {
                id: job_id,
                raw_id,
                namespace,
                meta,
                payload,
                durability,
                spec_hash,
                max_attempts,
                phase: Phase::Accepting,
                created_at_ms: now,
                updated_at_ms: now,
                log,
            },
            input,
            input_permit,
            now,
        );
    }

    pub(crate) fn insert_job_parts(
        &self,
        st: &mut State,
        init: JobInit,
        input: Option<Arc<InputLog>>,
        input_permit: Permit,
        now: u64,
    ) {
        let job_id = Arc::clone(&init.id);
        let durability = init.durability;
        st.unfinished_jobs += 1;
        if durability == Durability::Durable {
            st.inc_accepting(&init.namespace, &init.meta.demand.interface);
        }
        let mut job = Job::new(init);
        job.input = input;
        job.input_permit = Some(input_permit);
        st.insert_job(job);
        if durability == Durability::Ephemeral {
            st.counters.jobs_submitted += 1;
            self.accepted_locked(st, &job_id, now);
        }
    }

    fn record_accepted_locked(&self, st: &mut State, job_id: &str, now: u64) {
        let jobs = &mut st.jobs;
        let accepting = &mut st.accepting;
        let released = &mut st.released;
        let Some(job) = jobs.get_mut(job_id) else {
            return;
        };
        if job.durability == Durability::Durable {
            State::dec_in(accepting, &job.namespace, &job.meta.demand.interface);
        }
        let (_, wakers) = job.log.append_deferred(None, EventKind::Accepted, now);
        released.push_wakers(wakers);
        if !job.meta.metadata.is_empty()
            && let Some(tc) = job
                .meta
                .metadata
                .get("traceparent")
                .and_then(|v| crate::trace::parse_traceparent(v))
        {
            tracing::debug!(
                job_id = %job.raw_id,
                namespace = %job.namespace,
                interface = %job.meta.demand.interface,
                trace_id = %tc.trace_id,
                parent_span_id = %tc.parent_id,
                sampled = tc.sampled,
                "job accepted"
            );
        }
        if let Some(total) = job.meta.policy.total_timeout {
            let timer = self.schedule_timer_into(
                &mut released.timer_ops,
                job.created_at_ms.saturating_add(ms(total)),
                TimerKey::TotalDeadline {
                    job_id: Arc::clone(&job.id),
                },
            );
            job.total_timer = Some(timer);
        }
    }

    pub(crate) fn accepted_locked(&self, st: &mut State, job_id: &str, now: u64) {
        self.record_accepted_locked(st, job_id, now);
        self.enqueue_locked(st, job_id, now);
        if st.jobs[job_id].cancel_requested.is_some() {
            self.cancel_locked(st, job_id, now);
        }
    }

    fn undo_assigned_credit_locked(
        st: &mut State,
        lease_id: &str,
        expected_connection: Option<u64>,
    ) {
        if let Some(session) = st
            .leases
            .get(lease_id)
            .and_then(|lease| st.sessions.get_mut(&lease.session_id))
            .filter(|s| expected_connection.is_none_or(|conn| s.connection == conn))
        {
            session.assigned_since_report = session.assigned_since_report.saturating_sub(1);
        }
    }

    fn try_reserve_initial_attempt_locked(
        &self,
        st: &mut State,
        job_id: &str,
        now: u64,
    ) -> Option<(InitialAttempt, Arc<str>, u64)> {
        if !self
            .journal
            .as_ref()
            .is_some_and(|j| j.supports_accept_and_start())
            || !self.has_valid_lease_locked(st)
        {
            return None;
        }
        let session_id = {
            let job = st.jobs.get(job_id)?;
            if job.durability != Durability::Durable || job.not_before_ms > now {
                return None;
            }
            if st
                .queue(&job.namespace, &job.meta.demand.interface)
                .is_some_and(|q| !q.is_empty())
            {
                return None;
            }
            let ckey = &job.meta.policy.concurrency_key;
            if !ckey.is_empty() {
                let cap = self
                    .max_in_flight_per_key(&job.meta.demand.interface)
                    .unwrap_or(1);
                if st.in_flight_key_count(&job.namespace, ckey) >= cap {
                    return None;
                }
            }
            let live = self.live();
            let policy = live.interfaces.get(&job.meta.demand.interface);
            let mut rng = st.rng;
            let picked = pick_direct_session(st, &job.namespace, &job.meta, policy, now, &mut rng);
            drop(live);
            st.rng = rng;
            picked?
        };

        let lease_id = new_lease_id(self);
        let attempt_id = new_id_arc();
        let (job_arc_id, meta, ns) = {
            let job = &st.jobs[job_id];
            (
                Arc::clone(&job.id),
                Arc::clone(&job.meta),
                job.namespace.clone(),
            )
        };
        let (session_arc_id, worker_id, reserved_connection) = {
            let session = st.sessions.get_mut(&session_id).expect("picked session");
            let session_arc_id = Arc::clone(&session.id);
            let worker_id = Arc::clone(&session.worker_key.1);
            let reserved_connection = session.connection;
            session.attach(Arc::clone(&lease_id), &meta.demand.required_capacity);
            session.assigned_since_report += 1;
            (session_arc_id, worker_id, reserved_connection)
        };
        let ckey = &meta.policy.concurrency_key;
        let concurrency_counted = if !ckey.is_empty() {
            st.inc_in_flight_key(&ns, ckey);
            true
        } else {
            false
        };
        let limit = self.config.limits.assign_inline_limit as u64;
        let job = st.jobs.get_mut(job_id).expect("accepting job");
        job.attempt_count = 1;
        let inline_bytes = job
            .payload
            .as_ref()
            .map_or(0, |payload| payload.assign_inline_bytes());
        let stream = Arc::new(AttemptStream::new(
            Arc::clone(&job_arc_id),
            Arc::clone(&attempt_id),
            job.streamed,
            Arc::clone(&job.log),
        ));
        job.attempt = Some(Attempt {
            attempt_id: Arc::clone(&attempt_id),
            lease_id: Arc::clone(&lease_id),
            number: 1,
            session_id: Arc::clone(&session_arc_id),
            worker_id: Arc::clone(&worker_id),
            started_at_ms: now,
            inputs_via_attempt: job.input.is_some() || inline_bytes > limit,
            stream: Arc::clone(&stream),
            concurrency_counted,
        });
        job.last_attempt_id = Some(Arc::clone(&attempt_id));
        job.last_worker_id = Some(Arc::clone(&worker_id));
        st.leases.insert(
            Arc::clone(&lease_id),
            Lease {
                job_id: job_arc_id,
                session_id: session_arc_id,
                meta,
                cancelling: false,
                stream,
            },
        );
        Some((
            InitialAttempt {
                attempt_id: attempt_id.to_string(),
                worker_id: worker_id.to_string(),
            },
            lease_id,
            reserved_connection,
        ))
    }

    pub(crate) fn begin_accept(&self, st: &mut State, job_id: &str) -> Result<(), RuntimeError> {
        let now = st.jobs[job_id].created_at_ms;
        let (initial_attempt, eager_lease) = match self
            .try_reserve_initial_attempt_locked(st, job_id, now)
        {
            Some((initial, lease_id, connection)) => (Some(initial), Some((lease_id, connection))),
            None => (None, None),
        };
        let job = &st.jobs[job_id];
        let op = JournalOp::Accept(Box::new(AcceptRecord {
            job_id: job.id.to_string(),
            spec_hash: job.spec_hash.clone(),
            spec: Arc::new(job.to_spec()),
            max_attempts: job.max_attempts,
            created_at_ms: job.created_at_ms,
            initial_attempt,
        }));
        let id = Arc::clone(&job.id);
        self.commit(op, move |inner, outcome| {
            inner.on_accept_committed(&id, eager_lease, outcome)
        })
    }

    fn on_accept_committed(
        &self,
        job_id: &str,
        eager_lease: Option<(Arc<str>, u64)>,
        outcome: CommitOutcome,
    ) {
        let mut st = self.lock();
        let now = crate::now_ms();
        let Some(job) = st.jobs.get(job_id) else {
            if let Some((lease_id, _)) = eager_lease {
                self.release_lease_locked(&mut st, &lease_id);
            }
            return;
        };
        if !matches!(job.phase, Phase::Accepting) {
            if let Some((lease_id, _)) = eager_lease {
                self.release_lease_locked(&mut st, &lease_id);
            }
            return;
        }
        match outcome {
            CommitOutcome::Fenced(reason) | CommitOutcome::RolledBack(reason) => {
                let had_eager = eager_lease.is_some();
                self.remove_unaccepted_locked(&mut st, job_id, &reason);
                if had_eager && !st.queued_jobs_empty() {
                    self.dispatch_locked(&mut st, now);
                }
            }
            CommitOutcome::Committed => {
                st.counters.jobs_submitted += 1;
                if let Some((lease_id, reserved_connection)) = eager_lease {
                    st.counters.attempts_started += 1;
                    self.record_accepted_locked(&mut st, job_id, now);
                    st.update_job(job_id, |job| {
                        job.phase = Phase::Starting;
                        job.updated_at_ms = now;
                    });
                    if !self.has_valid_lease_locked(&mut st) {
                        Self::undo_assigned_credit_locked(
                            &mut st,
                            &lease_id,
                            Some(reserved_connection),
                        );
                        self.release_attempt_concurrency_locked(&mut st, job_id);
                        self.release_lease_locked(&mut st, &lease_id);
                        let mut waiters = {
                            let job = st.jobs.get_mut(job_id).expect("job exists");
                            job.attempt = None;
                            std::mem::take(&mut job.accept_waiters)
                        };
                        notify_job_waiters(&mut waiters, &st.jobs[job_id]);
                        return;
                    }
                    let (ns, iface) = {
                        let job = &st.jobs[job_id];
                        (job.namespace.clone(), job.meta.demand.interface.clone())
                    };
                    let mut dispatch_retry = false;
                    if st.jobs[job_id].cancel_requested.is_some() {
                        Self::undo_assigned_credit_locked(
                            &mut st,
                            &lease_id,
                            Some(reserved_connection),
                        );
                        self.cancel_locked(&mut st, job_id, now);
                    } else if !st.leases.get(&lease_id).is_some_and(|lease| {
                        st.sessions.get(&lease.session_id).is_some_and(|session| {
                            session.tx.is_some() && session.connection == reserved_connection
                        })
                    }) {
                        Self::undo_assigned_credit_locked(
                            &mut st,
                            &lease_id,
                            Some(reserved_connection),
                        );
                        dispatch_retry = self.attempt_ended_locked(
                            &mut st,
                            job_id,
                            ErrorInfo::new(codes::WORKER_LOST, "worker session ended", true),
                            LeaseEnd::Release,
                            None,
                            now,
                        );
                    } else {
                        if let Some(attempt) =
                            st.jobs.get_mut(job_id).and_then(|job| job.attempt.as_mut())
                        {
                            attempt.started_at_ms = now;
                        }
                        self.send_assign_locked(&mut st, job_id, now);
                    }
                    let mut waiters = std::mem::take(
                        &mut st.jobs.get_mut(job_id).expect("job exists").accept_waiters,
                    );
                    notify_job_waiters(&mut waiters, &st.jobs[job_id]);
                    if dispatch_retry {
                        self.dispatch_pair_locked(&mut st, &ns, &iface, now);
                    }
                    return;
                }
                self.accepted_locked(&mut st, job_id, now);
                let (ns, iface, mut waiters) = {
                    let job = st.jobs.get_mut(job_id).expect("job exists");
                    (
                        job.namespace.clone(),
                        job.meta.demand.interface.clone(),
                        std::mem::take(&mut job.accept_waiters),
                    )
                };
                notify_job_waiters(&mut waiters, &st.jobs[job_id]);
                self.dispatch_pair_locked(&mut st, &ns, &iface, now);
            }
            // It may be on disk: keep the id reserved and the job frozen.
            CommitOutcome::Unknown(reason) => {
                if let Some((lease_id, reserved_connection)) = eager_lease {
                    Self::undo_assigned_credit_locked(
                        &mut st,
                        &lease_id,
                        Some(reserved_connection),
                    );
                    self.release_lease_locked(&mut st, &lease_id);
                }
                self.freeze_locked(&mut st, job_id, &reason);
            }
        }
    }

    pub(crate) fn freeze_locked(&self, st: &mut State, job_id: &str, reason: &str) {
        self.release_attempt_concurrency_locked(st, job_id);
        let Some(job) = st.jobs.get_mut(job_id) else {
            return;
        };
        job.indeterminate = true;
        // Hand the capacity back and stop the worker. The lease records stay,
        // marked cancelling, so a repeated Finish is told Unavailable instead
        // of waiting for a commit that will never be resolved.
        let mut leases: Vec<Arc<str>> = job
            .attempt
            .iter()
            .map(|a| Arc::clone(&a.lease_id))
            .collect();
        if let Phase::Terminating(plan) = &job.phase {
            leases.extend(plan.release_lease.iter().cloned());
            leases.extend(
                plan.cancel_lease
                    .as_ref()
                    .map(|(lease, _)| Arc::clone(lease)),
            );
        }
        let now = crate::now_ms();
        for lease_id in leases {
            let Some(lease) = st.leases.get_mut(&lease_id) else {
                continue;
            };
            lease.cancelling = true;
            lease.stream.deactivate();
            let session_id = Arc::clone(&lease.session_id);
            let meta = Arc::clone(&lease.meta);
            if let Some(session) = st.sessions.get_mut(&session_id) {
                session.detach(&lease_id, &meta.demand.required_capacity);
            }
            self.send_locked(
                st,
                &session_id,
                pb::server_message::Msg::Fence(pb::Fence {
                    lease_id: lease_id.to_string(),
                    reason: "commit_outcome_unknown".to_string(),
                }),
                now,
            );
        }
        let job = st.jobs.get_mut(job_id).expect("job");
        let error = RuntimeError::unavailable(format!(
            "outcome of a journal commit for job '{}' is unknown until restart: {reason}",
            job.raw_id
        ));
        for waiter in job.accept_waiters.drain(..).chain(job.waiters.drain(..)) {
            let _ = waiter.send(Err(error.clone()));
        }
        for waiter in job.finish_waiters.drain(..) {
            let _ = waiter.send(Err(error.clone()));
        }
    }

    pub(crate) fn remove_unaccepted_locked(&self, st: &mut State, job_id: &str, reason: &str) {
        self.release_attempt_concurrency_locked(st, job_id);
        if let Some(mut job) = st.remove_job(job_id) {
            if let Some(attempt) = job.attempt.take() {
                Self::undo_assigned_credit_locked(st, &attempt.lease_id, None);
                self.release_lease_locked(st, &attempt.lease_id);
            }
            self.cancel_timers_locked(st, &std::mem::take(&mut job.timers));
            if let Some(timer) = job.total_timer.take() {
                self.cancel_timers_locked(st, &[timer]);
            }
            st.unfinished_jobs -= 1;
            if job.durability == Durability::Durable {
                State::dec_in(
                    &mut st.accepting,
                    &job.namespace,
                    &job.meta.demand.interface,
                );
            }
            let error = RuntimeError::unavailable(format!("job was not persisted: {reason}"));
            for waiter in job.accept_waiters.drain(..).chain(job.waiters.drain(..)) {
                let _ = waiter.send(Err(error.clone()));
            }
        }
    }

    pub(crate) fn enqueue_locked(&self, st: &mut State, job_id: &str, now: u64) {
        st.queue_seq += 1;
        let seq = st.queue_seq;
        let priority_cap = self.config.priority_levels.saturating_sub(1);
        st.update_job(job_id, |job| {
            job.phase = Phase::Queued;
            job.queued_since_ms = now;
            job.updated_at_ms = now;
        });
        let (priority, key, namespace, interface, fairness_key) = {
            let jobs = &mut st.jobs;
            let ops = &mut st.released.timer_ops;
            let Some(job) = jobs.get_mut(job_id) else {
                return;
            };
            if !job.timers.is_empty() {
                Self::cancel_timers_into(ops, &std::mem::take(&mut job.timers));
            }
            let priority = job.meta.policy.priority.min(priority_cap);
            let key = QueueKey {
                priority: Reverse(priority),
                seq,
                job_id: Arc::clone(&job.id),
            };
            job.queue_key = Some(key.clone());
            if let Some(timeout) = self.queue_timeout(job) {
                let timer = self.schedule_timer_into(
                    ops,
                    now.saturating_add(ms(timeout)),
                    TimerKey::QueueDeadline {
                        job_id: Arc::clone(&job.id),
                        since: now,
                    },
                );
                job.timers.push(timer);
            }
            if let Some(policy) = self.live().interfaces.get(&job.meta.demand.interface) {
                for tier in &policy.pool_tiers {
                    if !tier.spillover_after.is_zero() {
                        let timer = self.schedule_timer_into(
                            ops,
                            now.saturating_add(ms(tier.spillover_after)),
                            TimerKey::Dispatch,
                        );
                        job.timers.push(timer);
                    }
                }
            }
            if !job.meta.demand.preferred_attributes.is_empty()
                && let Some(spillover) = job.meta.policy.spillover_after
            {
                let timer = self.schedule_timer_into(
                    ops,
                    now.saturating_add(ms(spillover)),
                    TimerKey::Dispatch,
                );
                job.timers.push(timer);
            }
            if job.not_before_ms > now {
                let timer = self.schedule_timer_into(ops, job.not_before_ms, TimerKey::Dispatch);
                job.timers.push(timer);
            }
            (
                priority,
                key,
                job.namespace.clone(),
                job.meta.demand.interface.clone(),
                job.meta.policy.fairness_key.clone(),
            )
        };
        st.queue_or_insert(&namespace, &interface).insert(
            self.config.priority_levels as usize,
            priority,
            &fairness_key,
            key,
        );
    }

    pub(crate) fn dequeue_locked(&self, st: &mut State, job_id: &str) {
        let Some(job) = st.jobs.get_mut(job_id) else {
            return;
        };
        let Some(key) = job.queue_key.take() else {
            return;
        };
        let priority_cap = self.config.priority_levels.saturating_sub(1);
        let priority = job.meta.policy.priority.min(priority_cap);
        let namespace = job.namespace.as_ref();
        let interface = job.meta.demand.interface.as_str();
        // Field access (not `State::queue_mut`) keeps `st.queues` disjoint from the `st.jobs` borrow.
        let Some(queue) = st
            .queues
            .get_mut(namespace)
            .and_then(|m| m.get_mut(interface))
        else {
            return;
        };
        queue.remove(priority, &job.meta.policy.fairness_key, &key);
        if queue.is_empty() {
            State::remove_nested(&mut st.queues, namespace, interface);
            State::remove_nested(&mut st.scan_cursor, namespace, interface);
        }
    }

    // ---------------------------------------------------------------- dispatch

    /// Assigns queued jobs across all `(namespace, interface)` queues with free worker slots.
    pub(crate) fn dispatch_locked(&self, st: &mut State, now: u64) {
        if st.queued_jobs_empty() || !self.has_valid_lease_locked(st) {
            return;
        }
        let mut queue_keys: Vec<(String, String)> = Vec::new();
        for (ns, ifaces) in &st.queues {
            for (iface, queue) in ifaces {
                if !queue.is_empty()
                    && st.interface_sessions(ns, iface).is_some_and(|ids| {
                        ids.iter()
                            .any(|id| st.sessions.get(id).is_some_and(|s| s.free_slots() > 0))
                    })
                {
                    queue_keys.push((ns.clone(), iface.clone()));
                }
            }
        }
        let mut rotation_pending = false;
        let mut durable_ok = None;
        for (namespace, interface) in queue_keys {
            rotation_pending |=
                self.dispatch_pair_inner_locked(st, &namespace, &interface, now, &mut durable_ok);
        }
        if rotation_pending {
            self.schedule_timer_locked(st, now, super::TimerKey::Dispatch);
        }
    }

    /// Assigns queued jobs for a single `(namespace, interface)` without scanning unrelated tenants.
    pub(crate) fn dispatch_pair_locked(
        &self,
        st: &mut State,
        namespace: &str,
        interface: &str,
        now: u64,
    ) {
        if !self.has_valid_lease_locked(st) {
            return;
        }
        if self.dispatch_pair_inner_locked(st, namespace, interface, now, &mut None) {
            self.schedule_timer_locked(st, now, super::TimerKey::Dispatch);
        }
    }

    /// `durable_ok` memoizes `journal_writable()` across the pairs of one dispatch pass.
    fn dispatch_pair_inner_locked(
        &self,
        st: &mut State,
        namespace: &str,
        interface: &str,
        now: u64,
        durable_ok: &mut Option<bool>,
    ) -> bool {
        let Some(queue_len) = st
            .queue(namespace, interface)
            .filter(|q| !q.is_empty())
            .map(|q| q.len())
        else {
            return false;
        };
        let mut candidates: Vec<Arc<str>> = st
            .interface_sessions(namespace, interface)
            .into_iter()
            .flatten()
            .filter(|id| st.sessions.get(*id).is_some_and(|s| s.free_slots() > 0))
            .cloned()
            .collect();
        if candidates.is_empty() {
            return false;
        }
        let mut rotation_pending = false;
        let queue = &st.queues[namespace][interface];
        let mut keys = queue.collect_candidates(DISPATCH_SCAN);
        if queue_len > DISPATCH_SCAN {
            let cursor = st.scan_cursor.get(namespace).and_then(|m| m.get(interface));
            let (mut window, next_cursor) = queue.collect_window(cursor, DISPATCH_SCAN);
            if let Some(next_cursor) = next_cursor {
                st.scan_cursor
                    .entry(namespace.to_string())
                    .or_default()
                    .insert(interface.to_string(), next_cursor);
                rotation_pending = true;
            } else {
                State::remove_nested(&mut st.scan_cursor, namespace, interface);
            }
            {
                let seen: AHashSet<&str> = keys.iter().map(|k| k.job_id.as_ref()).collect();
                window.retain(|k| !seen.contains(k.job_id.as_ref()));
            }
            keys.extend(window);
        } else {
            State::remove_nested(&mut st.scan_cursor, namespace, interface);
        }
        let priority_cap = self.config.priority_levels.saturating_sub(1);
        let live = self.live();
        let policy = live.interfaces.get(interface);
        for key in keys {
            let Some(job) = st.jobs.get(&key.job_id) else {
                continue;
            };
            if job.not_before_ms > now
                || (job.durability == Durability::Durable
                    && !*durable_ok.get_or_insert_with(|| self.journal_writable()))
            {
                continue;
            }
            let ckey = &job.meta.policy.concurrency_key;
            if !ckey.is_empty() {
                let cap = self.max_in_flight_per_key(interface).unwrap_or(1);
                if st.in_flight_key_count(namespace, ckey) >= cap {
                    continue;
                }
            }
            let mut rng = st.rng;
            let picked = pick_session(st, job, policy, &mut candidates, now, &mut rng);
            st.rng = rng;
            if let Some(session_id) = picked {
                let prio = job.meta.policy.priority.min(priority_cap);
                let fairness_key = job.meta.policy.fairness_key.clone();
                self.begin_attempt_locked(st, &key.job_id, &session_id, now);
                if let Some(queue) = st.queue_mut(namespace, interface) {
                    queue.rotate_key_to_back(prio, &fairness_key);
                }
                if st
                    .sessions
                    .get(&session_id)
                    .is_none_or(|s| s.free_slots() == 0)
                    && let Some(pos) = candidates.iter().position(|id| id == &session_id)
                {
                    candidates.swap_remove(pos);
                }
            }
            if candidates.is_empty() {
                break;
            }
        }
        rotation_pending
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn invoke_ephemeral_direct_locked(
        &self,
        st: &mut State,
        namespace: &str,
        raw_id: Arc<str>,
        scoped_id: Arc<str>,
        attempt_id: Arc<str>,
        lease_id: Arc<str>,
        meta: &mut Option<Arc<JobMeta>>,
        payload: &mut Option<Arc<JobPayload>>,
        assign_inline_bytes: u64,
        max_attempts: u32,
        input: Option<Arc<InputLog>>,
        input_permit: &mut Option<Permit>,
        prealloc_log: &mut Option<Arc<JobLog>>,
        mut prealloc_stream: Arc<AttemptStream>,
        now: u64,
    ) -> Option<(Arc<JobLog>, LogSubscription)> {
        let meta_ref = meta.as_ref().expect("meta");
        if st.shutting_down
            || st
                .queue(namespace, &meta_ref.demand.interface)
                .is_some_and(|q| !q.is_empty())
        {
            return None;
        }
        if !meta_ref.policy.concurrency_key.is_empty() {
            let cap = self
                .max_in_flight_per_key(&meta_ref.demand.interface)
                .unwrap_or(1);
            if st.in_flight_key_count(namespace, &meta_ref.policy.concurrency_key) >= cap {
                return None;
            }
        }
        let live = self.live();
        let policy = live.interfaces.get(&meta_ref.demand.interface);
        let mut rng = st.rng;
        let picked = pick_direct_session(st, namespace, meta_ref, policy, now, &mut rng);
        drop(live);
        st.rng = rng;
        let session_id = picked?;

        let meta = meta.take().expect("meta");
        let payload = payload.take();
        let input_permit = input_permit.take().expect("permit");
        let ckey = &meta.policy.concurrency_key;

        st.unfinished_jobs += 1;
        let limit = self.config.limits.assign_inline_limit as u64;
        let session = st.sessions.get_mut(&session_id).expect("picked session");
        let worker_id = Arc::clone(&session.worker_key.1);
        session.attach(Arc::clone(&lease_id), &meta.demand.required_capacity);
        session.assigned_since_report += 1;
        let concurrency_counted = if !ckey.is_empty() {
            st.inc_in_flight_key(namespace, ckey);
            true
        } else {
            false
        };
        let (log, sub) = JobLog::finish_direct_prealloc(
            prealloc_log.take().expect("prealloc log"),
            st.generation << 32,
            Arc::clone(&attempt_id),
            Arc::clone(&worker_id),
            now,
        );
        let total_timer = meta.policy.total_timeout.map(|total| {
            self.schedule_timer_locked(
                st,
                now.saturating_add(ms(total)),
                TimerKey::TotalDeadline {
                    job_id: Arc::clone(&scoped_id),
                },
            )
        });
        let mut timers = Vec::new();
        if let Some(exec_timeout) = meta.policy.execution_timeout {
            timers.push(self.schedule_timer_locked(
                st,
                now.saturating_add(ms(exec_timeout)),
                TimerKey::ExecutionDeadline {
                    job_id: Arc::clone(&scoped_id),
                    attempt_id: Arc::clone(&attempt_id),
                },
            ));
        }
        AttemptStream::attach_log_unique(&mut prealloc_stream, Arc::clone(&log));
        let inputs_via_attempt = input.is_some() || assign_inline_bytes > limit;
        let streaming_input = input.is_some();
        let deferred_assign = DeferredAssign {
            lease_id: Arc::clone(&lease_id),
            attempt_id: Arc::clone(&attempt_id),
            raw_job_id: Arc::clone(&raw_id),
            attempt_number: 1,
            generation: st.generation,
            meta: Arc::clone(&meta),
            payload: (!inputs_via_attempt).then(|| payload.clone()).flatten(),
            inputs_via_attempt,
            streaming_input,
            started_at_ms: now,
            created_at_ms: now,
        };
        if !meta.metadata.is_empty()
            && let Some(tc) = meta
                .metadata
                .get("traceparent")
                .and_then(|v| crate::trace::parse_traceparent(v))
        {
            tracing::debug!(
                job_id = %raw_id,
                namespace = %namespace,
                attempt_id = %attempt_id,
                worker_id = %worker_id,
                trace_id = %tc.trace_id,
                parent_span_id = %tc.parent_id,
                sampled = tc.sampled,
                "ephemeral invoke dispatched"
            );
        }
        let mut job = Job::new(JobInit {
            id: Arc::clone(&scoped_id),
            raw_id,
            namespace: namespace_cow(namespace),
            meta: Arc::clone(&meta),
            payload,
            durability: Durability::Ephemeral,
            spec_hash: String::new(),
            max_attempts,
            phase: Phase::Assigned,
            created_at_ms: now,
            updated_at_ms: now,
            log: Arc::clone(&log),
        });
        job.attempt_count = 1;
        job.attempt = Some(Attempt {
            attempt_id: Arc::clone(&attempt_id),
            lease_id: Arc::clone(&lease_id),
            number: 1,
            session_id: Arc::clone(&session_id),
            worker_id: Arc::clone(&worker_id),
            started_at_ms: now,
            inputs_via_attempt,
            stream: Arc::clone(&prealloc_stream),
            concurrency_counted,
        });
        job.last_attempt_id = Some(attempt_id);
        job.last_worker_id = Some(worker_id);
        job.timers = timers;
        job.total_timer = total_timer;
        job.streamed = true;
        job.input = input;
        job.input_permit = Some(input_permit);

        st.leases.insert(
            lease_id,
            Lease {
                job_id: scoped_id,
                session_id: Arc::clone(&session_id),
                meta,
                cancelling: false,
                stream: prealloc_stream,
            },
        );
        st.insert_job(job);
        st.counters.jobs_submitted += 1;
        st.counters.attempts_started += 1;
        self.queue_assign_locked(st, &session_id, deferred_assign, now);
        Some((log, sub))
    }

    fn begin_attempt_locked(&self, st: &mut State, job_id: &str, session_id: &str, now: u64) {
        self.dequeue_locked(st, job_id);
        let limit = self.config.limits.assign_inline_limit as u64;
        let (old_timers, job_arc_id, meta, ns) = {
            let job = st.jobs.get_mut(job_id).expect("queued job");
            (
                std::mem::take(&mut job.timers),
                Arc::clone(&job.id),
                Arc::clone(&job.meta),
                job.namespace.clone(),
            )
        };
        if !old_timers.is_empty() {
            self.cancel_timers_locked(st, &old_timers);
        }
        let lease_id = new_lease_id(self);
        let attempt_id = new_id_arc();
        let (session_arc_id, worker_id) = {
            let session = st.sessions.get_mut(session_id).expect("picked session");
            let session_arc_id = Arc::clone(&session.id);
            let worker_id = Arc::clone(&session.worker_key.1);
            session.attach(Arc::clone(&lease_id), &meta.demand.required_capacity);
            session.assigned_since_report += 1;
            (session_arc_id, worker_id)
        };
        let ckey = &meta.policy.concurrency_key;
        let concurrency_counted = if !ckey.is_empty() {
            st.inc_in_flight_key(&ns, ckey);
            true
        } else {
            false
        };
        let job = st.jobs.get_mut(job_id).expect("queued job");
        job.attempt_count += 1;
        let inline_bytes = job
            .payload
            .as_ref()
            .map_or(0, |payload| payload.assign_inline_bytes());
        let stream = Arc::new(AttemptStream::new(
            Arc::clone(&job_arc_id),
            Arc::clone(&attempt_id),
            job.streamed,
            Arc::clone(&job.log),
        ));
        job.attempt = Some(Attempt {
            attempt_id: Arc::clone(&attempt_id),
            lease_id: Arc::clone(&lease_id),
            number: job.attempt_count,
            session_id: Arc::clone(&session_arc_id),
            worker_id: Arc::clone(&worker_id),
            started_at_ms: now,
            inputs_via_attempt: job.input.is_some() || inline_bytes > limit,
            stream: Arc::clone(&stream),
            concurrency_counted,
        });
        job.last_attempt_id = Some(attempt_id);
        job.last_worker_id = Some(worker_id);
        let durable = job.durability == Durability::Durable;
        let number = job.attempt_count;
        st.leases.insert(
            Arc::clone(&lease_id),
            Lease {
                job_id: Arc::clone(&job_arc_id),
                session_id: session_arc_id,
                meta,
                cancelling: false,
                stream,
            },
        );
        if !durable {
            st.counters.attempts_started += 1;
            self.send_assign_locked(st, job_id, now);
            return;
        }
        st.update_job(job_id, |job| {
            job.phase = Phase::Starting;
            job.updated_at_ms = now;
        });
        let job = &st.jobs[job_id];
        let op = JournalOp::AttemptStart(AttemptStartRecord {
            job_id: job.id.to_string(),
            attempt_number: number,
            at_ms: now,
            attempt_id: job.last_attempt_id.as_deref().map(str::to_owned),
            worker_id: job.last_worker_id.as_deref().map(str::to_owned),
        });
        let (id, lease) = (job_arc_id, Arc::clone(&lease_id));
        if let Err(error) = self.commit(op, move |inner, outcome| {
            inner.on_attempt_started(&id, &lease, outcome)
        }) {
            self.undo_start_locked(st, job_id, &lease_id, &error.to_string(), now);
        }
    }

    /// Reverts an attempt whose start was never committed.
    fn undo_start_locked(
        &self,
        st: &mut State,
        job_id: &str,
        lease_id: &str,
        reason: &str,
        now: u64,
    ) {
        tracing::warn!(job_id, reason, "attempt start was not persisted");
        // The assignment never happened: give back the slot it consumed.
        if let Some(session) = st
            .leases
            .get(lease_id)
            .and_then(|lease| st.sessions.get_mut(&lease.session_id))
        {
            session.assigned_since_report = session.assigned_since_report.saturating_sub(1);
        }
        self.release_attempt_concurrency_locked(st, job_id);
        self.release_lease_locked(st, lease_id);
        let job = st.jobs.get_mut(job_id).expect("job");
        job.attempt = None;
        job.attempt_count -= 1;
        job.not_before_ms = now.saturating_add(ROLLBACK_RETRY_MS);
        self.enqueue_locked(st, job_id, now);
        if st.jobs[job_id].cancel_requested.is_some() {
            self.cancel_locked(st, job_id, now);
        }
    }

    fn on_attempt_started(&self, job_id: &str, lease_id: &str, outcome: CommitOutcome) {
        let mut st = self.lock();
        let now = crate::now_ms();
        let current = st.jobs.get(job_id).is_some_and(|job| {
            matches!(job.phase, Phase::Starting)
                && job
                    .attempt
                    .as_ref()
                    .is_some_and(|a| a.lease_id.as_ref() == lease_id)
        });
        if !current {
            self.release_lease_locked(&mut st, lease_id);
            return;
        }
        match outcome {
            CommitOutcome::Fenced(_) => {
                self.release_attempt_concurrency_locked(&mut st, job_id);
                self.release_lease_locked(&mut st, lease_id);
            }
            CommitOutcome::Committed => {
                st.counters.attempts_started += 1;
                if !self.has_valid_lease_locked(&mut st) {
                    // Lease expired or graceful drain started while AttemptStart
                    // was in flight; do not dispatch a duplicate Assign.
                    self.release_attempt_concurrency_locked(&mut st, job_id);
                    self.release_lease_locked(&mut st, lease_id);
                    return;
                }
                if st.jobs[job_id].cancel_requested.is_some() {
                    self.cancel_locked(&mut st, job_id, now);
                } else if !st.leases.get(lease_id).is_some_and(|lease| {
                    // A session in its reconnect grace has no stream to
                    // carry the Assign; the worker cannot hold this lease.
                    st.sessions
                        .get(&lease.session_id)
                        .is_some_and(|session| session.tx.is_some())
                }) {
                    self.attempt_ended_locked(
                        &mut st,
                        job_id,
                        ErrorInfo::new(codes::WORKER_LOST, "worker session ended", true),
                        LeaseEnd::Release,
                        None,
                        now,
                    );
                } else {
                    self.send_assign_locked(&mut st, job_id, now);
                }
            }
            CommitOutcome::RolledBack(reason) => {
                self.undo_start_locked(&mut st, job_id, lease_id, &reason, now);
            }
            CommitOutcome::Unknown(reason) => {
                self.release_lease_locked(&mut st, lease_id);
                self.freeze_locked(&mut st, job_id, &reason);
            }
        }
        self.dispatch_locked(&mut st, now);
    }

    fn send_assign_locked(&self, st: &mut State, job_id: &str, now: u64) {
        let generation = st.generation;
        st.update_job(job_id, |job| {
            job.phase = Phase::Assigned;
            job.updated_at_ms = now;
        });
        let (session_id, deferred_assign) = {
            let jobs = &mut st.jobs;
            let released = &mut st.released;
            let job = jobs.get_mut(job_id).expect("job");
            let attempt = job.attempt.as_ref().expect("attempt");
            let session_id = Arc::clone(&attempt.session_id);
            let attempt_id = Arc::clone(&attempt.attempt_id);
            let via = attempt.inputs_via_attempt;
            let deferred_assign = DeferredAssign {
                lease_id: Arc::clone(&attempt.lease_id),
                attempt_id: Arc::clone(&attempt_id),
                raw_job_id: Arc::clone(&job.raw_id),
                attempt_number: attempt.number,
                generation,
                meta: Arc::clone(&job.meta),
                payload: (!via).then(|| job.payload.clone()).flatten(),
                inputs_via_attempt: via,
                streaming_input: job.input.is_some(),
                started_at_ms: attempt.started_at_ms,
                created_at_ms: job.created_at_ms,
            };
            let (_, wakers) = job.log.append_deferred(
                Some(Arc::clone(&attempt_id)),
                EventKind::Assigned {
                    worker_id: attempt.worker_id.to_string(),
                    attempt_number: attempt.number,
                },
                now,
            );
            released.push_wakers(wakers);
            if !job.meta.metadata.is_empty()
                && let Some(tc) = job
                    .meta
                    .metadata
                    .get("traceparent")
                    .and_then(|v| crate::trace::parse_traceparent(v))
            {
                tracing::debug!(
                    job_id = %job.raw_id,
                    namespace = %job.namespace,
                    attempt_id = %attempt_id,
                    worker_id = %attempt.worker_id,
                    attempt_number = attempt.number,
                    trace_id = %tc.trace_id,
                    parent_span_id = %tc.parent_id,
                    sampled = tc.sampled,
                    "attempt assigned"
                );
            }
            if let Some(timeout) = job.meta.policy.execution_timeout {
                let timer = self.schedule_timer_into(
                    &mut released.timer_ops,
                    now.saturating_add(ms(timeout)),
                    TimerKey::ExecutionDeadline {
                        job_id: Arc::clone(&job.id),
                        attempt_id,
                    },
                );
                job.timers.push(timer);
            }
            (session_id, deferred_assign)
        };
        self.queue_assign_locked(st, &session_id, deferred_assign, now);
    }

    fn queue_assign_locked(
        &self,
        st: &mut State,
        session_id: &str,
        assign: DeferredAssign,
        now: u64,
    ) {
        self.queue_send_locked(
            st,
            session_id,
            DeferredControlMsg::Assign(Box::new(assign)),
            now,
        );
    }

    pub(crate) fn send_locked(
        &self,
        st: &mut State,
        session_id: &str,
        message: pb::server_message::Msg,
        now: u64,
    ) {
        self.queue_send_locked(
            st,
            session_id,
            DeferredControlMsg::Direct(Box::new(message)),
            now,
        );
    }

    fn queue_send_locked(
        &self,
        st: &mut State,
        session_id: &str,
        msg: DeferredControlMsg,
        now: u64,
    ) {
        if let Some(session) = st.sessions.get(session_id)
            && let Some(tx) = &session.tx
        {
            st.released.sends.push(DeferredSend {
                session_id: Arc::clone(&session.id),
                connection: session.connection,
                tx: tx.clone(),
                msg,
                now,
            });
        }
    }

    pub(crate) fn flush_deferred_sends(&self, sends: OneOrMany<DeferredSend>) {
        for send in sends {
            let msg = match send.msg {
                DeferredControlMsg::Assign(assign) => {
                    pb::server_message::Msg::Assign(build_assign(*assign))
                }
                DeferredControlMsg::Direct(msg) => *msg,
            };
            if send
                .tx
                .try_send(pb::ServerMessage { msg: Some(msg) })
                .is_err()
            {
                tracing::warn!(
                    session_id = %send.session_id,
                    "worker control queue is full; disconnecting session"
                );
                let mut st = self.lock();
                if st
                    .sessions
                    .get(&send.session_id)
                    .is_some_and(|s| s.connection == send.connection)
                {
                    self.disconnect_locked(&mut st, &send.session_id, send.now);
                }
            }
        }
    }
}

fn build_assign(assign: DeferredAssign) -> pb::Assign {
    let meta = &assign.meta;
    let via = assign.inputs_via_attempt;
    let (params, inline_inputs) = if via {
        (Bytes::new(), Vec::new())
    } else if let Some(payload) = assign.payload.as_deref() {
        (
            payload.params.clone(),
            payload
                .inputs
                .iter()
                .cloned()
                .map(crate::client_service::object_to_proto)
                .collect(),
        )
    } else {
        (Bytes::new(), Vec::new())
    };
    pb::Assign {
        lease_id: assign.lease_id.to_string(),
        attempt_id: assign.attempt_id.to_string(),
        job_id: assign.raw_job_id.to_string(),
        attempt_number: assign.attempt_number,
        generation: assign.generation,
        interface: meta.demand.interface.clone(),
        params,
        reserved_capacity: to_proto_map(&meta.demand.required_capacity),
        metadata: to_proto_map(&meta.metadata),
        inline_inputs,
        inputs_via_attempt: via,
        streaming_input: assign.streaming_input,
        execution_deadline_ms: meta
            .policy
            .execution_timeout
            .map(|timeout| assign.started_at_ms.saturating_add(ms(timeout)))
            .unwrap_or(0),
        total_deadline_ms: meta
            .policy
            .total_timeout
            .map(|timeout| assign.created_at_ms.saturating_add(ms(timeout)))
            .unwrap_or(0),
    }
}

impl Inner {
    /// Drops the control stream, immediately fences and releases every active
    /// lease without entering `reconnect_grace`, and removes the session.
    pub(crate) fn revoke_session_locked(&self, st: &mut State, session_id: &str, now: u64) {
        self.evict_session_locked(st, session_id, "worker session revoked or expired", now);
    }

    pub(crate) fn evict_session_locked(
        &self,
        st: &mut State,
        session_id: &str,
        reason: &str,
        now: u64,
    ) {
        let Some(session) = st.sessions.get_mut(session_id) else {
            return;
        };
        session.tx = None;
        let leases: Vec<Arc<str>> = session.active.iter().cloned().collect();
        for lease_id in leases {
            let Some(lease) = st.leases.get(&lease_id) else {
                continue;
            };
            if lease.cancelling {
                self.release_lease_locked(st, &lease_id);
                continue;
            }
            let job_id = Arc::clone(&lease.job_id);
            let current = st.jobs.get(&job_id).is_some_and(|job| {
                job.attempt.as_ref().is_some_and(|a| a.lease_id == lease_id)
                    && matches!(job.phase, Phase::Assigned | Phase::Running)
            });
            if current {
                self.attempt_ended_locked(
                    st,
                    &job_id,
                    ErrorInfo::new(codes::WORKER_LOST, reason, true),
                    LeaseEnd::Release,
                    None,
                    now,
                );
            }
            // Guarantee immediate lease removal from `st.leases` even if a durable
            // job transitioned to `Phase::Terminating` or `Phase::Starting`, so
            // in-flight `push_frame`/`finish_attempt` are fenced immediately.
            self.release_lease_locked(st, &lease_id);
        }
        self.finish_removed_session_locked(st, session_id, reason, now);
    }

    /// Ends the session's current connection; its leases wait `reconnect_grace`
    /// (falling back to `heartbeat_timeout`) for a reconnect.
    pub(crate) fn disconnect_locked(&self, st: &mut State, session_id: &str, now: u64) {
        let Some(session) = st.sessions.get_mut(session_id) else {
            return;
        };
        if session.tx.is_none() {
            return;
        }
        session.tx = None;
        session.disconnected_at_ms = Some(now);
        if session.active.is_empty() {
            self.finish_removed_session_locked(st, session_id, "disconnected", now);
            return;
        }
        let grace = self.session_reconnect_grace(session);
        let connection = session.connection;
        let session_arc_id = Arc::clone(&session.id);
        if grace.is_zero() {
            self.session_expired_locked(st, session_id, connection, now);
            return;
        }
        self.schedule_timer_locked(
            st,
            now.saturating_add(ms(grace)),
            TimerKey::SessionGrace {
                session_id: session_arc_id,
                connection,
            },
        );
    }

    // ------------------------------------------------------- attempt endings

    /// Ends the current attempt with `error`, then retries the job or fails it.
    /// `receipt` records the worker's reported outcome for its lease. Returns
    /// whether the job was queued for another attempt.
    pub(crate) fn attempt_ended_locked(
        &self,
        st: &mut State,
        job_id: &str,
        error: ErrorInfo,
        lease_end: LeaseEnd,
        receipt: Option<(Arc<str>, [u8; 32])>,
        now: u64,
    ) -> bool {
        let (lease_id, exposed, attempt_session_id, attempt_worker_id, retry) = {
            let Some(job) = st.jobs.get(job_id) else {
                return false;
            };
            let Some(attempt) = job.attempt.as_ref() else {
                return false;
            };
            // Deactivate before checking `exposed` so a concurrent streaming
            // frame cannot flip `exposed` after the retry decision is made.
            let exposed = attempt.stream.deactivate_and_read_exposed();
            let retry = error.retryable
                && !exposed
                && job.cancel_requested.is_none()
                && !st.shutting_down
                && job.attempt_count < job.max_attempts;
            (
                Arc::clone(&attempt.lease_id),
                exposed,
                Arc::clone(&attempt.session_id),
                attempt.worker_id.to_string(),
                retry,
            )
        };
        self.release_attempt_concurrency_locked(st, job_id);
        let old_timers = {
            let job = st.jobs.get_mut(job_id).expect("job");
            job.failed_workers.insert(attempt_worker_id);
            std::mem::take(&mut job.timers)
        };
        if !old_timers.is_empty() {
            self.cancel_timers_locked(st, &old_timers);
        }
        let mut cooldown_dispatch = None;
        if matches!(
            error.code.as_str(),
            codes::WORKER_FAILED
                | codes::WORKER_REJECTED
                | codes::EXECUTION_TIMEOUT
                | codes::WORKER_LOST
        ) && let Some(session) = st.sessions.get_mut(&attempt_session_id)
        {
            session.consecutive_failures = session.consecutive_failures.saturating_add(1);
            if session.consecutive_failures >= 3 {
                session.cooldown_until_ms = now.saturating_add(2_000);
                cooldown_dispatch = Some(session.cooldown_until_ms);
            }
        }
        if let Some(at_ms) = cooldown_dispatch {
            self.schedule_timer_locked(st, at_ms, TimerKey::Dispatch);
        }
        let backoff_ms = if error.code == codes::WORKER_PREEMPTED {
            0
        } else {
            self.backoff(&st.jobs[job_id])
        };
        if retry {
            let job_arc_id = {
                let jobs = &mut st.jobs;
                let released = &mut st.released;
                let job = jobs.get_mut(job_id).expect("job");
                let attempt = job.attempt.take().expect("attempt");
                job.not_before_ms = now.saturating_add(backoff_ms);
                let (_, wakers) = job.log.append_deferred(
                    Some(Arc::clone(&attempt.attempt_id)),
                    EventKind::AttemptRestarted {
                        previous_attempt_id: attempt.attempt_id.to_string(),
                        reason: error,
                    },
                    now,
                );
                released.push_wakers(wakers);
                Arc::clone(&job.id)
            };
            if let Some((lease, digest)) = receipt {
                st.jobs
                    .get_mut(job_id)
                    .expect("job")
                    .finished_leases
                    .push(Arc::clone(&lease));
                st.finished_leases
                    .insert(lease, (job_arc_id, LeaseDigest::Computed(digest)));
            }
            self.end_lease_locked(st, &lease_id, lease_end, now);
            self.enqueue_locked(st, job_id, now);
            return true;
        }
        let job_attempt_count = st.jobs[job_id].attempt_count;
        let job_max_attempts = st.jobs[job_id].max_attempts;
        let error = if exposed && error.retryable {
            ErrorInfo::new(
                codes::OUTPUT_INTERRUPTED,
                format!(
                    "attempt failed after its output was delivered: {}",
                    error.message
                ),
                false,
            )
        } else if error.retryable && job_attempt_count >= job_max_attempts {
            ErrorInfo::new(
                codes::ATTEMPTS_EXHAUSTED,
                format!(
                    "{} ({}) after {} attempts",
                    error.message, error.code, job_attempt_count
                ),
                false,
            )
        } else {
            error
        };
        let (release_lease, cancel_lease) = match lease_end {
            LeaseEnd::Release => (Some(lease_id), None),
            LeaseEnd::Cancel(reason) => (None, Some((lease_id, reason))),
        };
        self.finish_job_locked(
            st,
            job_id,
            TerminalPlan {
                release_lease,
                cancel_lease,
                finished: receipt.map(|(lease, digest)| (lease, LeaseDigest::Computed(digest))),
                ..TerminalPlan::new(JobState::Failed, Some(error))
            },
            now,
        );
        false
    }

    fn backoff(&self, job: &Job) -> u64 {
        let live = self.live();
        let initial = ms(live.default_initial_backoff);
        let max = ms(live.default_max_backoff);
        let exponent = job.attempt_count.saturating_sub(1).min(16);
        initial.saturating_mul(1 << exponent).min(max)
    }

    fn end_lease_locked(&self, st: &mut State, lease_id: &str, lease_end: LeaseEnd, now: u64) {
        match lease_end {
            LeaseEnd::Release => self.release_lease_locked(st, lease_id),
            LeaseEnd::Cancel(reason) => self.cancel_lease_locked(st, lease_id, &reason, now),
        }
    }

    pub(crate) fn release_lease_locked(&self, st: &mut State, lease_id: &str) {
        if let Some(lease) = st.leases.remove(lease_id) {
            lease.stream.deactivate();
            if let Some(session) = st.sessions.get_mut(&lease.session_id) {
                session.detach(lease_id, lease.reserved());
            }
        }
    }

    /// Tells the worker to stop; the reservation is held until it acknowledges,
    /// finishes, or `cancel_grace` passes.
    pub(crate) fn cancel_lease_locked(
        &self,
        st: &mut State,
        lease_id: &str,
        reason: &str,
        now: u64,
    ) {
        let Some((lease_arc_id, session_id)) = st
            .leases
            .get_key_value(lease_id)
            .map(|(k, l)| (Arc::clone(k), Arc::clone(&l.session_id)))
        else {
            return;
        };
        if let Some(lease) = st.leases.get_mut(lease_id) {
            lease.cancelling = true;
            lease.stream.deactivate();
        }
        self.send_locked(
            st,
            &session_id,
            pb::server_message::Msg::Cancel(pb::Cancel {
                lease_id: lease_id.to_string(),
                reason: reason.to_string(),
            }),
            now,
        );
        self.schedule_timer_locked(
            st,
            now.saturating_add(ms(self.live().cancel_grace)),
            TimerKey::CancelGrace {
                lease_id: lease_arc_id,
            },
        );
    }

    // --------------------------------------------------------- terminal path

    /// Moves a job to a terminal state: immediately when ephemeral, after the
    /// terminal commit when durable.
    pub(crate) fn finish_job_locked(
        &self,
        st: &mut State,
        job_id: &str,
        mut plan: TerminalPlan,
        now: u64,
    ) {
        let Some(job) = st.jobs.get(job_id) else {
            return;
        };
        if matches!(job.phase, Phase::Terminal(_) | Phase::Terminating(_)) {
            return;
        }
        plan.previous = Box::new(job.phase.clone());
        self.dequeue_locked(st, job_id);
        let job = st.jobs.get_mut(job_id).expect("job");
        if let Some(attempt) = job.attempt.as_ref() {
            attempt.stream.deactivate();
        }
        if job.durability == Durability::Ephemeral {
            self.apply_terminal_locked(st, job_id, plan, now);
            return;
        }
        job.phase = Phase::Terminating(Box::new(plan));
        self.commit_terminal_locked(st, job_id, now);
    }

    /// Queues the terminal commit of a `Terminating` job. The outcome is
    /// final: a rollback retries the same plan rather than undoing it.
    fn commit_terminal_locked(&self, st: &mut State, job_id: &str, now: u64) {
        let job = &st.jobs[job_id];
        let Phase::Terminating(plan) = &job.phase else {
            return;
        };
        let attempt = job.attempt.as_ref();
        let op = JournalOp::Terminal(Box::new(TerminalRecord {
            job_id: job.id.to_string(),
            state: plan.state,
            outputs: plan.outputs.clone(),
            error: plan.error.clone(),
            attempt_id: attempt
                .map(|a| a.attempt_id.to_string())
                .or_else(|| job.last_attempt_id.as_deref().map(str::to_owned)),
            worker_id: attempt
                .map(|a| a.worker_id.to_string())
                .or_else(|| job.last_worker_id.as_deref().map(str::to_owned)),
            winning_lease_id: plan.finished.as_ref().map(|(lease, _)| lease.to_string()),
            outcome_digest: plan.finished.as_ref().map(|(_, digest)| match digest {
                LeaseDigest::Computed(bytes) => hex(bytes),
                LeaseDigest::DeferredJobOutcome => {
                    unreachable!("durable terminal commits always compute their outcome digest")
                }
            }),
            at_ms: now,
        }));
        let id = Arc::clone(&job.id);
        if let Err(error) = self.commit(op, move |inner, outcome| {
            inner.on_terminal_committed(&id, outcome)
        }) {
            self.terminal_rolled_back_locked(st, job_id, &error.to_string(), now);
        }
    }

    fn on_terminal_committed(&self, job_id: &str, outcome: CommitOutcome) {
        let mut st = self.lock();
        let now = crate::now_ms();
        let Some(job) = st.jobs.get_mut(job_id) else {
            return;
        };
        let Phase::Terminating(plan) = &job.phase else {
            return;
        };
        match outcome {
            CommitOutcome::Fenced(reason) => {
                let release = plan.release_lease.clone();
                let cancel = plan.cancel_lease.as_ref().map(|(l, _)| Arc::clone(l));
                let err =
                    RuntimeError::unavailable(format!("control plane lost leadership: {reason}"));
                for waiter in job.waiters.drain(..) {
                    let _ = waiter.send(Err(err.clone()));
                }
                for waiter in job.finish_waiters.drain(..) {
                    let _ = waiter.send(Err(err.clone()));
                }
                self.release_attempt_concurrency_locked(&mut st, job_id);
                if let Some(lease) = release {
                    self.release_lease_locked(&mut st, &lease);
                }
                if let Some(lease) = cancel {
                    self.release_lease_locked(&mut st, &lease);
                }
            }
            CommitOutcome::Committed => {
                // Taking the plan must preserve the public state so the terminal
                // transition removes the original entry from the read indexes.
                let Phase::Terminating(mut plan) = std::mem::replace(&mut job.phase, Phase::Queued)
                else {
                    unreachable!()
                };
                job.phase = std::mem::replace(&mut *plan.previous, Phase::Queued);
                self.apply_terminal_locked(&mut st, job_id, *plan, now);
            }
            CommitOutcome::RolledBack(reason) => {
                self.terminal_rolled_back_locked(&mut st, job_id, &reason, now);
            }
            // The outcome may be on disk: stay frozen until a restart recovers it.
            CommitOutcome::Unknown(reason) => self.freeze_locked(&mut st, job_id, &reason),
        }
    }

    /// The terminal commit did not happen. Callers waiting on it are told to
    /// retry; the job stays `Terminating` and the same plan is committed again
    /// after `ROLLBACK_RETRY_MS`.
    fn terminal_rolled_back_locked(&self, st: &mut State, job_id: &str, reason: &str, now: u64) {
        let id = {
            let job = st.jobs.get_mut(job_id).expect("job");
            let error = RuntimeError::unavailable(format!(
                "terminal state was not persisted yet: {reason}"
            ));
            for waiter in job.waiters.drain(..) {
                let _ = waiter.send(Err(error.clone()));
            }
            for waiter in job.finish_waiters.drain(..) {
                let _ = waiter.send(Err(error.clone()));
            }
            Arc::clone(&job.id)
        };
        self.schedule_timer_locked(
            st,
            now.saturating_add(ROLLBACK_RETRY_MS),
            TimerKey::RetryTerminal { job_id: id },
        );
    }

    /// Timer: commit a `Terminating` job's plan again.
    pub(crate) fn retry_terminal_locked(&self, st: &mut State, job_id: &str, now: u64) {
        if st
            .jobs
            .get(job_id)
            .is_some_and(|job| matches!(job.phase, Phase::Terminating(_)) && !job.indeterminate)
        {
            self.commit_terminal_locked(st, job_id, now);
        }
    }

    fn apply_terminal_locked(&self, st: &mut State, job_id: &str, plan: TerminalPlan, now: u64) {
        self.dequeue_locked(st, job_id);
        self.release_attempt_concurrency_locked(st, job_id);
        st.update_job(job_id, |job| {
            job.phase = Phase::Terminal(plan.state);
            job.updated_at_ms = now;
        });
        match plan.state {
            JobState::Succeeded => st.counters.jobs_succeeded += 1,
            JobState::Failed => st.counters.jobs_failed += 1,
            JobState::Cancelled => st.counters.jobs_cancelled += 1,
            JobState::Queued | JobState::Running => {}
        }
        {
            let jobs = &mut st.jobs;
            let released = &mut st.released;
            let terminal_order = &mut st.terminal_order;
            let finished_leases = &mut st.finished_leases;
            let job = jobs.get_mut(job_id).expect("job");
            if !job.timers.is_empty() {
                Self::cancel_timers_into(&mut released.timer_ops, &std::mem::take(&mut job.timers));
            }
            if let Some(timer) = job.total_timer.take() {
                Self::cancel_timers_into(&mut released.timer_ops, &[timer]);
            }
            job.error = plan.error.clone();
            let outputs_arc = if plan.state == JobState::Succeeded {
                Arc::new(plan.outputs)
            } else {
                if !plan.outputs.is_empty() {
                    released.outputs.push(plan.outputs);
                }
                Arc::new(Vec::new())
            };
            let output_bytes = outputs_arc
                .iter()
                .map(|o| o.inline_len() as u64)
                .sum::<u64>();
            job.outputs = (plan.state == JobState::Succeeded).then(|| Arc::clone(&outputs_arc));
            if let Some(attempt) = job.attempt.take() {
                attempt.stream.deactivate();
                job.last_attempt_id = Some(attempt.attempt_id);
                job.last_worker_id = Some(attempt.worker_id);
            }
            if let Some(payload) = job.payload.take() {
                released.payloads.push(payload);
            }
            if let Some(input) = job.input.take() {
                input.abort();
            }
            let (wakers, compacted, notify_consumed) = job.log.append_finished_deferred(
                job.last_attempt_id.clone(),
                FinishedData {
                    state: plan.state,
                    outputs: outputs_arc,
                    error: plan.error,
                    handler_duration_ms: plan.handler_duration_ms,
                },
                now,
                job.durability == Durability::Ephemeral,
            );
            released.push_wakers(wakers);
            if !compacted.is_empty() {
                released.events.push(compacted);
            }
            if notify_consumed {
                released.consumed_notifies.push(Arc::clone(&job.log));
            }
            if !job.meta.metadata.is_empty()
                && let Some(tc) = job
                    .meta
                    .metadata
                    .get("traceparent")
                    .and_then(|v| crate::trace::parse_traceparent(v))
            {
                tracing::debug!(
                    job_id = %job.raw_id,
                    namespace = %job.namespace,
                    state = ?plan.state,
                    attempt_count = job.attempt_count,
                    trace_id = %tc.trace_id,
                    parent_span_id = %tc.parent_id,
                    sampled = tc.sampled,
                    "job terminal committed"
                );
            }
            job.output_bytes = output_bytes;
            let mut waiters = std::mem::take(&mut job.waiters);
            notify_job_waiters(&mut waiters, job);
            for waiter in job.finish_waiters.drain(..) {
                let _ = waiter.send(Ok(FinishStatus::Committed));
            }
            job.input_permit = None;
            terminal_order.push_back((now, Arc::clone(&job.id)));
            if let Some((lease_id, digest)) = plan.finished {
                finished_leases.insert(Arc::clone(&lease_id), (Arc::clone(&job.id), digest));
                job.finished_leases.push(lease_id);
            }
        }
        st.unfinished_jobs -= 1;
        if let Some(lease_id) = plan.release_lease {
            self.release_lease_locked(st, &lease_id);
        }
        if let Some((lease_id, reason)) = plan.cancel_lease {
            self.cancel_lease_locked(st, &lease_id, &reason, now);
        }
        if !st.queued_jobs_empty() {
            self.dispatch_locked(st, now);
        }
        // Keep the count bound as jobs finish, one eviction each, instead of
        // leaving a second's worth to the maintenance pass.
        let max_terminal = self.live().max_terminal_jobs;
        self.evict_excess_terminal_locked(st, max_terminal);
    }

    /// Cancels a job on behalf of a caller. Ephemeral jobs end at once; durable
    /// ones once the terminal commit succeeds. Deferred while a commit for the
    /// job is in flight.
    pub(crate) fn cancel_locked(&self, st: &mut State, job_id: &str, now: u64) {
        let Some(job) = st.jobs.get(job_id) else {
            return;
        };
        let (release_lease, cancel_lease) = match &job.phase {
            Phase::Queued => (None, None),
            Phase::Assigned | Phase::Running => {
                let lease_id = Arc::clone(&job.attempt.as_ref().expect("attempt").lease_id);
                (None, Some(lease_id))
            }
            Phase::Starting => {
                // The start committed but the worker was not told yet.
                let lease_id = Arc::clone(&job.attempt.as_ref().expect("attempt").lease_id);
                (Some(lease_id), None)
            }
            Phase::Accepting | Phase::Terminating(_) | Phase::Terminal(_) => return,
        };
        let reason = job
            .cancel_requested
            .clone()
            .unwrap_or_else(|| "cancelled".to_string());
        let error = Some(ErrorInfo::new(codes::CANCELLED, reason.clone(), false));
        let plan = TerminalPlan {
            release_lease,
            cancel_lease: cancel_lease.map(|lease_id| (lease_id, reason)),
            ..TerminalPlan::new(JobState::Cancelled, error)
        };
        self.finish_job_locked(st, job_id, plan, now);
    }

    // ------------------------------------------------------------ retention

    /// Maintenance: drops terminal jobs past their retention, at most
    /// `MAINTENANCE_EVICTIONS` per pass. `max_terminal_jobs` is enforced as
    /// jobs finish.
    pub(crate) fn evict_terminal_locked(&self, st: &mut State, now: u64) {
        let retention = ms(self.live().terminal_retention);
        for _ in 0..MAINTENANCE_EVICTIONS {
            match st.terminal_order.front() {
                Some((finished_at, _)) if now.saturating_sub(*finished_at) >= retention => {
                    if let Some(evicted) = self.evict_oldest_terminal_locked(st) {
                        st.released.jobs.push(evicted);
                    }
                }
                _ => break,
            }
        }
    }

    /// Restores a metadata-only terminal durable job recovered from the journal
    /// into the in-memory read index without loading outputs or consuming byte
    /// budgets.
    pub(crate) fn insert_recovered_terminal_locked(
        &self,
        st: &mut State,
        stored: crate::journal::StoredJob,
    ) {
        let job_id: Arc<str> = Arc::from(stored.job_id);
        let (namespace, raw_id_str) = decode_scoped_id(&job_id);
        let namespace = namespace_cow(namespace);
        let raw_id = if job_id.as_ref() == raw_id_str {
            Arc::clone(&job_id)
        } else {
            Arc::from(raw_id_str)
        };
        let log = self.new_log(st, Arc::clone(&raw_id));
        log.mark_lost_before_base();
        let updated_at_ms = stored.updated_at_ms;
        let mut job = Job::new(JobInit {
            id: Arc::clone(&job_id),
            raw_id,
            namespace,
            meta: JobMeta::from_spec_without_payload(stored.spec),
            payload: None,
            durability: Durability::Durable,
            spec_hash: stored.spec_hash,
            max_attempts: stored.max_attempts,
            phase: Phase::Terminal(stored.state),
            created_at_ms: stored.created_at_ms,
            updated_at_ms,
            log,
        });
        job.attempt_count = stored.attempt_count;
        job.last_attempt_id = stored.last_attempt_id.map(Arc::<str>::from);
        job.last_worker_id = stored.last_worker_id.map(Arc::<str>::from);
        job.cold_terminal = true;
        job.error = stored.error;
        st.insert_job(job);
        st.terminal_order.push_back((updated_at_ms, job_id));
    }

    pub(crate) fn evict_excess_terminal_locked(&self, st: &mut State, max_terminal: usize) {
        while st.terminal_order.len() > max_terminal {
            let Some(evicted) = self.evict_oldest_terminal_locked(st) else {
                break;
            };
            st.released.jobs.push(evicted);
        }
    }

    /// Takes the oldest terminal job out of memory and returns it for the
    /// caller to free. Durable jobs, their receipts included, stay readable
    /// from the journal.
    pub(crate) fn evict_oldest_terminal_locked(&self, st: &mut State) -> Option<Job> {
        loop {
            let (_, job_id) = st.terminal_order.pop_front()?;
            if !st
                .jobs
                .get(job_id.as_ref())
                .is_some_and(|job| job.is_terminal())
            {
                continue;
            }
            let job = st.remove_job(job_id.as_ref()).expect("job");
            for lease in &job.finished_leases {
                st.finished_leases.remove(lease);
            }
            return Some(job);
        }
    }

    /// Evicts the oldest terminal jobs until they held `needed` bytes of the
    /// result budget (`results`) or of the event budget, or none are left.
    /// Only this runtime's own references go; copies held elsewhere keep
    /// their bytes until dropped.
    pub(crate) fn reclaim_locked(&self, st: &mut State, needed: u64, results: bool) {
        let mut freed = 0u64;
        while freed < needed {
            let Some(evicted) = self.evict_oldest_terminal_locked(st) else {
                return;
            };
            freed += if results {
                evicted.output_bytes
            } else {
                evicted.log.bytes() as u64
            };
            // Freed here, not after the lock: the caller retries at once.
            drop(evicted);
        }
    }
}

pub(crate) enum LeaseEnd {
    Release,
    Cancel(String),
}

fn load_score(session: &super::state::Session) -> f64 {
    let concurrency = session.max_concurrency.max(1) as f64;
    session.active.len() as f64 / concurrency
        + session.load.utilization * 0.5
        + session.load.queued as f64 / concurrency * 0.25
}

fn next_random(rng: &mut u64) -> u64 {
    // xorshift64*
    let mut x = if *rng == 0 {
        0x9E37_79B9_7F4A_7C15
    } else {
        *rng
    };
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    *rng = x;
    x.wrapping_mul(0x2545_F491_4F6C_DD1D)
}

fn rendezvous_hash(affinity_key: &str, worker_id: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in affinity_key
        .as_bytes()
        .iter()
        .chain([0xffu8].iter())
        .chain(worker_id.as_bytes().iter())
    {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash ^= hash >> 30;
    hash = hash.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash ^= hash >> 27;
    hash = hash.wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ (hash >> 31)
}

fn tier_rank_for_session(
    tiers: &[PoolTier],
    pool: &str,
    elapsed_ms: u64,
) -> Option<Reverse<usize>> {
    if tiers.is_empty() {
        return Some(Reverse(0));
    }
    let idx = tiers.iter().position(|t| t.pool == pool)?;
    (elapsed_ms >= ms(tiers[idx].spillover_after)).then_some(Reverse(idx))
}

fn session_rank(
    demand: &super::api::Demand,
    tiers: &[PoolTier],
    session: &Session,
    elapsed_ms: u64,
    spill_open: bool,
) -> Option<(Reverse<usize>, usize)> {
    let tier_rank = tier_rank_for_session(tiers, &session.pool, elapsed_ms)?;
    if !demand
        .required_attributes
        .iter()
        .all(|(key, value)| session.attributes.get(key) == Some(value))
    {
        return None;
    }
    let matches = demand
        .preferred_attributes
        .iter()
        .filter(|(key, value)| session.attributes.get(*key) == Some(value))
        .count();
    if !spill_open && matches < demand.preferred_attributes.len() {
        return None;
    }
    session
        .fits(&demand.required_capacity)
        .then_some((tier_rank, matches))
}

struct SessionSelector<'a> {
    affinity_key: &'a str,
    best_rank: (bool, bool, Reverse<usize>, usize),
    seen: usize,
    sample: [Option<&'a Session>; 2],
    affinity_best: Option<((u64, &'a str), &'a Session)>,
}

impl<'a> SessionSelector<'a> {
    fn new(affinity_key: &'a str) -> Self {
        Self {
            affinity_key,
            best_rank: (false, false, Reverse(usize::MAX), 0),
            seen: 0,
            sample: [None, None],
            affinity_best: None,
        }
    }

    fn consider(
        &mut self,
        session: &'a Session,
        rank: (bool, bool, Reverse<usize>, usize),
        rng: &mut u64,
    ) {
        if self.seen == 0 || rank > self.best_rank {
            self.best_rank = rank;
            self.seen = 0;
            self.sample = [None, None];
            self.affinity_best = None;
        } else if rank < self.best_rank {
            return;
        }
        self.seen += 1;
        match self.seen {
            1 => self.sample[0] = Some(session),
            2 => {
                self.sample[1] = Some(session);
                if next_random(rng) & 1 == 1 {
                    self.sample.swap(0, 1);
                }
            }
            n => {
                let slot = (next_random(rng) % n as u64) as usize;
                if slot < 2 {
                    self.sample[slot] = Some(session);
                }
            }
        }
        if !self.affinity_key.is_empty()
            && (session.active.len() as f64 / session.max_concurrency.max(1) as f64) < 0.85
        {
            let score = (
                rendezvous_hash(self.affinity_key, session.worker_id()),
                session.worker_id(),
            );
            if self.affinity_best.is_none_or(|(best_s, _)| score > best_s) {
                self.affinity_best = Some((score, session));
            }
        }
    }

    fn finish(self) -> Option<&'a Session> {
        match self.seen {
            0 => None,
            1 => self.sample[0],
            _ => {
                if let Some((_, primary)) = self.affinity_best {
                    return Some(primary);
                }
                let a = self.sample[0]?;
                let b = self.sample[1]?;
                Some(if load_score(b) < load_score(a) { b } else { a })
            }
        }
    }
}

/// Picks a session for `job`: avoids previously failed workers/sessions and
/// workers in cooldown, prefers earlier unlocked pool tiers, matches the most
/// preferred attributes, routes `affinity_key` via bounded-load Rendezvous
/// Hashing, and otherwise picks the less loaded of two random sessions.
fn pick_session(
    st: &State,
    job: &Job,
    policy: Option<&InterfacePolicy>,
    candidates: &mut Vec<Arc<str>>,
    now: u64,
    rng: &mut u64,
) -> Option<Arc<str>> {
    let demand = &job.meta.demand;
    let spill_open = match job.meta.policy.spillover_after {
        Some(after) if !demand.preferred_attributes.is_empty() => {
            now >= job.queued_since_ms.saturating_add(ms(after))
        }
        _ => true,
    };
    let tiers = policy.map(|p| p.pool_tiers.as_slice()).unwrap_or(&[]);
    let elapsed_ms = now.saturating_sub(job.queued_since_ms);
    let mut selector = SessionSelector::new(&demand.affinity_key);
    candidates.retain(|id| {
        let Some(session) = st.sessions.get(id).filter(|s| s.free_slots() > 0) else {
            return false;
        };
        let Some((tier_rank, matches)) =
            session_rank(demand, tiers, session, elapsed_ms, spill_open)
        else {
            return true;
        };
        let healthy = !job.failed_workers.contains(session.worker_id())
            && !job.rejected_sessions.contains(&session.id);
        let not_in_cooldown = now >= session.cooldown_until_ms;
        selector.consider(session, (healthy, not_in_cooldown, tier_rank, matches), rng);
        true
    });
    if selector.seen == 0 {
        return None;
    }
    let (best_healthy, best_not_cooled, _, _) = selector.best_rank;
    if (!best_healthy || !best_not_cooled) && elapsed_ms < 5_000 {
        let has_better_peer = st
            .interface_sessions(&job.namespace, &demand.interface)
            .into_iter()
            .flatten()
            .filter_map(|id| st.sessions.get(id))
            .any(|peer| {
                peer.tx.is_some()
                    && !peer.draining
                    && tier_rank_for_session(tiers, &peer.pool, elapsed_ms).is_some()
                    && demand
                        .required_attributes
                        .iter()
                        .all(|(key, value)| peer.attributes.get(key) == Some(value))
                    && demand.required_capacity.iter().all(|(name, needed)| {
                        *needed <= 0
                            || peer
                                .total_capacity
                                .get(name)
                                .is_some_and(|total| *total >= *needed)
                    })
                    && if !best_healthy {
                        !job.failed_workers.contains(peer.worker_id())
                            && !job.rejected_sessions.contains(&peer.id)
                    } else {
                        now >= peer.cooldown_until_ms
                    }
            });
        if has_better_peer {
            return None;
        }
    }
    selector.finish().map(|s| Arc::clone(&s.id))
}

/// Zero-allocation session selector for immediate ephemeral dispatch (`elapsed_ms == 0`).
fn pick_direct_session(
    st: &State,
    namespace: &str,
    meta: &JobMeta,
    policy: Option<&InterfacePolicy>,
    now: u64,
    rng: &mut u64,
) -> Option<Arc<str>> {
    let demand = &meta.demand;
    let sessions = st.interface_sessions(namespace, &demand.interface)?;
    let spill_open = demand.preferred_attributes.is_empty()
        || meta.policy.spillover_after.is_some_and(|d| d.is_zero());
    let tiers = policy.map(|p| p.pool_tiers.as_slice()).unwrap_or(&[]);
    let mut selector = SessionSelector::new(&demand.affinity_key);
    for id in sessions {
        let Some(s) = st.sessions.get(id).filter(|s| s.free_slots() > 0) else {
            continue;
        };
        let Some((tier_rank, matches)) = session_rank(demand, tiers, s, 0, spill_open) else {
            continue;
        };
        selector.consider(
            s,
            (true, now >= s.cooldown_until_ms, tier_rank, matches),
            rng,
        );
    }
    if selector.seen > 0 && !selector.best_rank.1 {
        // Cooldown peer present: defer to normal queue so `has_better_peer` wait applies.
        return None;
    }
    selector.finish().map(|s| Arc::clone(&s.id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_uuid_generator_produces_valid_unique_monotonic_v7_uuids() {
        let mut seen = AHashSet::new();
        let mut prev: Option<String> = None;
        for _ in 0..1_000 {
            let id = new_id();
            let parsed = Uuid::parse_str(&id).expect("valid UUID");
            assert_eq!(parsed.get_version(), Some(uuid::Version::SortRand));
            assert_eq!(parsed.get_variant(), uuid::Variant::RFC4122);
            if let Some(prev_id) = &prev {
                assert!(id > *prev_id, "UUIDv7 must be monotonically increasing");
            }
            prev = Some(id.clone());
            assert!(seen.insert(id), "duplicate UUID generated");
        }

        let mut rng = FastUuidRng::seeded();
        let mut rng_seen = AHashSet::new();
        let mut prev_buf: Option<String> = None;
        let base_ms = 1_700_000_000_000u64;
        for _ in 0..5_000 {
            let buf = rng.next_uuid_buf_at(base_ms);
            let id = std::str::from_utf8(&buf).expect("ASCII").to_owned();
            let parsed = Uuid::parse_str(&id).expect("valid UUID");
            assert_eq!(parsed.get_version(), Some(uuid::Version::SortRand));
            assert_eq!(parsed.get_variant(), uuid::Variant::RFC4122);
            if let Some(prev_id) = &prev_buf {
                assert!(id > *prev_id, "same-ms UUIDv7 must stay strictly ordered");
            }
            prev_buf = Some(id.clone());
            assert!(rng_seen.insert(id), "duplicate same-ms UUID generated");
        }
        for ts in [base_ms - 5, base_ms + 1, base_ms + 10, base_ms + 1_000] {
            let buf = rng.next_uuid_buf_at(ts);
            let id = std::str::from_utf8(&buf).expect("ASCII").to_owned();
            let parsed = Uuid::parse_str(&id).expect("valid UUID");
            assert_eq!(parsed.get_version(), Some(uuid::Version::SortRand));
            assert_eq!(parsed.get_variant(), uuid::Variant::RFC4122);
            if let Some(prev_id) = &prev_buf {
                assert!(id > *prev_id, "UUIDv7 must stay ordered across ms changes");
            }
            prev_buf = Some(id.clone());
            assert!(rng_seen.insert(id), "duplicate UUID generated");
        }

        let now = crate::now_ms();
        let a = new_id_arc_at(now);
        let b = new_id_arc_at(now);
        let c = new_id_arc_at(now + 1);
        assert!(b > a);
        assert!(c > b);
    }
}
