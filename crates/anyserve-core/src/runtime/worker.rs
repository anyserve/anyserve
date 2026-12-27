//! Worker-facing operations: control sessions and attempt data streams.

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use ahash::AHashSet;
use anyserve_proto::v2 as pb;
use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};

use super::Runtime;
use super::api::{
    Capacity, Durability, ErrorInfo, JobState, MAX_INTERFACE_BYTES, Metadata, Object, WorkerLoad,
    codes, is_valid_interface_name, metadata_bytes,
};
use super::events::{InputLog, LogFull};
use super::identity::{hex, outcome_digest_bytes};
use super::machine::{LeaseEnd, new_id, new_id_arc};
use super::state::{AttemptStream, FinishStatus, LeaseDigest, Phase, Session, State, TerminalPlan};
use crate::error::RuntimeError;
use crate::now_ms;
use crate::sharding::parse_lease_shard_prefix;

const BUDGET_RETRY: Duration = Duration::from_millis(250);
const MAX_LOAD_CUSTOM_ENTRIES: usize = 64;
const MAX_LOAD_CUSTOM_KEY_BYTES: usize = 128;
const MAX_LOAD_CUSTOM_TOTAL_KEY_BYTES: usize = 8192;

fn worker_load(load: pb::Load) -> WorkerLoad {
    let utilization = if load.utilization.is_finite() {
        load.utilization.clamp(0.0, 1.0)
    } else {
        0.0
    };
    let mut custom = std::collections::BTreeMap::new();
    let mut key_bytes = 0usize;
    for (k, v) in load.custom {
        if !v.is_finite() || k.is_empty() || k.len() > MAX_LOAD_CUSTOM_KEY_BYTES {
            continue;
        }
        if custom.len() >= MAX_LOAD_CUSTOM_ENTRIES
            || key_bytes + k.len() > MAX_LOAD_CUSTOM_TOTAL_KEY_BYTES
        {
            break;
        }
        key_bytes += k.len();
        custom.insert(k, v);
    }
    WorkerLoad {
        queued: load.queued,
        running: load.running,
        utilization,
        custom,
    }
}

pub(crate) struct SessionHandle {
    pub session_id: String,
    pub connection: u64,
    pub messages: mpsc::Receiver<pb::ServerMessage>,
}

#[derive(Debug)]
pub(crate) enum WorkerOpenError {
    Unauthenticated(&'static str),
    Runtime(RuntimeError),
}

impl WorkerOpenError {
    fn check_auth(
        auth: &crate::auth::AuthPolicy,
        principal: &crate::auth::Principal,
    ) -> Result<(), Self> {
        auth.check_principal(principal)
            .map_err(|_| Self::Unauthenticated(crate::auth::INVALIDATED_TOKEN_MESSAGE))
    }
}

impl From<RuntimeError> for WorkerOpenError {
    fn from(err: RuntimeError) -> Self {
        Self::Runtime(err)
    }
}

impl From<WorkerOpenError> for tonic::Status {
    fn from(err: WorkerOpenError) -> Self {
        match err {
            WorkerOpenError::Unauthenticated(msg) => tonic::Status::unauthenticated(msg),
            WorkerOpenError::Runtime(err) => err.into(),
        }
    }
}

pub(crate) enum AttemptLink {
    Live {
        lease_id: String,
        resume_from: u64,
        ephemeral: bool,
        inputs: Option<InputPlan>,
        stream: Arc<AttemptStream>,
    },
    Replay {
        lease_id: String,
    },
}

impl AttemptLink {
    pub(crate) fn lease_id(&self) -> &str {
        match self {
            Self::Live { lease_id, .. } | Self::Replay { lease_id } => lease_id,
        }
    }
}

pub(crate) struct InputPlan {
    pub objects: Vec<Object>,
    pub params: Bytes,
    pub streaming: Option<Arc<InputLog>>,
}

pub(crate) enum AttemptOutcome {
    Succeeded,
    Failed(ErrorInfo),
    Cancelled,
}

pub(crate) struct PendingFrame {
    pub(crate) frame: pb::Frame,
    pub(crate) metadata: Metadata,
    pub(crate) charged: usize,
}

pub(crate) enum BatchFrameOutcome {
    Done {
        pushed_count: usize,
        last_seq: u64,
        charged_bytes: usize,
    },
    Full {
        pushed_count: usize,
        last_seq: u64,
        charged_bytes: usize,
    },
}

pub(crate) enum FinishAttemptStep {
    Ready(FinishStatus),
    WaitCommit(oneshot::Receiver<Result<FinishStatus, RuntimeError>>),
    CheckDisk { lease_id: String, digest: [u8; 32] },
}

enum AppendFrameOutcome {
    Done(u64),
    Full {
        cause: LogFull,
        log: Arc<super::events::JobLog>,
    },
}

fn try_append_frame(
    stream: &AttemptStream,
    frame: &mut pb::Frame,
    metadata: &mut Metadata,
    now: u64,
    last_try: bool,
) -> Result<AppendFrameOutcome, RuntimeError> {
    let mut st = stream.state.lock();
    if !st.active {
        return Err(RuntimeError::stale("lease is no longer active"));
    }
    if frame.sequence <= st.last_frame_seq {
        return Ok(AppendFrameOutcome::Done(st.last_frame_seq));
    }
    if frame.sequence != st.last_frame_seq + 1 {
        return Err(RuntimeError::invalid(format!(
            "frame sequence {} does not follow {}",
            frame.sequence, st.last_frame_seq
        )));
    }
    let Some(log) = st.log.as_ref() else {
        return Err(RuntimeError::stale("lease is no longer active"));
    };
    match log.append_output_owned(
        &stream.attempt_id,
        &mut frame.data,
        metadata,
        frame.progress,
        now,
        last_try,
    ) {
        Ok((_, wakers)) => {
            st.last_frame_seq = frame.sequence;
            if stream.streamed && !frame.progress {
                st.exposed = true;
            }
            drop(st);
            wakers.wake();
            Ok(AppendFrameOutcome::Done(frame.sequence))
        }
        Err(cause) => Ok(AppendFrameOutcome::Full {
            cause,
            log: Arc::clone(log),
        }),
    }
}

struct ValidatedHello {
    worker_id: String,
    resume_session_id: String,
    pool: String,
    interfaces: BTreeSet<String>,
    attributes: Metadata,
    metadata: Metadata,
    total_capacity: Capacity,
    max_concurrency: u32,
    held_lease_ids: Vec<String>,
}

struct SessionConnect {
    validated: ValidatedHello,
    namespace: String,
    forced_pool: Option<String>,
    token_jti: Option<String>,
    token_exp: Option<u64>,
    resume: bool,
    tx: mpsc::Sender<pb::ServerMessage>,
    connection: u64,
    now: u64,
}

fn active_session_mut<'a>(
    st: &'a mut State,
    session_id: &str,
    connection: u64,
) -> Result<&'a mut Session, RuntimeError> {
    st.sessions
        .get_mut(session_id)
        .filter(|s| s.connection == connection && s.tx.is_some())
        .ok_or_else(|| RuntimeError::stale("session is no longer current"))
}

impl Runtime {
    #[cfg(test)]
    pub(crate) fn open_session(&self, hello: pb::Hello) -> Result<SessionHandle, RuntimeError> {
        self.open_session_for(
            hello,
            crate::auth::Principal {
                role: crate::auth::Role::Worker,
                ..Default::default()
            },
            &crate::auth::AuthPolicy::default(),
        )
        .map_err(|err| match err {
            WorkerOpenError::Runtime(err) => err,
            WorkerOpenError::Unauthenticated(msg) => RuntimeError::invalid(msg),
        })
    }

    pub(crate) fn open_session_for(
        &self,
        hello: pb::Hello,
        principal: crate::auth::Principal,
        auth: &crate::auth::AuthPolicy,
    ) -> Result<SessionHandle, WorkerOpenError> {
        self.ensure_active_leader()?;
        let validated = self.validate_hello(hello, principal.forced_pool.as_deref())?;
        let inner = &self.inner;
        let mut st = inner.lock();
        let now = now_ms();
        WorkerOpenError::check_auth(auth, &principal)?;
        if st.shutting_down {
            return Err(RuntimeError::unavailable("runtime is shutting down").into());
        }
        let namespace = principal.namespace;
        let resume = !validated.resume_session_id.is_empty()
            && st
                .sessions
                .get(validated.resume_session_id.as_str())
                .is_some_and(|s| {
                    s.worker_id() == validated.worker_id && s.namespace() == namespace
                });
        self.check_session_quotas(
            &st,
            &namespace,
            &validated.interfaces,
            resume.then_some(validated.resume_session_id.as_str()),
        )?;
        st.connection_seq += 1;
        let connection = st.connection_seq;
        let cap =
            (validated.max_concurrency as usize * 4 + validated.held_lease_ids.len() + 8).max(64);
        let (tx, messages) = mpsc::channel(cap);
        let worker_id = validated.worker_id.clone();
        let (session_id, was_draining, held_lease_ids) = self.upsert_session(
            &mut st,
            SessionConnect {
                validated,
                namespace: namespace.clone(),
                forced_pool: principal.forced_pool,
                token_jti: principal.jti,
                token_exp: principal.exp,
                resume,
                tx: tx.clone(),
                connection,
                now,
            },
        );
        let (resumed, fenced) = self.reconcile_held_leases(
            &mut st,
            &session_id,
            &namespace,
            &worker_id,
            held_lease_ids,
            now,
        );
        self.send_welcome_frames(
            &tx,
            &session_id,
            st.generation,
            resumed,
            was_draining,
            fenced,
        );
        inner.dispatch_locked(&mut st, now);
        Ok(SessionHandle {
            session_id: session_id.to_string(),
            connection,
            messages,
        })
    }

    fn validate_hello(
        &self,
        hello: pb::Hello,
        forced_pool: Option<&str>,
    ) -> Result<ValidatedHello, RuntimeError> {
        let limits = &self.inner.config.limits;
        let ident = limits.max_identifier_bytes as usize;
        if hello.interfaces.is_empty() {
            return Err(RuntimeError::invalid("Hello.interfaces is required"));
        }
        if hello.interfaces.len() > limits.max_objects as usize
            || !hello.interfaces.iter().all(|i| is_valid_interface_name(i))
        {
            return Err(RuntimeError::invalid(format!(
                "Hello.interfaces entries must be 1..={MAX_INTERFACE_BYTES} bytes and at most {} interfaces",
                limits.max_objects
            )));
        }
        if hello.worker_id.len() > ident
            || hello.resume_session_id.len() > ident
            || hello.pool.len() > ident
        {
            return Err(RuntimeError::invalid(format!(
                "Hello identifiers must be at most {ident} bytes"
            )));
        }
        if hello.held_lease_ids.len() > limits.max_objects as usize {
            return Err(RuntimeError::invalid("too many held leases"));
        }
        if hello.max_concurrency > 65_536 {
            return Err(RuntimeError::invalid(
                "Hello.max_concurrency must be at most 65536",
            ));
        }
        if hello.total_capacity.len() > limits.max_objects as usize {
            return Err(RuntimeError::invalid(format!(
                "Hello.total_capacity may contain at most {} entries",
                limits.max_objects
            )));
        }
        let mut cap_key_bytes = 0usize;
        for (k, v) in &hello.total_capacity {
            if k.is_empty() || k.len() > ident {
                return Err(RuntimeError::invalid(format!(
                    "Hello.total_capacity keys must be 1..={ident} bytes"
                )));
            }
            if *v < 0 {
                return Err(RuntimeError::invalid(
                    "Hello.total_capacity values cannot be negative",
                ));
            }
            cap_key_bytes += k.len();
        }
        let attributes: Metadata = hello.attributes.into_iter().collect();
        let metadata: Metadata = hello.metadata.into_iter().collect();
        let limit = limits.max_metadata_bytes as usize;
        let iface_bytes: usize = hello.interfaces.iter().map(String::len).sum();
        if metadata_bytes(&attributes) + metadata_bytes(&metadata) + iface_bytes + cap_key_bytes
            > limit
        {
            return Err(RuntimeError::invalid(format!(
                "worker attributes and metadata exceed {limit} bytes"
            )));
        }
        Ok(ValidatedHello {
            worker_id: if hello.worker_id.trim().is_empty() {
                new_id()
            } else {
                hello.worker_id
            },
            resume_session_id: hello.resume_session_id,
            pool: forced_pool.map(str::to_owned).unwrap_or(hello.pool),
            interfaces: hello.interfaces.into_iter().collect(),
            attributes,
            metadata,
            total_capacity: hello.total_capacity.into_iter().collect(),
            max_concurrency: hello.max_concurrency.max(1),
            held_lease_ids: hello.held_lease_ids,
        })
    }

    fn check_session_quotas(
        &self,
        st: &State,
        namespace: &str,
        interfaces: &BTreeSet<String>,
        resuming_id: Option<&str>,
    ) -> Result<(), RuntimeError> {
        let inner = &self.inner;
        let quotas = inner.config.tenant_quotas.resolve_for(namespace);
        if resuming_id.is_none() {
            if st.sessions.len() >= inner.live().max_sessions {
                return Err(RuntimeError::exhausted("worker session limit reached"));
            }
            let check_ns = quotas.max_sessions_per_namespace.is_some();
            let check_prefix =
                quotas.matched_prefix.is_some() && quotas.max_total_sessions.is_some();
            if check_ns || check_prefix {
                let prefix = quotas.matched_prefix.unwrap_or_default();
                let (mut ns_sessions, mut prefix_sessions) = (0usize, 0usize);
                for s in st.sessions.values() {
                    if check_ns && s.namespace() == namespace {
                        ns_sessions += 1;
                    }
                    if check_prefix && s.namespace().starts_with(prefix) {
                        prefix_sessions += 1;
                    }
                }
                if quotas
                    .max_sessions_per_namespace
                    .is_some_and(|limit| ns_sessions >= limit)
                {
                    return Err(RuntimeError::exhausted(format!(
                        "worker session limit reached for namespace '{namespace}'"
                    )));
                }
                if let (Some(prefix), Some(limit)) =
                    (quotas.matched_prefix, quotas.max_total_sessions)
                    && prefix_sessions >= limit
                {
                    return Err(RuntimeError::exhausted(format!(
                        "worker session limit reached for namespace prefix '{prefix}'"
                    )));
                }
            }
        }
        if let Some(limit) = quotas.max_interfaces_per_namespace {
            let kept_other = st.sessions_by_interface.get(namespace).map_or(0, |m| {
                m.iter()
                    .filter(|(iface, ids)| {
                        !interfaces.contains(iface.as_str())
                            && match resuming_id {
                                Some(sid) => ids.len() > 1 || !ids.contains(sid),
                                None => !ids.is_empty(),
                            }
                    })
                    .count()
            });
            if kept_other + interfaces.len() > limit {
                return Err(RuntimeError::exhausted(format!(
                    "registered interface limit reached for namespace '{namespace}'"
                )));
            }
        }
        Ok(())
    }

    fn upsert_session(&self, st: &mut State, c: SessionConnect) -> (Arc<str>, bool, Vec<String>) {
        let session_id: Arc<str> = if c.resume {
            Arc::from(c.validated.resume_session_id)
        } else {
            new_id_arc()
        };
        let mut was_draining = false;
        if c.resume {
            st.unindex_session(&session_id);
            let s = st.sessions.get_mut(&session_id).expect("resumed session");
            was_draining = s.draining;
            s.pool = c.validated.pool;
            s.forced_pool = c.forced_pool;
            s.token_jti = c.token_jti;
            s.token_exp = c.token_exp;
            s.interfaces = c.validated.interfaces;
            s.attributes = c.validated.attributes;
            s.metadata = c.validated.metadata;
            s.total_capacity = c.validated.total_capacity;
            s.max_concurrency = c.validated.max_concurrency;
            s.reported_free = c.validated.max_concurrency;
            s.assigned_since_report = 0;
            s.tx = Some(c.tx);
            s.connection = c.connection;
            s.disconnected_at_ms = None;
            s.last_seen_ms = c.now;
        } else {
            st.sessions.insert(
                Arc::clone(&session_id),
                Session {
                    id: Arc::clone(&session_id),
                    worker_key: (Arc::from(c.namespace), Arc::from(c.validated.worker_id)),
                    pool: c.validated.pool,
                    forced_pool: c.forced_pool,
                    token_jti: c.token_jti,
                    token_exp: c.token_exp,
                    interfaces: c.validated.interfaces,
                    attributes: c.validated.attributes,
                    metadata: c.validated.metadata,
                    total_capacity: c.validated.total_capacity,
                    max_concurrency: c.validated.max_concurrency,
                    reported_free: c.validated.max_concurrency,
                    assigned_since_report: 0,
                    active: AHashSet::new(),
                    reserved: Default::default(),
                    load: WorkerLoad::default(),
                    draining: false,
                    tx: Some(c.tx),
                    connection: c.connection,
                    connected_at_ms: c.now,
                    last_seen_ms: c.now,
                    disconnected_at_ms: None,
                    consecutive_failures: 0,
                    cooldown_until_ms: 0,
                },
            );
        }
        st.index_session(&session_id);
        if let Some(record) = st.upsert_live_worker(&session_id, c.now)
            && self.inner.worker_registry_enabled()
        {
            self.inner
                .persist_worker_op(crate::journal::JournalOp::WorkerUpsert(Box::new(record)));
        }
        (session_id, was_draining, c.validated.held_lease_ids)
    }

    fn reconcile_held_leases(
        &self,
        st: &mut State,
        session_id: &Arc<str>,
        namespace: &str,
        worker_id: &str,
        held_lease_ids: Vec<String>,
        now: u64,
    ) -> (Vec<String>, Vec<String>) {
        let held: BTreeSet<String> = held_lease_ids.into_iter().collect();
        let (mut resumed, mut fenced) = (Vec::new(), Vec::new());
        for lease_id in &held {
            let movable = st.leases.get(lease_id.as_str()).is_some_and(|l| {
                !l.cancelling
                    && st
                        .sessions
                        .get(&l.session_id)
                        .is_some_and(|o| o.worker_id() == worker_id && o.namespace() == namespace)
            });
            if !movable {
                fenced.push(lease_id.clone());
                continue;
            }
            let (lease_arc, prev, job_id, meta) = {
                let (k, l) = st.leases.get_key_value(lease_id.as_str()).expect("lease");
                (
                    Arc::clone(k),
                    Arc::clone(&l.session_id),
                    Arc::clone(&l.job_id),
                    Arc::clone(&l.meta),
                )
            };
            st.leases
                .get_mut(lease_id.as_str())
                .expect("lease")
                .session_id = Arc::clone(session_id);
            if let Some(old) = st.sessions.get_mut(&prev) {
                old.detach(lease_id, &meta.demand.required_capacity);
            }
            st.sessions
                .get_mut(session_id)
                .expect("session")
                .attach(lease_arc, &meta.demand.required_capacity);
            if let Some(a) = st.jobs.get_mut(&job_id).and_then(|j| j.attempt.as_mut()) {
                a.session_id = Arc::clone(session_id);
            }
            resumed.push(lease_id.clone());
        }
        let forgotten: Vec<Arc<str>> = st.sessions[session_id]
            .active
            .iter()
            .filter(|l| !held.contains(l.as_ref()))
            .cloned()
            .collect();
        for lease_id in forgotten {
            self.lease_lost_locked(st, &lease_id, now);
        }
        (resumed, fenced)
    }

    fn send_welcome_frames(
        &self,
        tx: &mpsc::Sender<pb::ServerMessage>,
        session_id: &str,
        generation: u64,
        resumed: Vec<String>,
        was_draining: bool,
        fenced: Vec<String>,
    ) {
        let live = self.inner.live();
        let limits = &self.inner.config.limits;
        let _ = tx.try_send(pb::ServerMessage {
            msg: Some(pb::server_message::Msg::Welcome(pb::Welcome {
                session_id: session_id.to_owned(),
                generation,
                heartbeat_interval_ms: u32::try_from(live.heartbeat_interval.as_millis())
                    .unwrap_or(u32::MAX),
                heartbeat_timeout_ms: u32::try_from(live.heartbeat_timeout.as_millis())
                    .unwrap_or(u32::MAX),
                limits: Some(pb::Limits {
                    max_control_message_bytes: limits.max_control_message_bytes,
                    max_chunk_bytes: limits.max_chunk_bytes,
                    attempt_window_bytes: limits.attempt_window_bytes,
                    assign_inline_limit: limits.assign_inline_limit,
                }),
                resumed_lease_ids: resumed,
            })),
        });
        if was_draining {
            let _ = tx.try_send(pb::ServerMessage {
                msg: Some(pb::server_message::Msg::Drain(pb::Drain {})),
            });
        }
        for lease_id in fenced {
            let _ = tx.try_send(pb::ServerMessage {
                msg: Some(pb::server_message::Msg::Fence(pb::Fence {
                    lease_id,
                    reason: "lease is not held by this worker in the current generation".into(),
                })),
            });
        }
    }

    fn lease_lost_locked(&self, st: &mut State, lease_id: &str, now: u64) {
        let Some(lease) = st.leases.get(lease_id) else {
            return;
        };
        if lease.cancelling {
            self.inner.release_lease_locked(st, lease_id);
            return;
        }
        let job_id = Arc::clone(&lease.job_id);
        let Some(job) = st.jobs.get(&job_id) else {
            self.inner.release_lease_locked(st, lease_id);
            return;
        };
        let current = job
            .attempt
            .as_ref()
            .is_some_and(|a| a.lease_id.as_ref() == lease_id);
        if current && matches!(job.phase, Phase::Starting) {
            return;
        }
        if current && matches!(job.phase, Phase::Assigned | Phase::Running) {
            self.inner.attempt_ended_locked(
                st,
                &job_id,
                ErrorInfo::new(codes::WORKER_LOST, "worker no longer holds the lease", true),
                LeaseEnd::Release,
                None,
                now,
            );
        } else {
            self.inner.release_lease_locked(st, lease_id);
        }
    }

    fn apply_session_message_locked(
        &self,
        st: &mut State,
        session_id: &str,
        connection: u64,
        message: pb::worker_message::Msg,
        now: u64,
        should_dispatch: &mut bool,
    ) -> Result<(), RuntimeError> {
        let inner = &self.inner;
        let (session_arc_id, worker_key, draining_leases) = {
            let session = active_session_mut(st, session_id, connection)?;
            if matches!(message, pb::worker_message::Msg::Hello(_)) {
                return Err(RuntimeError::invalid("Hello may only open a session"));
            }
            session.last_seen_ms = now;
            let worker_key = session.worker_key.clone();
            let sid = Arc::clone(&session.id);
            let mut leases = Vec::new();
            match &message {
                pb::worker_message::Msg::Credit(c) => {
                    session.reported_free = c.free_slots;
                    session.assigned_since_report = 0;
                    *should_dispatch = true;
                }
                pb::worker_message::Msg::Heartbeat(hb) => {
                    if let Some(load) = hb.load.clone() {
                        session.load = worker_load(load);
                    }
                }
                pb::worker_message::Msg::Draining(d) => {
                    session.draining = true;
                    if d.preempting {
                        leases = session.active.iter().cloned().collect();
                    }
                }
                pb::worker_message::Msg::CancelAck(_) | pb::worker_message::Msg::AssignReply(_) => {
                }
                pb::worker_message::Msg::Hello(_) => unreachable!(),
            }
            (sid, worker_key, leases)
        };
        match message {
            pb::worker_message::Msg::Draining(d) if d.preempting => {
                for lease_id in draining_leases {
                    let Some(lease) = st.leases.get(&lease_id).filter(|l| !l.cancelling) else {
                        continue;
                    };
                    let job_id = Arc::clone(&lease.job_id);
                    let preemptable = st.jobs.get(&job_id).is_some_and(|job| {
                        matches!(job.phase, Phase::Assigned | Phase::Running)
                            && job.attempt.as_ref().is_some_and(|a| {
                                a.lease_id == lease_id && a.stream.try_deactivate_if_unexposed()
                            })
                    });
                    if preemptable {
                        inner.attempt_ended_locked(
                            st,
                            &job_id,
                            ErrorInfo::new(
                                codes::WORKER_PREEMPTED,
                                "worker preempted while draining",
                                true,
                            ),
                            LeaseEnd::Cancel(codes::WORKER_PREEMPTED.to_string()),
                            None,
                            now,
                        );
                        *should_dispatch = true;
                    }
                }
            }
            pb::worker_message::Msg::CancelAck(ack) => {
                if st
                    .leases
                    .get(ack.lease_id.as_str())
                    .is_some_and(|l| l.session_id.as_ref() == session_id && l.cancelling)
                {
                    inner.release_lease_locked(st, &ack.lease_id);
                    *should_dispatch = true;
                }
            }
            pb::worker_message::Msg::AssignReply(reply) => {
                let job_id = st
                    .leases
                    .get(reply.lease_id.as_str())
                    .filter(|l| l.session_id.as_ref() == session_id && !l.cancelling)
                    .map(|l| Arc::clone(&l.job_id))
                    .ok_or_else(|| RuntimeError::stale("lease is not active on this session"))?;
                let job = st.jobs.get_mut(&job_id).expect("leased job");
                let current = job
                    .attempt
                    .as_ref()
                    .is_some_and(|a| a.lease_id.as_ref() == reply.lease_id);
                if current && reply.accepted {
                    if matches!(job.phase, Phase::Assigned) {
                        st.update_job(&job_id, |j| {
                            j.phase = Phase::Running;
                            j.updated_at_ms = now;
                        });
                    }
                } else if current && matches!(job.phase, Phase::Assigned | Phase::Running) {
                    job.rejected_sessions.insert(session_arc_id);
                    let reason = if reply.reject_reason.is_empty() {
                        "worker rejected the assignment".to_string()
                    } else {
                        super::api::truncate_utf8(
                            reply.reject_reason,
                            super::api::MAX_ERROR_MESSAGE_BYTES,
                        )
                    };
                    inner.attempt_ended_locked(
                        st,
                        &job_id,
                        ErrorInfo::new(codes::WORKER_REJECTED, reason, true),
                        LeaseEnd::Release,
                        None,
                        now,
                    );
                    *should_dispatch = true;
                }
            }
            _ => {}
        }
        if let Some(record) = st.workers.get_mut(&worker_key) {
            record.last_seen_ms = record.last_seen_ms.max(now);
        }
        Ok(())
    }

    pub(crate) fn session_message(
        &self,
        session_id: &str,
        connection: u64,
        message: pb::worker_message::Msg,
    ) -> Result<(), RuntimeError> {
        self.ensure_active_leader()?;
        let mut st = self.inner.lock();
        let now = now_ms();
        let mut should_dispatch = false;
        let res = self.apply_session_message_locked(
            &mut st,
            session_id,
            connection,
            message,
            now,
            &mut should_dispatch,
        );
        if should_dispatch && !st.queued_jobs_empty() {
            self.inner.dispatch_locked(&mut st, now);
        }
        res
    }

    pub(crate) fn session_messages_batch(
        &self,
        session_id: &str,
        connection: u64,
        messages: &mut Vec<pb::worker_message::Msg>,
    ) -> Vec<RuntimeError> {
        let mut errors = Vec::new();
        if messages.is_empty() {
            return errors;
        }
        if let Err(err) = self.ensure_active_leader() {
            messages.clear();
            errors.push(err);
            return errors;
        }
        let mut st = self.inner.lock();
        let now = now_ms();
        let mut should_dispatch = false;
        for msg in messages.drain(..) {
            if let Err(err) = self.apply_session_message_locked(
                &mut st,
                session_id,
                connection,
                msg,
                now,
                &mut should_dispatch,
            ) {
                errors.push(err);
            }
        }
        if should_dispatch && !st.queued_jobs_empty() {
            self.inner.dispatch_locked(&mut st, now);
        }
        errors
    }

    pub(crate) fn session_closed(&self, session_id: &str, connection: u64) {
        let mut st = self.inner.lock();
        if st
            .sessions
            .get(session_id)
            .is_some_and(|s| s.connection == connection)
        {
            self.inner.disconnect_locked(&mut st, session_id, now_ms());
        }
    }

    pub fn drain_session(
        &self,
        namespace: Option<&str>,
        session_id: &str,
    ) -> Result<(), RuntimeError> {
        self.ensure_active_leader()?;
        let mut st = self.inner.lock();
        let session = st
            .sessions
            .get_mut(session_id)
            .filter(|s| namespace.is_none_or(|ns| s.namespace() == ns))
            .ok_or_else(|| RuntimeError::not_found("worker session", session_id))?;
        session.draining = true;
        self.inner.send_locked(
            &mut st,
            session_id,
            pb::server_message::Msg::Drain(pb::Drain {}),
            now_ms(),
        );
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn open_attempt(
        &self,
        open: &pb::AttemptOpen,
    ) -> Result<(AttemptLink, u64), RuntimeError> {
        let principal = crate::auth::Principal {
            role: crate::auth::Role::Worker,
            ..Default::default()
        };
        self.open_attempt_for(&principal, &crate::auth::AuthPolicy::default(), open)
            .await
            .map_err(|err| match err {
                WorkerOpenError::Runtime(err) => err,
                WorkerOpenError::Unauthenticated(msg) => RuntimeError::invalid(msg),
            })
    }

    pub(crate) async fn open_attempt_for(
        &self,
        principal: &crate::auth::Principal,
        auth: &crate::auth::AuthPolicy,
        open: &pb::AttemptOpen,
    ) -> Result<(AttemptLink, u64), WorkerOpenError> {
        self.ensure_active_leader()?;
        let stale = || {
            RuntimeError::stale(
                "lease is not active in this generation and has no recorded outcome",
            )
            .into()
        };
        if let Some(prefix_shard) = parse_lease_shard_prefix(&open.lease_id)
            && (prefix_shard >= self.shard_count() || prefix_shard != self.shard_id())
        {
            return Err(stale());
        }
        if let Some(opened) = self.open_attempt_in_memory(principal, auth, open)? {
            return Ok(opened);
        }
        if let Some((job_id, _)) = self.receipt_on_disk(&open.lease_id).await?
            && super::identity::decode_scoped_id(&job_id).0 == principal.namespace
        {
            WorkerOpenError::check_auth(auth, principal)?;
            return Ok((
                AttemptLink::Replay {
                    lease_id: open.lease_id.clone(),
                },
                0,
            ));
        }
        Err(stale())
    }

    pub(crate) fn reclaim_results(&self, needed: usize) {
        let mut st = self.inner.lock();
        self.inner.reclaim_locked(&mut st, needed as u64, true);
    }

    async fn receipt_on_disk(
        &self,
        lease_id: &str,
    ) -> Result<Option<(String, String)>, RuntimeError> {
        match &self.inner.journal {
            None => Ok(None),
            Some(j) => j
                .receipt(lease_id)
                .await
                .map_err(|e| RuntimeError::unavailable(format!("read journal: {e:#}"))),
        }
    }

    fn open_attempt_in_memory(
        &self,
        principal: &crate::auth::Principal,
        auth: &crate::auth::AuthPolicy,
        open: &pb::AttemptOpen,
    ) -> Result<Option<(AttemptLink, u64)>, WorkerOpenError> {
        WorkerOpenError::check_auth(auth, principal)?;
        let ns = principal.namespace.as_str();
        let opened = {
            let mut st = self.inner.lock();
            if open.generation == st.generation
                && let Some(lease) = st
                    .leases
                    .get(open.lease_id.as_str())
                    .filter(|l| !l.cancelling)
            {
                let job_id = Arc::clone(&lease.job_id);
                let job = st.jobs.get_mut(&job_id).expect("leased job");
                if job.namespace.as_ref() != ns {
                    return Err(RuntimeError::stale(
                        "lease is not active in this generation and has no recorded outcome",
                    )
                    .into());
                }
                let Some(attempt) = job
                    .attempt
                    .as_ref()
                    .filter(|a| a.lease_id.as_ref() == open.lease_id)
                else {
                    return Err(
                        RuntimeError::stale("lease is not the job's current attempt").into(),
                    );
                };
                let (ephemeral, stream) = (
                    job.durability == Durability::Ephemeral,
                    Arc::clone(&attempt.stream),
                );
                let inputs = attempt
                    .inputs_via_attempt
                    .then(|| (job.payload.clone(), job.input.clone()));
                job.mark_running_if_assigned();
                Some(Ok((ephemeral, stream, inputs)))
            } else if let Some((job_id, _)) = st.finished_leases.get(open.lease_id.as_str())
                && super::identity::decode_scoped_id(job_id).0 == ns
            {
                Some(Err(()))
            } else {
                None
            }
        };
        match opened {
            Some(Ok((ephemeral, stream, inputs))) => {
                let resume_from = stream.last_frame_seq();
                let inputs = inputs.map(|(payload, streaming)| match payload {
                    Some(p) => InputPlan {
                        objects: p.inputs.clone(),
                        params: p.params.clone(),
                        streaming,
                    },
                    None => InputPlan {
                        objects: Vec::new(),
                        params: Bytes::new(),
                        streaming,
                    },
                });
                Ok(Some((
                    AttemptLink::Live {
                        lease_id: open.lease_id.clone(),
                        resume_from,
                        ephemeral,
                        inputs,
                        stream,
                    },
                    resume_from,
                )))
            }
            Some(Err(())) => Ok(Some((
                AttemptLink::Replay {
                    lease_id: open.lease_id.clone(),
                },
                0,
            ))),
            None => Ok(None),
        }
    }

    pub(crate) fn prepare_frame(&self, mut frame: pb::Frame) -> Result<PendingFrame, RuntimeError> {
        let limits = &self.inner.config.limits;
        if frame.data.len() > limits.max_chunk_bytes as usize {
            return Err(RuntimeError::invalid(format!(
                "frame of {} bytes exceeds max_chunk_bytes {}",
                frame.data.len(),
                limits.max_chunk_bytes
            )));
        }
        let metadata = if frame.metadata.is_empty() {
            Metadata::new()
        } else {
            let meta: Metadata = std::mem::take(&mut frame.metadata).into_iter().collect();
            if metadata_bytes(&meta) > limits.max_metadata_bytes as usize {
                return Err(RuntimeError::invalid("frame metadata is too large"));
            }
            meta
        };
        let charged = frame.data.len() + 64;
        Ok(PendingFrame {
            frame,
            metadata,
            charged,
        })
    }

    pub(crate) fn try_push_frames_batch(
        &self,
        stream: &Arc<AttemptStream>,
        pending: &mut VecDeque<PendingFrame>,
    ) -> Result<BatchFrameOutcome, RuntimeError> {
        if !self.inner.has_valid_lease_now() {
            return Err(RuntimeError::unavailable(
                "control plane lost its leadership lease",
            ));
        }
        if pending.is_empty() {
            return Ok(BatchFrameOutcome::Done {
                pushed_count: 0,
                last_seq: 0,
                charged_bytes: 0,
            });
        }
        let now = now_ms();
        let (result, wakers) = {
            let mut st = stream.state.lock();
            let state = &mut *st;
            if !state.active {
                return Err(RuntimeError::stale("lease is no longer active"));
            }
            let Some(log) = state.log.as_ref() else {
                return Err(RuntimeError::stale("lease is no longer active"));
            };
            let (last_frame_seq, exposed) = (&mut state.last_frame_seq, &mut state.exposed);
            let (mut pushed_count, mut last_seq, mut charged_bytes) = (0, *last_frame_seq, 0usize);
            log.append_output_batch_owned(&stream.attempt_id, now, |batch| {
                while let Some(front) = pending.front_mut() {
                    if front.frame.sequence <= *last_frame_seq {
                        let dup = pending.pop_front().unwrap();
                        pushed_count += 1;
                        last_seq = *last_frame_seq;
                        charged_bytes = charged_bytes.saturating_add(dup.charged);
                        continue;
                    }
                    if front.frame.sequence != *last_frame_seq + 1 {
                        return Err(RuntimeError::invalid(format!(
                            "frame sequence {} does not follow {}",
                            front.frame.sequence, *last_frame_seq
                        )));
                    }
                    match batch.push_owned(
                        &mut front.frame.data,
                        &mut front.metadata,
                        front.frame.progress,
                        false,
                    ) {
                        Ok(_) => {
                            let pushed = pending.pop_front().unwrap();
                            *last_frame_seq = pushed.frame.sequence;
                            if stream.streamed && !pushed.frame.progress {
                                *exposed = true;
                            }
                            pushed_count += 1;
                            last_seq = pushed.frame.sequence;
                            charged_bytes = charged_bytes.saturating_add(pushed.charged);
                        }
                        Err(_) => {
                            return Ok(BatchFrameOutcome::Full {
                                pushed_count,
                                last_seq,
                                charged_bytes,
                            });
                        }
                    }
                }
                Ok(BatchFrameOutcome::Done {
                    pushed_count,
                    last_seq,
                    charged_bytes,
                })
            })
        };
        wakers.wake();
        result
    }

    pub(crate) async fn push_frame_live_with_meta(
        &self,
        lease_id: &str,
        stream: &Arc<AttemptStream>,
        mut frame: pb::Frame,
        mut metadata: Metadata,
    ) -> Result<u64, RuntimeError> {
        let mut reclaimed = false;
        let mut stall_deadline: Option<(Duration, tokio::time::Instant)> = None;
        loop {
            if !self.inner.has_valid_lease_now() {
                return Err(RuntimeError::unavailable(
                    "control plane lost its leadership lease",
                ));
            }
            let log =
                match try_append_frame(stream, &mut frame, &mut metadata, now_ms(), reclaimed)? {
                    AppendFrameOutcome::Done(seq) => return Ok(seq),
                    AppendFrameOutcome::Full {
                        cause: LogFull::BudgetFull,
                        ..
                    } if !reclaimed => {
                        let needed = (frame.data.len() + metadata_bytes(&metadata) + 128) as u64;
                        let mut st = self.inner.lock();
                        self.inner.reclaim_locked(&mut st, needed, false);
                        reclaimed = true;
                        continue;
                    }
                    AppendFrameOutcome::Full { log, .. } => log,
                };
            let notified = log.arm_consumed_waiter();
            let retry_cause =
                match try_append_frame(stream, &mut frame, &mut metadata, now_ms(), reclaimed)? {
                    AppendFrameOutcome::Done(seq) => return Ok(seq),
                    AppendFrameOutcome::Full { cause, .. } => cause,
                };
            let (stall, deadline) = *stall_deadline.get_or_insert_with(|| {
                let s = self.inner.live().consumer_stall_timeout;
                (s, tokio::time::Instant::now() + s)
            });
            let woke = tokio::time::timeout_at(deadline, async {
                match retry_cause {
                    LogFull::ConsumerBehind => notified.await,
                    LogFull::BudgetFull => tokio::select! {
                        _ = notified => {}
                        _ = tokio::time::sleep(BUDGET_RETRY) => {}
                    },
                }
            })
            .await;
            match woke {
                Ok(()) => continue,
                Err(_) if retry_cause == LogFull::ConsumerBehind => {
                    self.consumer_stalled(&stream.job_id, lease_id, stall);
                    return Err(RuntimeError::stale("the job's consumer stopped reading"));
                }
                Err(_) => return Err(RuntimeError::exhausted("event buffers stayed at capacity")),
            }
        }
    }

    pub(crate) async fn push_frame_live(
        &self,
        lease_id: &str,
        stream: &Arc<AttemptStream>,
        frame: pb::Frame,
    ) -> Result<u64, RuntimeError> {
        let PendingFrame {
            mut frame,
            mut metadata,
            ..
        } = self.prepare_frame(frame)?;
        if !self.inner.has_valid_lease_now() {
            return Err(RuntimeError::unavailable(
                "control plane lost its leadership lease",
            ));
        }
        match try_append_frame(stream, &mut frame, &mut metadata, now_ms(), false)? {
            AppendFrameOutcome::Done(seq) => Ok(seq),
            AppendFrameOutcome::Full { .. } => {
                self.push_frame_live_with_meta(lease_id, stream, frame, metadata)
                    .await
            }
        }
    }

    fn consumer_stalled(&self, job_id: &str, lease_id: &str, stall: Duration) {
        let mut st = self.inner.lock();
        let now = now_ms();
        let lease_arc = st.jobs.get(job_id).and_then(|j| {
            (!j.is_terminal())
                .then(|| {
                    j.attempt
                        .as_ref()
                        .filter(|a| a.lease_id.as_ref() == lease_id)
                        .map(|a| Arc::clone(&a.lease_id))
                })
                .flatten()
        });
        if let Some(lease_arc) = lease_arc {
            let err = ErrorInfo::new(
                codes::CONSUMER_STALLED,
                format!("consumer did not read output for {}s", stall.as_secs()),
                false,
            );
            self.inner.finish_job_locked(
                &mut st,
                job_id,
                TerminalPlan {
                    cancel_lease: Some((lease_arc, codes::CONSUMER_STALLED.to_string())),
                    ..TerminalPlan::new(JobState::Failed, Some(err))
                },
                now,
            );
        }
    }

    pub(crate) fn begin_finish_attempt(
        &self,
        link: &AttemptLink,
        outcome: AttemptOutcome,
        outputs: Vec<Object>,
        handler_duration_ms: Option<u64>,
    ) -> Result<FinishAttemptStep, RuntimeError> {
        self.ensure_active_leader()?;
        let (error, outputs) = match outcome {
            AttemptOutcome::Succeeded => (None, outputs),
            AttemptOutcome::Failed(error) => (Some(error), Vec::new()),
            AttemptOutcome::Cancelled => (
                Some(ErrorInfo::new(
                    codes::CANCELLED,
                    "worker cancelled the attempt",
                    false,
                )),
                Vec::new(),
            ),
        };
        let digest_opt = if matches!(
            link,
            AttemptLink::Live {
                ephemeral: true,
                ..
            }
        ) && error.is_none()
        {
            None
        } else {
            Some(outcome_digest_bytes(&outputs, error.as_ref()))
        };
        let compute_digest = |err: Option<&ErrorInfo>| {
            digest_opt.unwrap_or_else(|| outcome_digest_bytes(&outputs, err))
        };
        let lease_id = link.lease_id();
        let inner = &self.inner;
        let mut st = inner.lock();
        let now = now_ms();
        if let Some((job_id, recorded)) = st.finished_leases.get(lease_id).cloned() {
            let incoming = compute_digest(error.as_ref());
            let recorded_bytes = match recorded {
                LeaseDigest::Computed(bytes) => bytes,
                LeaseDigest::DeferredJobOutcome => {
                    let Some(job) = st.jobs.get(&job_id) else {
                        return Ok(FinishAttemptStep::Ready(FinishStatus::Fenced(
                            "lease is no longer active".into(),
                        )));
                    };
                    let bytes = outcome_digest_bytes(
                        job.outputs.as_deref().map_or(&[], Vec::as_slice),
                        job.error.as_ref(),
                    );
                    if let Some(entry) = st.finished_leases.get_mut(lease_id) {
                        entry.1 = LeaseDigest::Computed(bytes);
                    }
                    bytes
                }
            };
            return Ok(FinishAttemptStep::Ready(if recorded_bytes == incoming {
                FinishStatus::Committed
            } else {
                FinishStatus::Rejected(
                    "a different outcome was already recorded for this lease".into(),
                )
            }));
        }
        let Some((lease_arc_id, job_id, cancelling)) = st
            .leases
            .get_key_value(lease_id)
            .map(|(k, l)| (Arc::clone(k), Arc::clone(&l.job_id), l.cancelling))
        else {
            return Ok(if inner.journal.is_none() {
                FinishAttemptStep::Ready(FinishStatus::Fenced("lease is no longer active".into()))
            } else {
                FinishAttemptStep::CheckDisk {
                    lease_id: lease_id.to_owned(),
                    digest: compute_digest(error.as_ref()),
                }
            });
        };
        if matches!(link, AttemptLink::Replay { .. }) {
            return Ok(FinishAttemptStep::Ready(FinishStatus::Fenced(
                "lease is not finished".into(),
            )));
        }
        if let Some(job) = st.jobs.get(&job_id) {
            job.ensure_accessible()?;
        }
        if cancelling {
            inner.release_lease_locked(&mut st, lease_id);
            inner.dispatch_locked(&mut st, now);
            return Ok(FinishAttemptStep::Ready(FinishStatus::Fenced(
                "the job was cancelled".into(),
            )));
        }
        let job = st.jobs.get_mut(&job_id).expect("leased job");
        match &job.phase {
            Phase::Terminating(plan)
                if plan
                    .finished
                    .as_ref()
                    .is_some_and(|(l, _)| l.as_ref() == lease_id) =>
            {
                let incoming = compute_digest(error.as_ref());
                if !plan
                    .finished
                    .as_ref()
                    .is_some_and(|(_, d)| *d == LeaseDigest::Computed(incoming))
                {
                    return Ok(FinishAttemptStep::Ready(FinishStatus::Rejected(
                        "a different outcome is being recorded for this lease".into(),
                    )));
                }
                let (tx, rx) = oneshot::channel();
                job.finish_waiters.push(tx);
                Ok(FinishAttemptStep::WaitCommit(rx))
            }
            Phase::Assigned | Phase::Running
                if job
                    .attempt
                    .as_ref()
                    .is_some_and(|a| a.lease_id.as_ref() == lease_id) =>
            {
                let durability = job.durability;
                match error {
                    None => {
                        let receipt_digest = if durability == Durability::Ephemeral {
                            LeaseDigest::DeferredJobOutcome
                        } else {
                            LeaseDigest::Computed(compute_digest(None))
                        };
                        if let Some(sid) = job.attempt.as_ref().map(|a| Arc::clone(&a.session_id))
                            && let Some(session) = st.sessions.get_mut(&sid)
                        {
                            session.consecutive_failures = 0;
                            session.cooldown_until_ms = 0;
                        }
                        inner.finish_job_locked(
                            &mut st,
                            &job_id,
                            TerminalPlan {
                                outputs,
                                release_lease: Some(Arc::clone(&lease_arc_id)),
                                finished: Some((lease_arc_id, receipt_digest)),
                                handler_duration_ms,
                                ..TerminalPlan::new(JobState::Succeeded, None)
                            },
                            now,
                        );
                    }
                    Some(err) => {
                        let digest = compute_digest(Some(&err));
                        let err = if err.code.is_empty() {
                            ErrorInfo::new(codes::WORKER_FAILED, err.message, err.retryable)
                        } else {
                            err
                        };
                        if inner.attempt_ended_locked(
                            &mut st,
                            &job_id,
                            err,
                            LeaseEnd::Release,
                            Some((lease_arc_id, digest)),
                            now,
                        ) {
                            inner.dispatch_locked(&mut st, now);
                            return Ok(FinishAttemptStep::Ready(FinishStatus::Committed));
                        }
                    }
                }
                let Some(job) = st.jobs.get_mut(&job_id) else {
                    return Ok(FinishAttemptStep::Ready(FinishStatus::Committed));
                };
                if job.is_terminal() {
                    return Ok(FinishAttemptStep::Ready(FinishStatus::Committed));
                }
                let (tx, rx) = oneshot::channel();
                job.finish_waiters.push(tx);
                Ok(FinishAttemptStep::WaitCommit(rx))
            }
            _ => Ok(FinishAttemptStep::Ready(FinishStatus::Fenced(
                "lease is not the job's current attempt".into(),
            ))),
        }
    }

    pub(crate) async fn finish_attempt_disk_replay(
        &self,
        lease_id: String,
        digest: [u8; 32],
    ) -> Result<FinishStatus, RuntimeError> {
        Ok(match self.receipt_on_disk(&lease_id).await? {
            Some((_, recorded)) if recorded == hex(&digest) => FinishStatus::Committed,
            Some(_) => FinishStatus::Rejected(
                "a different outcome was already recorded for this lease".into(),
            ),
            None => FinishStatus::Fenced("lease is no longer active".into()),
        })
    }

    pub(crate) async fn finish_attempt_with_duration(
        &self,
        link: &AttemptLink,
        outcome: AttemptOutcome,
        outputs: Vec<Object>,
        handler_duration_ms: Option<u64>,
    ) -> Result<FinishStatus, RuntimeError> {
        match self.begin_finish_attempt(link, outcome, outputs, handler_duration_ms)? {
            FinishAttemptStep::Ready(s) => Ok(s),
            FinishAttemptStep::WaitCommit(rx) => rx
                .await
                .map_err(|_| RuntimeError::unavailable("runtime stopped"))?,
            FinishAttemptStep::CheckDisk { lease_id, digest } => {
                self.finish_attempt_disk_replay(lease_id, digest).await
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::api::{JobSpec, RuntimeConfig, SubmitRequest};
    use super::*;

    #[tokio::test]
    async fn session_resume_quota_and_preemptive_drain() {
        let mut cfg = RuntimeConfig::default();
        cfg.tenant_quotas.max_sessions_per_namespace = Some(1);
        let rt = Runtime::start(cfg).await.unwrap();

        let mut s1 = rt
            .open_session(pb::Hello {
                worker_id: "w1".into(),
                interfaces: vec!["demo".into()],
                max_concurrency: 2,
                ..Default::default()
            })
            .unwrap();
        let _ = s1.messages.recv().await.unwrap();
        // Second session in same namespace hits quota.
        assert!(
            rt.open_session(pb::Hello {
                worker_id: "w2".into(),
                interfaces: vec!["demo".into()],
                max_concurrency: 1,
                ..Default::default()
            })
            .is_err()
        );

        // Submit job -> assigned to s1, then resume s1 with held lease.
        let mut spec = JobSpec::default();
        spec.demand.interface = "demo".into();
        spec.policy.durability = Some(Durability::Ephemeral);
        let job_id = rt
            .submit(SubmitRequest {
                spec,
                ..Default::default()
            })
            .await
            .unwrap()
            .job
            .job_id;
        let assign = match s1.messages.recv().await.unwrap().msg {
            Some(pb::server_message::Msg::Assign(a)) => a,
            other => panic!("expected Assign, got {other:?}"),
        };
        let mut s1_resumed = rt
            .open_session(pb::Hello {
                worker_id: "w1".into(),
                resume_session_id: s1.session_id.clone(),
                interfaces: vec!["demo".into()],
                max_concurrency: 2,
                held_lease_ids: vec![assign.lease_id.clone(), "stale-lease".into()],
                ..Default::default()
            })
            .unwrap();
        match s1_resumed.messages.recv().await.unwrap().msg {
            Some(pb::server_message::Msg::Welcome(w)) => {
                assert_eq!(w.resumed_lease_ids, vec![assign.lease_id.clone()]);
            }
            other => panic!("expected Welcome, got {other:?}"),
        }
        assert!(matches!(
            s1_resumed.messages.recv().await.unwrap().msg,
            Some(pb::server_message::Msg::Fence(_))
        ));

        // Preemptive drain re-queues unexposed attempt.
        rt.session_message(
            &s1_resumed.session_id,
            s1_resumed.connection,
            pb::worker_message::Msg::Draining(pb::Draining { preempting: true }),
        )
        .unwrap();
        assert_eq!(
            rt.get_job(&job_id, false).await.unwrap().state,
            JobState::Queued
        );
        rt.shutdown().await;
    }
}
