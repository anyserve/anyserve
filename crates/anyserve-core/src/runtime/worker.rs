//! Worker-facing operations: control sessions and attempt data streams. Only
//! the worker gRPC service calls these.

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
use super::events::LogFull;
use super::identity::{hex, outcome_digest_bytes};
use super::input::InputLog;
use super::machine::{LeaseEnd, new_id, new_id_arc};
use super::state::{AttemptStream, FinishStatus, LeaseDigest, Phase, Session, State, TerminalPlan};
use crate::error::RuntimeError;
use crate::now_ms;
use crate::sharding::parse_lease_shard_prefix;

/// How often a frame waiting for room in the shared event budget retries.
const BUDGET_RETRY: Duration = Duration::from_millis(250);
/// Bounds on worker-reported `Load.custom` entries kept per session.
const MAX_LOAD_CUSTOM_ENTRIES: usize = 64;
const MAX_LOAD_CUSTOM_KEY_BYTES: usize = 128;
const MAX_LOAD_CUSTOM_TOTAL_KEY_BYTES: usize = 8192;

/// The only place worker-reported load is sanitized: `load_score` trusts the result.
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

/// Failure opening a worker session or attempt stream: either the signed
/// credential was revoked/expired under the runtime lock, or a domain error.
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

/// What an `Attempt` stream may do.
pub(crate) enum AttemptLink {
    /// The lease is current: inputs, frames, results and Finish.
    Live {
        lease_id: String,
        resume_from: u64,
        ephemeral: bool,
        inputs: Option<InputPlan>,
        stream: Arc<AttemptStream>,
    },
    /// The lease already completed (possibly in an earlier generation): the
    /// worker may only resend its result, which is compared with the receipt.
    Replay { lease_id: String },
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

pub(crate) enum FastFrameOutcome {
    Done(u64),
    Slow(pb::Frame, Metadata),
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

fn to_metadata(map: std::collections::HashMap<String, String>) -> Metadata {
    map.into_iter().collect()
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

impl Runtime {
    #[cfg_attr(not(test), allow(dead_code))]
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
                .is_some_and(|session| {
                    session.worker_id() == validated.worker_id && session.namespace() == namespace
                });
        self.check_session_quotas(
            &st,
            &namespace,
            &validated.interfaces,
            resume.then_some(validated.resume_session_id.as_str()),
        )?;
        st.connection_seq += 1;
        let connection = st.connection_seq;
        let capacity =
            (validated.max_concurrency as usize * 4 + validated.held_lease_ids.len() + 8).max(64);
        let (tx, messages) = mpsc::channel(capacity);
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
        let identifier = limits.max_identifier_bytes as usize;
        if hello.interfaces.is_empty() {
            return Err(RuntimeError::invalid("Hello.interfaces is required"));
        }
        if hello.interfaces.len() > limits.max_objects as usize
            || !hello.interfaces.iter().all(|i| is_valid_interface_name(i))
        {
            return Err(RuntimeError::invalid(format!(
                "Hello.interfaces entries must be 1..={MAX_INTERFACE_BYTES} bytes (no ASCII whitespace or control characters) and at most {} interfaces",
                limits.max_objects
            )));
        }
        if hello.worker_id.len() > identifier
            || hello.resume_session_id.len() > identifier
            || hello.pool.len() > identifier
        {
            return Err(RuntimeError::invalid(format!(
                "Hello identifiers must be at most {identifier} bytes"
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
        let mut capacity_key_bytes = 0usize;
        for (key, value) in &hello.total_capacity {
            if key.is_empty() || key.len() > identifier {
                return Err(RuntimeError::invalid(format!(
                    "Hello.total_capacity keys must be 1..={identifier} bytes"
                )));
            }
            if *value < 0 {
                return Err(RuntimeError::invalid(
                    "Hello.total_capacity values cannot be negative",
                ));
            }
            capacity_key_bytes += key.len();
        }
        let attributes = to_metadata(hello.attributes);
        let metadata = to_metadata(hello.metadata);
        let limit = limits.max_metadata_bytes as usize;
        let interface_bytes: usize = hello.interfaces.iter().map(String::len).sum();
        if metadata_bytes(&attributes)
            + metadata_bytes(&metadata)
            + interface_bytes
            + capacity_key_bytes
            > limit
        {
            return Err(RuntimeError::invalid(format!(
                "worker attributes and metadata exceed {limit} bytes"
            )));
        }
        let worker_id = if hello.worker_id.trim().is_empty() {
            new_id()
        } else {
            hello.worker_id
        };
        let pool = forced_pool.map(str::to_owned).unwrap_or(hello.pool);
        Ok(ValidatedHello {
            worker_id,
            resume_session_id: hello.resume_session_id,
            pool,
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
                let mut ns_sessions = 0usize;
                let mut prefix_sessions = 0usize;
                for session in st.sessions.values() {
                    if check_ns && session.namespace() == namespace {
                        ns_sessions += 1;
                    }
                    if check_prefix && session.namespace().starts_with(prefix) {
                        prefix_sessions += 1;
                    }
                }
                if let Some(ns_limit) = quotas.max_sessions_per_namespace
                    && ns_sessions >= ns_limit
                {
                    return Err(RuntimeError::exhausted(format!(
                        "worker session limit reached for namespace '{namespace}'"
                    )));
                }
                if let (Some(prefix), Some(prefix_limit)) =
                    (quotas.matched_prefix, quotas.max_total_sessions)
                    && prefix_sessions >= prefix_limit
                {
                    return Err(RuntimeError::exhausted(format!(
                        "worker session limit reached for namespace prefix '{prefix}'"
                    )));
                }
            }
        }
        if let Some(ns_iface_limit) = quotas.max_interfaces_per_namespace {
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
            if kept_other + interfaces.len() > ns_iface_limit {
                return Err(RuntimeError::exhausted(format!(
                    "registered interface limit reached for namespace '{namespace}'"
                )));
            }
        }
        Ok(())
    }

    fn upsert_session(
        &self,
        st: &mut State,
        connect: SessionConnect,
    ) -> (Arc<str>, bool, Vec<String>) {
        let SessionConnect {
            validated,
            namespace,
            forced_pool,
            token_jti,
            token_exp,
            resume,
            tx,
            connection,
            now,
        } = connect;
        let session_id: Arc<str> = if resume {
            Arc::from(validated.resume_session_id)
        } else {
            new_id_arc()
        };
        let mut was_draining = false;
        if resume {
            st.unindex_session(&session_id);
            let session = st.sessions.get_mut(&session_id).expect("resumed session");
            was_draining = session.draining;
            session.pool = validated.pool;
            session.forced_pool = forced_pool;
            session.token_jti = token_jti;
            session.token_exp = token_exp;
            session.interfaces = validated.interfaces;
            session.attributes = validated.attributes;
            session.metadata = validated.metadata;
            session.total_capacity = validated.total_capacity;
            session.max_concurrency = validated.max_concurrency;
            session.reported_free = validated.max_concurrency;
            session.assigned_since_report = 0;
            session.tx = Some(tx);
            session.connection = connection;
            session.disconnected_at_ms = None;
            session.last_seen_ms = now;
        } else {
            st.sessions.insert(
                Arc::clone(&session_id),
                Session {
                    id: Arc::clone(&session_id),
                    worker_key: (Arc::from(namespace), Arc::from(validated.worker_id)),
                    pool: validated.pool,
                    forced_pool,
                    token_jti,
                    token_exp,
                    interfaces: validated.interfaces,
                    attributes: validated.attributes,
                    metadata: validated.metadata,
                    total_capacity: validated.total_capacity,
                    max_concurrency: validated.max_concurrency,
                    reported_free: validated.max_concurrency,
                    assigned_since_report: 0,
                    active: AHashSet::new(),
                    reserved: Default::default(),
                    load: WorkerLoad::default(),
                    draining: false,
                    tx: Some(tx),
                    connection,
                    connected_at_ms: now,
                    last_seen_ms: now,
                    disconnected_at_ms: None,
                    consecutive_failures: 0,
                    cooldown_until_ms: 0,
                },
            );
        }
        st.index_session(&session_id);
        if let Some(record) = st.upsert_live_worker(&session_id, now)
            && self.inner.worker_registry_enabled()
        {
            self.inner
                .persist_worker_op(crate::journal::JournalOp::WorkerUpsert(Box::new(record)));
        }
        (session_id, was_draining, validated.held_lease_ids)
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
        // Leases the worker still holds move to this session when they belong
        // to the same worker and namespace in this generation; every other one is fenced.
        let held: BTreeSet<String> = held_lease_ids.into_iter().collect();
        let mut resumed = Vec::new();
        let mut fenced = Vec::new();
        for lease_id in &held {
            let movable = st.leases.get(lease_id.as_str()).is_some_and(|lease| {
                !lease.cancelling
                    && st.sessions.get(&lease.session_id).is_some_and(|owner| {
                        owner.worker_id() == worker_id && owner.namespace() == namespace
                    })
            });
            if !movable {
                fenced.push(lease_id.clone());
                continue;
            }
            let (lease_arc_id, previous, job_id, meta) = {
                let (key, lease) = st.leases.get_key_value(lease_id.as_str()).expect("lease");
                (
                    Arc::clone(key),
                    Arc::clone(&lease.session_id),
                    Arc::clone(&lease.job_id),
                    Arc::clone(&lease.meta),
                )
            };
            st.leases
                .get_mut(lease_id.as_str())
                .expect("lease")
                .session_id = Arc::clone(session_id);
            if let Some(old) = st.sessions.get_mut(&previous) {
                old.detach(lease_id, &meta.demand.required_capacity);
            }
            st.sessions
                .get_mut(session_id)
                .expect("session")
                .attach(lease_arc_id, &meta.demand.required_capacity);
            if let Some(attempt) = st
                .jobs
                .get_mut(&job_id)
                .and_then(|job| job.attempt.as_mut())
            {
                attempt.session_id = Arc::clone(session_id);
            }
            resumed.push(lease_id.clone());
        }
        // Leases this session had but the worker no longer reports are lost.
        let forgotten: Vec<Arc<str>> = st.sessions[session_id]
            .active
            .iter()
            .filter(|lease| !held.contains(lease.as_ref()))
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
        let (hb_interval, hb_timeout) = {
            let live = self.inner.live();
            (live.heartbeat_interval, live.heartbeat_timeout)
        };
        let limits = &self.inner.config.limits;
        let welcome = pb::ServerMessage {
            msg: Some(pb::server_message::Msg::Welcome(pb::Welcome {
                session_id: session_id.to_string(),
                generation,
                heartbeat_interval_ms: u32::try_from(hb_interval.as_millis()).unwrap_or(u32::MAX),
                heartbeat_timeout_ms: u32::try_from(hb_timeout.as_millis()).unwrap_or(u32::MAX),
                limits: Some(pb::Limits {
                    max_control_message_bytes: limits.max_control_message_bytes,
                    max_chunk_bytes: limits.max_chunk_bytes,
                    attempt_window_bytes: limits.attempt_window_bytes,
                    assign_inline_limit: limits.assign_inline_limit,
                }),
                resumed_lease_ids: resumed,
            })),
        };
        // The queue holds the welcome, optional drain, and every fence: capacity covers them.
        let _ = tx.try_send(welcome);
        if was_draining {
            let _ = tx.try_send(pb::ServerMessage {
                msg: Some(pb::server_message::Msg::Drain(pb::Drain {})),
            });
        }
        for lease_id in fenced {
            let _ = tx.try_send(pb::ServerMessage {
                msg: Some(pb::server_message::Msg::Fence(pb::Fence {
                    lease_id,
                    reason: "lease is not held by this worker in the current generation"
                        .to_string(),
                })),
            });
        }
    }

    /// Ends the attempt of `lease_id` as lost by its worker.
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
        // Its attempt start is still being committed and the Assign not yet
        // sent, so the worker cannot have reported it.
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
        match message {
            pb::worker_message::Msg::Hello(_) => {
                let _ = st
                    .sessions
                    .get(session_id)
                    .filter(|session| session.connection == connection && session.tx.is_some())
                    .ok_or_else(|| RuntimeError::stale("session is no longer current"))?;
                Err(RuntimeError::invalid("Hello may only open a session"))
            }
            pb::worker_message::Msg::Credit(credit) => {
                let session = st
                    .sessions
                    .get_mut(session_id)
                    .filter(|session| session.connection == connection && session.tx.is_some())
                    .ok_or_else(|| RuntimeError::stale("session is no longer current"))?;
                session.last_seen_ms = now;
                session.reported_free = credit.free_slots;
                session.assigned_since_report = 0;
                if let Some(record) = st.workers.get_mut(&session.worker_key) {
                    record.last_seen_ms = record.last_seen_ms.max(now);
                }
                *should_dispatch = true;
                Ok(())
            }
            pb::worker_message::Msg::Heartbeat(heartbeat) => {
                let session = st
                    .sessions
                    .get_mut(session_id)
                    .filter(|session| session.connection == connection && session.tx.is_some())
                    .ok_or_else(|| RuntimeError::stale("session is no longer current"))?;
                session.last_seen_ms = now;
                if let Some(load) = heartbeat.load {
                    session.load = worker_load(load);
                }
                if let Some(record) = st.workers.get_mut(&session.worker_key) {
                    record.last_seen_ms = record.last_seen_ms.max(now);
                }
                Ok(())
            }
            other => {
                let (session_arc_id, worker_key, draining_leases) = {
                    let session = st
                        .sessions
                        .get_mut(session_id)
                        .filter(|session| session.connection == connection && session.tx.is_some())
                        .ok_or_else(|| RuntimeError::stale("session is no longer current"))?;
                    session.last_seen_ms = now;
                    let leases = if matches!(
                        other,
                        pb::worker_message::Msg::Draining(pb::Draining { preempting: true })
                    ) {
                        session.draining = true;
                        session.active.iter().cloned().collect()
                    } else {
                        if matches!(other, pb::worker_message::Msg::Draining(_)) {
                            session.draining = true;
                        }
                        Vec::new()
                    };
                    (Arc::clone(&session.id), session.worker_key.clone(), leases)
                };
                match other {
                    pb::worker_message::Msg::Draining(draining) => {
                        if draining.preempting {
                            for lease_id in draining_leases {
                                let Some(lease) = st.leases.get(&lease_id) else {
                                    continue;
                                };
                                if lease.cancelling {
                                    continue;
                                }
                                let job_id = Arc::clone(&lease.job_id);
                                let preemptable = st.jobs.get(&job_id).is_some_and(|job| {
                                    matches!(job.phase, Phase::Assigned | Phase::Running)
                                        && job.attempt.as_ref().is_some_and(|a| {
                                            a.lease_id == lease_id
                                                && a.stream.try_deactivate_if_unexposed()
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
                    }
                    pb::worker_message::Msg::CancelAck(ack) => {
                        if st.leases.get(ack.lease_id.as_str()).is_some_and(|lease| {
                            lease.session_id.as_ref() == session_id && lease.cancelling
                        }) {
                            inner.release_lease_locked(st, &ack.lease_id);
                            *should_dispatch = true;
                        }
                    }
                    pb::worker_message::Msg::AssignReply(reply) => {
                        let job_id = st
                            .leases
                            .get(reply.lease_id.as_str())
                            .filter(|lease| {
                                lease.session_id.as_ref() == session_id && !lease.cancelling
                            })
                            .map(|lease| Arc::clone(&lease.job_id))
                            .ok_or_else(|| {
                                RuntimeError::stale("lease is not active on this session")
                            })?;
                        let job = st.jobs.get_mut(&job_id).expect("leased job");
                        let current = job
                            .attempt
                            .as_ref()
                            .is_some_and(|attempt| attempt.lease_id.as_ref() == reply.lease_id);
                        if current && reply.accepted {
                            if matches!(job.phase, Phase::Assigned) {
                                st.update_job(&job_id, |job| {
                                    job.phase = Phase::Running;
                                    job.updated_at_ms = now;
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
                    pb::worker_message::Msg::Hello(_)
                    | pb::worker_message::Msg::Credit(_)
                    | pb::worker_message::Msg::Heartbeat(_) => unreachable!(),
                }
                if let Some(record) = st.workers.get_mut(&worker_key) {
                    record.last_seen_ms = record.last_seen_ms.max(now);
                }
                Ok(())
            }
        }
    }

    pub(crate) fn session_message(
        &self,
        session_id: &str,
        connection: u64,
        message: pb::worker_message::Msg,
    ) -> Result<(), RuntimeError> {
        self.ensure_active_leader()?;
        let inner = &self.inner;
        let mut st = inner.lock();
        let now = now_ms();
        let mut should_dispatch = false;
        let result = self.apply_session_message_locked(
            &mut st,
            session_id,
            connection,
            message,
            now,
            &mut should_dispatch,
        );
        if should_dispatch && !st.queued_jobs_empty() {
            inner.dispatch_locked(&mut st, now);
        }
        result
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
        let inner = &self.inner;
        let mut st = inner.lock();
        let now = now_ms();
        let mut should_dispatch = false;
        for message in messages.drain(..) {
            if let Err(err) = self.apply_session_message_locked(
                &mut st,
                session_id,
                connection,
                message,
                now,
                &mut should_dispatch,
            ) {
                errors.push(err);
            }
        }
        if should_dispatch && !st.queued_jobs_empty() {
            inner.dispatch_locked(&mut st, now);
        }
        errors
    }

    /// The control stream of `connection` ended. Its leases survive for one
    /// heartbeat timeout so the worker can reconnect.
    pub(crate) fn session_closed(&self, session_id: &str, connection: u64) {
        let inner = &self.inner;
        let mut st = inner.lock();
        if st
            .sessions
            .get(session_id)
            .is_some_and(|session| session.connection == connection)
        {
            inner.disconnect_locked(&mut st, session_id, now_ms());
        }
    }

    /// Requests an active worker session to drain cleanly. A session of another tenant
    /// (when `namespace` is given) is reported as not found.
    pub fn drain_session(
        &self,
        namespace: Option<&str>,
        session_id: &str,
    ) -> Result<(), RuntimeError> {
        self.ensure_active_leader()?;
        let inner = &self.inner;
        let mut st = inner.lock();
        let session = st
            .sessions
            .get_mut(session_id)
            .filter(|session| namespace.is_none_or(|ns| session.namespace() == ns))
            .ok_or_else(|| RuntimeError::not_found("worker session", session_id))?;
        session.draining = true;
        inner.send_locked(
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
        if let Some(prefix_shard) = parse_lease_shard_prefix(&open.lease_id)
            && (prefix_shard >= self.shard_count() || prefix_shard != self.shard_id())
        {
            return Err(RuntimeError::stale(
                "lease is not active in this generation and has no recorded outcome",
            )
            .into());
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
        Err(RuntimeError::stale(
            "lease is not active in this generation and has no recorded outcome",
        )
        .into())
    }

    /// Evicts the oldest terminal jobs to free `needed` result bytes; used
    /// once before an upload is refused for the result budget.
    pub(crate) fn reclaim_results(&self, needed: usize) {
        let mut st = self.inner.lock();
        self.inner.reclaim_locked(&mut st, needed as u64, true);
    }

    /// Completion receipt of an evicted durable job.
    async fn receipt_on_disk(
        &self,
        lease_id: &str,
    ) -> Result<Option<(String, String)>, RuntimeError> {
        match &self.inner.journal {
            None => Ok(None),
            Some(journal) => journal
                .receipt(lease_id)
                .await
                .map_err(|error| RuntimeError::unavailable(format!("read journal: {error:#}"))),
        }
    }

    fn open_attempt_in_memory(
        &self,
        principal: &crate::auth::Principal,
        auth: &crate::auth::AuthPolicy,
        open: &pb::AttemptOpen,
    ) -> Result<Option<(AttemptLink, u64)>, WorkerOpenError> {
        WorkerOpenError::check_auth(auth, principal)?;
        let namespace = principal.namespace.as_str();
        struct DeferredInputs {
            payload: Option<Arc<super::state::JobPayload>>,
            streaming: Option<Arc<InputLog>>,
        }
        enum Opened {
            Live {
                ephemeral: bool,
                stream: Arc<AttemptStream>,
                inputs: Option<DeferredInputs>,
            },
            Replay,
            Miss,
        }
        let opened = {
            let mut st = self.inner.lock();
            let state = &mut *st;
            if open.generation == state.generation
                && let Some(lease) = state
                    .leases
                    .get(open.lease_id.as_str())
                    .filter(|lease| !lease.cancelling)
            {
                let job = state.jobs.get_mut(&lease.job_id).expect("leased job");
                if job.namespace.as_ref() != namespace {
                    return Err(RuntimeError::stale(
                        "lease is not active in this generation and has no recorded outcome",
                    )
                    .into());
                }
                let Some(attempt) = job
                    .attempt
                    .as_ref()
                    .filter(|attempt| attempt.lease_id.as_ref() == open.lease_id)
                else {
                    return Err(
                        RuntimeError::stale("lease is not the job's current attempt").into(),
                    );
                };
                let ephemeral = job.durability == Durability::Ephemeral;
                let stream = Arc::clone(&attempt.stream);
                let inputs = attempt.inputs_via_attempt.then(|| DeferredInputs {
                    payload: job.payload.clone(),
                    streaming: job.input.clone(),
                });
                job.mark_running_if_assigned();
                Opened::Live {
                    ephemeral,
                    stream,
                    inputs,
                }
            } else if let Some((job_id, _)) = state.finished_leases.get(open.lease_id.as_str())
                && super::identity::decode_scoped_id(job_id).0 == namespace
            {
                Opened::Replay
            } else {
                Opened::Miss
            }
        };
        match opened {
            Opened::Live {
                ephemeral,
                stream,
                inputs,
            } => {
                let resume_from = stream.last_frame_seq();
                let inputs = inputs.map(|DeferredInputs { payload, streaming }| match payload {
                    Some(payload) => InputPlan {
                        objects: payload.inputs.clone(),
                        params: payload.params.clone(),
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
            Opened::Replay => Ok(Some((
                AttemptLink::Replay {
                    lease_id: open.lease_id.clone(),
                },
                0,
            ))),
            Opened::Miss => Ok(None),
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
            let meta = to_metadata(std::mem::take(&mut frame.metadata));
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

    pub(crate) fn try_push_frame_fast(
        &self,
        stream: &Arc<AttemptStream>,
        frame: pb::Frame,
    ) -> Result<FastFrameOutcome, RuntimeError> {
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
            AppendFrameOutcome::Done(seq) => Ok(FastFrameOutcome::Done(seq)),
            AppendFrameOutcome::Full { .. } => Ok(FastFrameOutcome::Slow(frame, metadata)),
        }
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
            let last_frame_seq = &mut state.last_frame_seq;
            let exposed = &mut state.exposed;
            let mut pushed_count = 0usize;
            let mut last_seq = *last_frame_seq;
            let mut charged_bytes = 0usize;
            log.append_output_batch_owned(&stream.attempt_id, now, |batch| {
                while let Some(front) = pending.front_mut() {
                    if front.frame.sequence <= *last_frame_seq {
                        let dup = pending.pop_front().expect("front exists");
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
                            let pushed = pending.pop_front().expect("front exists");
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
        // Terminal jobs are evicted for room at most once per frame.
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
                let stall = self.inner.live().consumer_stall_timeout;
                (stall, tokio::time::Instant::now() + stall)
            });
            let woke = tokio::time::timeout_at(deadline, async {
                match retry_cause {
                    LogFull::ConsumerBehind => {
                        notified.await;
                    }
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
                Err(_) => {
                    return Err(RuntimeError::exhausted("event buffers stayed at capacity"));
                }
            }
        }
    }

    /// Appends one output frame using the attempt's direct stream handle,
    /// avoiding the global runtime state mutex on the fast path. Waits while a
    /// streamed consumer is behind, and fails the job if it stays behind for
    /// `consumer_stall_timeout`.
    pub(crate) async fn push_frame_live(
        &self,
        lease_id: &str,
        stream: &Arc<AttemptStream>,
        frame: pb::Frame,
    ) -> Result<u64, RuntimeError> {
        match self.try_push_frame_fast(stream, frame)? {
            FastFrameOutcome::Done(seq) => Ok(seq),
            FastFrameOutcome::Slow(frame, metadata) => {
                self.push_frame_live_with_meta(lease_id, stream, frame, metadata)
                    .await
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn push_frame(
        &self,
        lease_id: &str,
        frame: pb::Frame,
    ) -> Result<u64, RuntimeError> {
        let stream = {
            let mut st = self.inner.lock();
            let lease = st
                .leases
                .get(lease_id)
                .filter(|lease| !lease.cancelling)
                .ok_or_else(|| RuntimeError::stale("lease is no longer active"))?;
            let job_id = Arc::clone(&lease.job_id);
            let job = st.jobs.get_mut(&job_id).expect("leased job");
            let attempt = job
                .attempt
                .as_ref()
                .filter(|attempt| attempt.lease_id.as_ref() == lease_id)
                .ok_or_else(|| RuntimeError::stale("lease is not the job's current attempt"))?;
            let stream = Arc::clone(&attempt.stream);
            job.mark_running_if_assigned();
            stream
        };
        self.push_frame_live(lease_id, &stream, frame).await
    }

    fn consumer_stalled(&self, job_id: &str, lease_id: &str, stall: Duration) {
        let inner = &self.inner;
        let mut st = inner.lock();
        let now = now_ms();
        let lease_arc = st.jobs.get(job_id).and_then(|job| {
            (!job.is_terminal())
                .then(|| {
                    job.attempt
                        .as_ref()
                        .filter(|a| a.lease_id.as_ref() == lease_id)
                        .map(|a| Arc::clone(&a.lease_id))
                })
                .flatten()
        });
        if let Some(lease_arc) = lease_arc {
            let error = ErrorInfo::new(
                codes::CONSUMER_STALLED,
                format!("consumer did not read output for {}s", stall.as_secs()),
                false,
            );
            inner.finish_job_locked(
                &mut st,
                job_id,
                TerminalPlan {
                    cancel_lease: Some((lease_arc, codes::CONSUMER_STALLED.to_string())),
                    ..TerminalPlan::new(JobState::Failed, Some(error))
                },
                now,
            );
        }
    }

    /// Records a worker's outcome for its lease. Repeated completions of the
    /// same lease succeed only when the server-computed digest matches.
    #[cfg(test)]
    pub(crate) async fn finish_attempt(
        &self,
        link: &AttemptLink,
        outcome: AttemptOutcome,
        outputs: Vec<Object>,
    ) -> Result<FinishStatus, RuntimeError> {
        self.finish_attempt_with_duration(link, outcome, outputs, None)
            .await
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
        let lease_id = link.lease_id();
        let inner = &self.inner;
        let mut st = inner.lock();
        let now = now_ms();
        if let Some((job_id, recorded)) = st.finished_leases.get(lease_id).cloned() {
            let incoming =
                digest_opt.unwrap_or_else(|| outcome_digest_bytes(&outputs, error.as_ref()));
            let recorded_bytes = match recorded {
                LeaseDigest::Computed(bytes) => bytes,
                LeaseDigest::DeferredJobOutcome => {
                    let Some(job) = st.jobs.get(&job_id) else {
                        return Ok(FinishAttemptStep::Ready(FinishStatus::Fenced(
                            "lease is no longer active".to_string(),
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
            let status = if recorded_bytes == incoming {
                FinishStatus::Committed
            } else {
                FinishStatus::Rejected(
                    "a different outcome was already recorded for this lease".to_string(),
                )
            };
            return Ok(FinishAttemptStep::Ready(status));
        }
        let Some((lease_arc_id, job_id, cancelling)) = st
            .leases
            .get_key_value(lease_id)
            .map(|(k, lease)| (Arc::clone(k), Arc::clone(&lease.job_id), lease.cancelling))
        else {
            if inner.journal.is_none() {
                return Ok(FinishAttemptStep::Ready(FinishStatus::Fenced(
                    "lease is no longer active".to_string(),
                )));
            }
            let digest =
                digest_opt.unwrap_or_else(|| outcome_digest_bytes(&outputs, error.as_ref()));
            return Ok(FinishAttemptStep::CheckDisk {
                lease_id: lease_id.to_owned(),
                digest,
            });
        };
        if matches!(link, AttemptLink::Replay { .. }) {
            return Ok(FinishAttemptStep::Ready(FinishStatus::Fenced(
                "lease is not finished".to_string(),
            )));
        }
        if let Some(job) = st.jobs.get(&job_id) {
            job.ensure_accessible()?;
        }
        if cancelling {
            inner.release_lease_locked(&mut st, lease_id);
            inner.dispatch_locked(&mut st, now);
            return Ok(FinishAttemptStep::Ready(FinishStatus::Fenced(
                "the job was cancelled".to_string(),
            )));
        }
        let job = st.jobs.get_mut(&job_id).expect("leased job");
        match &job.phase {
            Phase::Terminating(plan)
                if plan
                    .finished
                    .as_ref()
                    .is_some_and(|(lease, _)| lease.as_ref() == lease_id) =>
            {
                let incoming =
                    digest_opt.unwrap_or_else(|| outcome_digest_bytes(&outputs, error.as_ref()));
                let same = plan
                    .finished
                    .as_ref()
                    .is_some_and(|(_, d)| *d == LeaseDigest::Computed(incoming));
                if !same {
                    return Ok(FinishAttemptStep::Ready(FinishStatus::Rejected(
                        "a different outcome is being recorded for this lease".to_string(),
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
                            LeaseDigest::Computed(
                                digest_opt.unwrap_or_else(|| outcome_digest_bytes(&outputs, None)),
                            )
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
                    Some(error) => {
                        let digest = digest_opt
                            .unwrap_or_else(|| outcome_digest_bytes(&outputs, Some(&error)));
                        let error = if error.code.is_empty() {
                            ErrorInfo::new(codes::WORKER_FAILED, error.message, error.retryable)
                        } else {
                            error
                        };
                        if inner.attempt_ended_locked(
                            &mut st,
                            &job_id,
                            error,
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
                "lease is not the job's current attempt".to_string(),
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
                "a different outcome was already recorded for this lease".to_string(),
            ),
            None => FinishStatus::Fenced("lease is no longer active".to_string()),
        })
    }

    /// Records a worker's outcome for its lease along with optional
    /// worker-measured monotonic handler execution time.
    pub(crate) async fn finish_attempt_with_duration(
        &self,
        link: &AttemptLink,
        outcome: AttemptOutcome,
        outputs: Vec<Object>,
        handler_duration_ms: Option<u64>,
    ) -> Result<FinishStatus, RuntimeError> {
        match self.begin_finish_attempt(link, outcome, outputs, handler_duration_ms)? {
            FinishAttemptStep::Ready(status) => Ok(status),
            FinishAttemptStep::WaitCommit(receiver) => receiver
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
    use super::*;
    use crate::error::ErrorKind;
    use crate::runtime::api::{Durability, JobSpec, RuntimeConfig, SubmitRequest};

    async fn next_message(handle: &mut SessionHandle) -> pb::server_message::Msg {
        tokio::time::timeout(Duration::from_secs(5), handle.messages.recv())
            .await
            .expect("control message in time")
            .expect("session open")
            .msg
            .expect("message body")
    }

    fn worker_principal(namespace: &str) -> crate::auth::Principal {
        crate::auth::Principal {
            namespace: namespace.into(),
            role: crate::auth::Role::Worker,
            subject: format!("{namespace}-w"),
            is_operator: false,
            ..Default::default()
        }
    }

    fn hello(worker_id: &str, resume: &str, held: Vec<String>) -> pb::Hello {
        pb::Hello {
            worker_id: worker_id.to_string(),
            resume_session_id: resume.to_string(),
            interfaces: vec!["echo".to_string()],
            total_capacity: [("slot".to_string(), 2)].into(),
            max_concurrency: 4,
            held_lease_ids: held,
            ..Default::default()
        }
    }

    async fn submit_slot_job(runtime: &Runtime) -> String {
        let mut spec = JobSpec::default();
        spec.demand.interface = "echo".to_string();
        spec.demand.required_capacity.insert("slot".to_string(), 1);
        spec.policy.durability = Some(Durability::Ephemeral);
        runtime
            .submit(SubmitRequest {
                spec,
                ..SubmitRequest::default()
            })
            .await
            .unwrap()
            .job
            .job_id
    }

    async fn next_assign(handle: &mut SessionHandle) -> pb::Assign {
        loop {
            if let pb::server_message::Msg::Assign(assign) = next_message(handle).await {
                return assign;
            }
        }
    }

    fn check(runtime: &Runtime) -> Vec<(u32, i64)> {
        let mut st = runtime.inner.lock();
        super::super::state::assert_reservations(&mut st);
        let mut held: Vec<(u32, i64)> = st
            .sessions
            .values()
            .map(|s| {
                (
                    s.active.len() as u32,
                    s.reserved.get("slot").copied().unwrap_or(0),
                )
            })
            .collect();
        held.sort();
        held
    }

    #[tokio::test]
    async fn reservations_track_every_lease_change() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let mut first = runtime.open_session(hello("w", "", Vec::new())).unwrap();
        let a = submit_slot_job(&runtime).await;
        let b = submit_slot_job(&runtime).await;
        let lease_a = next_assign(&mut first).await.lease_id;
        let lease_b = next_assign(&mut first).await.lease_id;
        assert_eq!(check(&runtime), vec![(2, 2)]);
        // The session's two slots are reserved: a third job has to wait.
        let c = submit_slot_job(&runtime).await;
        assert_eq!(
            runtime.get_job(&c, false).await.unwrap().state,
            crate::runtime::api::JobState::Queued
        );

        // Finishing one releases its slot, which the queued job takes.
        let (link, _) = runtime
            .open_attempt(&pb::AttemptOpen {
                lease_id: lease_a.clone(),
                generation: runtime.generation(),
                resume_after_sequence: 0,
            })
            .await
            .unwrap();
        runtime
            .finish_attempt(&link, AttemptOutcome::Succeeded, Vec::new())
            .await
            .unwrap();
        let lease_c = next_assign(&mut first).await.lease_id;
        assert_eq!(check(&runtime), vec![(2, 2)]);
        let _ = a;

        // A new connection of the same worker takes the lease it reports, and
        // its capacity, from the old session; the other stays there.
        let session = first.session_id.clone();
        drop(first);
        runtime.session_closed(&session, 1);
        let _second = runtime
            .open_session(hello("w", "", vec![lease_b.clone()]))
            .unwrap();
        assert_eq!(check(&runtime), vec![(1, 1), (1, 1)]);
        let _ = lease_c;

        // Freezing returns the job's capacity.
        {
            let mut st = runtime.inner.lock();
            runtime.inner.freeze_locked(&mut st, &b, "test");
        }
        assert_eq!(check(&runtime), vec![(0, 0), (1, 1)]);
    }

    #[tokio::test]
    async fn worker_indexes_follow_changed_interfaces_drain_and_expiry() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let mut handle = runtime.open_session(hello("w", "", Vec::new())).unwrap();
        let first = submit_slot_job(&runtime).await;
        let lease = next_assign(&mut handle).await.lease_id;
        let session_id = handle.session_id.clone();
        runtime.session_closed(&session_id, handle.connection);
        check(&runtime);
        let mut resumed = hello("w", &session_id, vec![lease]);
        resumed.interfaces = vec!["other".into()];
        let mut handle = runtime.open_session(resumed).unwrap();
        check(&runtime);
        let queued = submit_slot_job(&runtime).await;
        assert_eq!(
            runtime.get_job(&queued, false).await.unwrap().state,
            JobState::Queued
        );
        let mut spec = JobSpec::default();
        spec.demand.interface = "other".into();
        spec.policy.durability = Some(Durability::Ephemeral);
        let assigned = runtime
            .submit(SubmitRequest {
                spec: spec.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .job;
        assert_eq!(next_assign(&mut handle).await.job_id, assigned.job_id);
        runtime
            .session_message(
                &session_id,
                handle.connection,
                pb::worker_message::Msg::Draining(pb::Draining::default()),
            )
            .unwrap();
        let waiting = runtime
            .submit(SubmitRequest {
                spec,
                ..Default::default()
            })
            .await
            .unwrap()
            .job;
        assert_eq!(waiting.state, JobState::Queued);
        check(&runtime);
        runtime.session_closed(&session_id, handle.connection);
        runtime.inner.fire(super::super::TimerKey::SessionGrace {
            session_id: Arc::from(session_id),
            connection: handle.connection,
        });
        check(&runtime);
        assert_eq!(runtime.snapshot().workers.total, 0);
        assert!(
            runtime
                .list_workers()
                .iter()
                .all(|w| !w.connected && w.offline_since_ms.is_some())
        );
        assert_eq!(
            runtime.get_job(&first, false).await.unwrap().state,
            JobState::Queued
        );
    }

    #[tokio::test]
    async fn durable_terminal_jobs_leave_the_running_index_and_can_be_evicted() {
        use crate::runtime::api::{JobFilter, JournalConfig};
        use crate::runtime::index::assert_matches_jobs;

        let path = std::env::temp_dir()
            .join(format!("anyserve-index-{}", uuid::Uuid::new_v4()))
            .join("journal.sqlite");
        let runtime = Runtime::start(RuntimeConfig {
            journal: Some(JournalConfig::new(path)),
            ..Default::default()
        })
        .await
        .unwrap();
        let mut session = runtime.open_session(hello("w", "", Vec::new())).unwrap();

        for terminal in [JobState::Succeeded, JobState::Failed, JobState::Cancelled] {
            let mut spec = JobSpec::default();
            spec.demand.interface = "echo".to_string();
            spec.policy.durability = Some(Durability::Durable);
            let job = runtime
                .submit(SubmitRequest {
                    spec,
                    ..Default::default()
                })
                .await
                .unwrap()
                .job;
            let assign = next_assign(&mut session).await;
            let (link, _) = runtime
                .open_attempt(&pb::AttemptOpen {
                    lease_id: assign.lease_id,
                    generation: runtime.generation(),
                    resume_after_sequence: 0,
                })
                .await
                .unwrap();
            assert_matches_jobs(&mut runtime.inner.lock());
            assert_eq!(runtime.stats().running, 1);

            let outcome = match terminal {
                JobState::Succeeded => AttemptOutcome::Succeeded,
                JobState::Failed => {
                    AttemptOutcome::Failed(ErrorInfo::new("test_failure", "failed", false))
                }
                JobState::Cancelled => {
                    runtime.cancel(&job.job_id, "test".into()).await.unwrap();
                    AttemptOutcome::Cancelled
                }
                _ => unreachable!(),
            };
            runtime
                .finish_attempt(&link, outcome, Vec::new())
                .await
                .unwrap();

            assert_matches_jobs(&mut runtime.inner.lock());
            assert_eq!(runtime.stats().running, 0);
            let listed = runtime.list_jobs(JobFilter::default()).await.unwrap();
            assert_eq!(listed.jobs.len(), 1);
            assert_eq!(listed.jobs[0].state, terminal);

            // Simulate retention expiry without waiting for the ten-minute default.
            {
                let mut st = runtime.inner.lock();
                runtime.inner.evict_terminal_locked(&mut st, u64::MAX);
                assert_matches_jobs(&mut st);
            }
            let listed = runtime.list_jobs(JobFilter::default()).await.unwrap();
            assert!(listed.jobs.is_empty());
            assert!(listed.next_page_token.is_none());
            assert!(runtime.health().ready);
            assert_eq!(
                runtime.get_job(&job.job_id, false).await.unwrap().state,
                terminal
            );
        }
        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn finished_jobs_leave_no_timers_behind() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let mut session = runtime.open_session(hello("w", "", Vec::new())).unwrap();
        for _ in 0..3 {
            let mut spec = JobSpec::default();
            spec.demand.interface = "echo".to_string();
            spec.policy.durability = Some(Durability::Ephemeral);
            spec.policy.queue_timeout = Some(Duration::from_secs(60));
            spec.policy.execution_timeout = Some(Duration::from_secs(60));
            spec.policy.total_timeout = Some(Duration::from_secs(60));
            runtime
                .submit(SubmitRequest {
                    spec,
                    ..SubmitRequest::default()
                })
                .await
                .unwrap();
            let lease_id = next_assign(&mut session).await.lease_id;
            let (link, _) = runtime
                .open_attempt(&pb::AttemptOpen {
                    lease_id,
                    generation: runtime.generation(),
                    resume_after_sequence: 0,
                })
                .await
                .unwrap();
            runtime
                .finish_attempt(&link, AttemptOutcome::Succeeded, Vec::new())
                .await
                .unwrap();
        }
        // Every deadline of a finished job is cancelled, whichever kind it is.
        let timers = runtime.inner.timers.lock();
        assert!(timers.keys.is_empty(), "{:?}", timers.keys.values());
        assert_eq!(timers.dead, 9);
    }

    #[tokio::test]
    async fn a_frozen_job_returns_capacity_and_refuses_finish() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let mut handle = runtime
            .open_session(pb::Hello {
                worker_id: "w".to_string(),
                interfaces: vec!["echo".to_string()],
                max_concurrency: 1,
                ..Default::default()
            })
            .unwrap();
        let mut spec = JobSpec::default();
        spec.demand.interface = "echo".to_string();
        spec.policy.durability = Some(Durability::Ephemeral);
        let job = runtime
            .submit(SubmitRequest {
                spec,
                ..SubmitRequest::default()
            })
            .await
            .unwrap()
            .job;
        let assign = loop {
            if let pb::server_message::Msg::Assign(assign) = next_message(&mut handle).await {
                break assign;
            }
        };
        let (link, _) = runtime
            .open_attempt(&pb::AttemptOpen {
                lease_id: assign.lease_id.clone(),
                generation: assign.generation,
                resume_after_sequence: 0,
            })
            .await
            .unwrap();
        {
            let mut st = runtime.inner.lock();
            runtime.inner.freeze_locked(&mut st, &job.job_id, "test");
        }
        assert_eq!(runtime.list_workers()[0].active_leases, 0);
        let fence = loop {
            if let pb::server_message::Msg::Fence(fence) = next_message(&mut handle).await {
                break fence;
            }
        };
        assert_eq!(fence.lease_id, assign.lease_id);
        let refused = tokio::time::timeout(
            Duration::from_secs(1),
            runtime.finish_attempt(&link, AttemptOutcome::Succeeded, Vec::new()),
        )
        .await
        .expect("a frozen job's Finish does not wait")
        .unwrap_err();
        assert_eq!(refused.kind, ErrorKind::PersistenceUnavailable);
    }

    /// Bytes whose last drop records whether the runtime lock was free then.
    struct DropProbe {
        inner: std::sync::Weak<super::super::Inner>,
        lock_free: Arc<std::sync::Mutex<Option<bool>>>,
    }

    impl AsRef<[u8]> for DropProbe {
        fn as_ref(&self) -> &[u8] {
            b"probe"
        }
    }

    impl Drop for DropProbe {
        fn drop(&mut self) {
            let free = self
                .inner
                .upgrade()
                .is_some_and(|inner| inner.state.try_lock().is_some());
            *self.lock_free.lock().unwrap() = Some(free);
        }
    }

    #[tokio::test]
    async fn released_jobs_and_events_are_freed_after_the_lock() {
        let runtime = Runtime::start(RuntimeConfig {
            max_terminal_jobs: 1,
            ..RuntimeConfig::default()
        })
        .await
        .unwrap();
        let mut session = runtime.open_session(hello("w", "", Vec::new())).unwrap();
        let probe = |lock_free: &Arc<std::sync::Mutex<Option<bool>>>| {
            Bytes::from_owner(DropProbe {
                inner: Arc::downgrade(&runtime.inner),
                lock_free: Arc::clone(lock_free),
            })
        };
        let frame_freed = Arc::new(std::sync::Mutex::new(None));
        let result_freed = Arc::new(std::sync::Mutex::new(None));
        for round in 0..2 {
            submit_slot_job(&runtime).await;
            let lease_id = next_assign(&mut session).await.lease_id;
            let (link, _) = runtime
                .open_attempt(&pb::AttemptOpen {
                    lease_id: lease_id.clone(),
                    generation: runtime.generation(),
                    resume_after_sequence: 0,
                })
                .await
                .unwrap();
            let mut outputs = Vec::new();
            if round == 0 {
                runtime
                    .push_frame(
                        &lease_id,
                        pb::Frame {
                            sequence: 1,
                            data: probe(&frame_freed),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                outputs.push(Object::Inline {
                    data: probe(&result_freed),
                    metadata: Metadata::new(),
                });
            }
            runtime
                .finish_attempt(&link, AttemptOutcome::Succeeded, outputs)
                .await
                .unwrap();
            if round == 0 {
                // Nobody follows the first job: finishing it compacted its
                // log, frame included.
                assert_eq!(*frame_freed.lock().unwrap(), Some(true));
                assert_eq!(*result_freed.lock().unwrap(), None);
            }
        }
        // Finishing the second job evicted the first, result included.
        assert_eq!(*result_freed.lock().unwrap(), Some(true));
        assert!(runtime.inner.lock().released.jobs.is_empty());
    }

    #[tokio::test]
    async fn cross_namespace_held_leases_are_fenced_even_for_matching_worker_id() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let auth = crate::auth::AuthPolicy::default();
        let alpha_principal = worker_principal("alpha");
        let beta_principal = worker_principal("beta");
        let mut alpha_session = runtime
            .open_session_for(
                hello("shared-worker", "", Vec::new()),
                alpha_principal,
                &auth,
            )
            .unwrap();
        let mut spec = JobSpec::default();
        spec.demand.interface = "echo".into();
        spec.policy.durability = Some(Durability::Ephemeral);
        runtime
            .submit(SubmitRequest {
                namespace: Some("alpha".into()),
                job_id: Some("alpha-job".into()),
                spec,
                ..Default::default()
            })
            .await
            .unwrap();
        let lease_id = next_assign(&mut alpha_session).await.lease_id;

        // A worker in namespace "beta" with the exact same worker_id tries to claim alpha's lease.
        let mut beta_session = runtime
            .open_session_for(
                hello("shared-worker", "", vec![lease_id.clone()]),
                beta_principal,
                &auth,
            )
            .unwrap();
        match next_message(&mut beta_session).await {
            pb::server_message::Msg::Welcome(welcome) => {
                assert!(
                    welcome.resumed_lease_ids.is_empty(),
                    "cross-namespace lease must not resume: {:?}",
                    welcome.resumed_lease_ids
                );
            }
            other => panic!("expected Welcome, got {other:?}"),
        }
        match next_message(&mut beta_session).await {
            pb::server_message::Msg::Fence(fence) => assert_eq!(fence.lease_id, lease_id),
            other => panic!("expected Fence for stolen lease, got {other:?}"),
        }
        // Alpha's session still holds its lease.
        assert_eq!(
            runtime.inner.lock().leases[lease_id.as_str()]
                .session_id
                .as_ref(),
            alpha_session.session_id.as_str()
        );
    }

    #[tokio::test]
    async fn retrying_job_cancels_stale_phase_timers_and_dispatches_queued_work() {
        let runtime = Runtime::start(RuntimeConfig {
            default_initial_backoff: Duration::from_secs(60),
            default_max_backoff: Duration::from_secs(60),
            default_max_attempts: 3,
            default_max_in_flight_per_key: Some(1),
            ..Default::default()
        })
        .await
        .unwrap();
        let mut w1 = runtime.open_session(hello("w1", "", Vec::new())).unwrap();
        let mut w2 = runtime.open_session(hello("w2", "", Vec::new())).unwrap();

        let make_spec = || {
            let mut spec = JobSpec::default();
            spec.demand.interface = "echo".into();
            spec.policy.durability = Some(Durability::Ephemeral);
            spec.policy.concurrency_key = "arm-1".into();
            spec.policy.queue_timeout = Some(Duration::from_secs(60));
            spec.policy.execution_timeout = Some(Duration::from_secs(60));
            spec.policy.total_timeout = Some(Duration::from_secs(60));
            spec
        };
        runtime
            .submit(SubmitRequest {
                job_id: Some("job-1".into()),
                spec: make_spec(),
                ..Default::default()
            })
            .await
            .unwrap();
        runtime
            .submit(SubmitRequest {
                job_id: Some("job-2".into()),
                spec: make_spec(),
                ..Default::default()
            })
            .await
            .unwrap();

        let assign1 = tokio::select! {
            a = next_assign(&mut w1) => a,
            a = next_assign(&mut w2) => a,
        };
        let (link1, _) = runtime
            .open_attempt(&pb::AttemptOpen {
                lease_id: assign1.lease_id.clone(),
                generation: runtime.generation(),
                resume_after_sequence: 0,
            })
            .await
            .unwrap();
        // Retryable failure on job-1 releases the concurrency key and immediately dispatches job-2.
        runtime
            .finish_attempt(
                &link1,
                AttemptOutcome::Failed(ErrorInfo::new("flaky", "retry", true)),
                Vec::new(),
            )
            .await
            .unwrap();

        let job2_state = runtime.get_job("job-2", false).await.unwrap().state;
        assert_eq!(job2_state, JobState::Running);

        // Stale phase timers from job-1's previous queue/attempt must already be cancelled
        // while job-1 waits for retry backoff; only its TotalDeadline and the new QueueDeadline + Dispatch remain.
        {
            let st = runtime.inner.lock();
            let scoped1 =
                super::super::identity::encode_scoped_id(crate::auth::DEFAULT_NAMESPACE, "job-1");
            let job1 = &st.jobs[scoped1.as_str()];
            assert!(job1.total_timer.is_some());
            assert_eq!(job1.timers.len(), 2);
            let timers = runtime.inner.timers.lock();
            assert!(!timers.keys.values().any(|(_, k)| matches!(
                k,
                super::super::TimerKey::ExecutionDeadline { job_id, .. } if job_id.as_ref() == scoped1
            )));
        }

        // Complete job-2 cleanly and cancel waiting job-1: zero live timers remain.
        let assign2 = tokio::select! {
            a = next_assign(&mut w1) => a,
            a = next_assign(&mut w2) => a,
        };
        let (link2, _) = runtime
            .open_attempt(&pb::AttemptOpen {
                lease_id: assign2.lease_id.clone(),
                generation: runtime.generation(),
                resume_after_sequence: 0,
            })
            .await
            .unwrap();
        runtime
            .finish_attempt(&link2, AttemptOutcome::Succeeded, Vec::new())
            .await
            .unwrap();
        runtime.cancel("job-1", "done".into()).await.unwrap();
        let timers = runtime.inner.timers.lock();
        assert!(timers.keys.is_empty(), "{:?}", timers.keys);
    }

    #[tokio::test]
    async fn cross_namespace_attempt_open_is_fenced_live_and_replay() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let auth = crate::auth::AuthPolicy::default();
        let alpha = worker_principal("alpha");
        let beta = worker_principal("beta");
        let mut w_alpha = runtime
            .open_session_for(hello("w-alpha", "", Vec::new()), alpha.clone(), &auth)
            .unwrap();
        let mut spec = JobSpec::default();
        spec.demand.interface = "echo".into();
        spec.policy.durability = Some(Durability::Ephemeral);
        runtime
            .submit(SubmitRequest {
                namespace: Some("alpha".into()),
                job_id: Some("j-alpha".into()),
                spec,
                ..Default::default()
            })
            .await
            .unwrap();
        let assign = next_assign(&mut w_alpha).await;

        // Tenant "beta" must not open tenant "alpha"'s live lease.
        let err = match runtime
            .open_attempt_for(
                &beta,
                &auth,
                &pb::AttemptOpen {
                    lease_id: assign.lease_id.clone(),
                    generation: assign.generation,
                    resume_after_sequence: 0,
                },
            )
            .await
        {
            Ok(_) => panic!("beta worker must not open alpha live lease"),
            Err(WorkerOpenError::Runtime(err)) => err,
            Err(other) => panic!("expected StaleLease, got {other:?}"),
        };
        assert_eq!(err.kind, ErrorKind::StaleLease);

        // Tenant "alpha" opens and completes the attempt.
        let (link, _) = runtime
            .open_attempt_for(
                &alpha,
                &auth,
                &pb::AttemptOpen {
                    lease_id: assign.lease_id.clone(),
                    generation: assign.generation,
                    resume_after_sequence: 0,
                },
            )
            .await
            .unwrap();
        runtime
            .finish_attempt(&link, AttemptOutcome::Succeeded, Vec::new())
            .await
            .unwrap();

        // Tenant "beta" must also be fenced when attempting to replay alpha's finished lease.
        let err = match runtime
            .open_attempt_for(
                &beta,
                &auth,
                &pb::AttemptOpen {
                    lease_id: assign.lease_id.clone(),
                    generation: assign.generation,
                    resume_after_sequence: 0,
                },
            )
            .await
        {
            Ok(_) => panic!("beta worker must not replay alpha finished lease"),
            Err(WorkerOpenError::Runtime(err)) => err,
            Err(other) => panic!("expected StaleLease, got {other:?}"),
        };
        assert_eq!(err.kind, ErrorKind::StaleLease);
    }

    #[tokio::test]
    async fn empty_queues_and_namespaces_are_cleaned_up_on_dequeue() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let mut spec = JobSpec::default();
        spec.demand.interface = "ephemeral.iface".into();
        spec.policy.durability = Some(Durability::Ephemeral);
        let outcome = runtime
            .submit(SubmitRequest {
                namespace: Some("tenant-temp".into()),
                job_id: Some("temp-1".into()),
                spec,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!runtime.inner.lock().queues.is_empty());
        runtime
            .cancel_in("tenant-temp", &outcome.job.job_id, "done".into())
            .await
            .unwrap();
        let st = runtime.inner.lock();
        assert!(
            st.queues.is_empty(),
            "empty namespace/interface queues leaked: {:?}",
            st.queues.keys().collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn ephemeral_guest_namespaces_reclaim_all_maps_on_drain_and_eviction() {
        let runtime = Runtime::start(RuntimeConfig {
            max_terminal_jobs: 0,
            heartbeat_timeout: Duration::from_millis(50),
            reconnect_grace: Some(Duration::from_millis(10)),
            ..Default::default()
        })
        .await
        .unwrap();
        let auth = crate::auth::AuthPolicy::default();

        for i in 0..200u32 {
            let ns = format!("guest-{i:012x}");
            let mut sess = runtime
                .open_session_for(
                    hello(&format!("w-{i}"), "", Vec::new()),
                    worker_principal(&ns),
                    &auth,
                )
                .unwrap();
            let mut spec = JobSpec::default();
            spec.demand.interface = "echo".into();
            spec.policy.durability = Some(Durability::Ephemeral);
            runtime
                .submit(SubmitRequest {
                    namespace: Some(ns.clone()),
                    job_id: Some(format!("j-{i}")),
                    spec,
                    ..Default::default()
                })
                .await
                .unwrap();
            let assign = next_assign(&mut sess).await;
            let (link, _) = runtime
                .open_attempt_for(
                    &worker_principal(&ns),
                    &auth,
                    &pb::AttemptOpen {
                        lease_id: assign.lease_id.clone(),
                        generation: assign.generation,
                        resume_after_sequence: 0,
                    },
                )
                .await
                .unwrap();
            runtime
                .finish_attempt(&link, AttemptOutcome::Succeeded, Vec::new())
                .await
                .unwrap();
            runtime.session_closed(&sess.session_id, sess.connection);
        }

        // Wait past reconnect_grace so timer sweep removes all 200 disconnected guest sessions.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            {
                let st = runtime.inner.lock();
                if st.sessions.is_empty() {
                    break;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for disconnected guest sessions to expire"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        let st = runtime.inner.lock();
        assert!(st.jobs.is_empty(), "jobs leaked: {}", st.jobs.len());
        assert_eq!(
            st.job_index.namespace_count(),
            0,
            "job_index namespaces leaked"
        );
        assert!(st.queues.is_empty(), "queues leaked: {}", st.queues.len());
        assert!(
            st.scan_cursor.is_empty(),
            "scan_cursor leaked: {}",
            st.scan_cursor.len()
        );
        assert!(
            st.accepting.is_empty(),
            "accepting leaked: {}",
            st.accepting.len()
        );
        assert!(
            st.in_flight_concurrency.is_empty(),
            "in_flight_concurrency leaked: {}",
            st.in_flight_concurrency.len()
        );
        assert!(
            st.sessions_by_interface.is_empty(),
            "sessions_by_interface leaked: {}",
            st.sessions_by_interface.len()
        );
    }

    #[tokio::test]
    async fn hello_heartbeat_and_routing_key_bounds_enforced() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        // max_concurrency > 65536 rejected.
        let mut bad_hello = hello("w1", "", Vec::new());
        bad_hello.max_concurrency = 100_000;
        assert!(runtime.open_session(bad_hello).is_err());

        // Negative or oversized total_capacity rejected.
        let mut neg_cap = hello("w1", "", Vec::new());
        neg_cap.total_capacity.insert("gpu".into(), -1);
        assert!(runtime.open_session(neg_cap).is_err());

        // Routing key length > max_identifier_bytes rejected.
        let mut big_key = JobSpec::default();
        big_key.demand.interface = "echo".into();
        big_key.demand.affinity_key = "k".repeat(300);
        assert!(
            runtime
                .submit(SubmitRequest {
                    spec: big_key,
                    ..Default::default()
                })
                .await
                .is_err()
        );

        // Heartbeat utilization NaN/Inf sanitized and custom capped; saturating total_capacity sum.
        let mut big_cap = hello("w-cap-1", "", Vec::new());
        big_cap.total_capacity.insert("mem".into(), i64::MAX);
        let h1 = runtime.open_session(big_cap).unwrap();
        let mut big_cap2 = hello("w-cap-2", "", Vec::new());
        big_cap2.total_capacity.insert("mem".into(), i64::MAX);
        let _h2 = runtime.open_session(big_cap2).unwrap();

        let mut custom = std::collections::HashMap::new();
        custom.insert("nan".into(), f64::NAN);
        for i in 0..80 {
            custom.insert(format!("k{i}"), i as f64);
        }
        runtime
            .session_message(
                &h1.session_id,
                h1.connection,
                pb::worker_message::Msg::Heartbeat(pb::Heartbeat {
                    load: Some(pb::Load {
                        queued: 1,
                        running: 1,
                        utilization: f64::NAN,
                        custom,
                    }),
                }),
            )
            .unwrap();
        let snap = runtime.snapshot();
        assert_eq!(snap.workers.total_capacity["mem"], i64::MAX);
        let w = runtime
            .list_workers()
            .into_iter()
            .find(|w| w.session_id == h1.session_id)
            .unwrap();
        assert_eq!(w.load.utilization, 0.0);
        assert!(w.load.custom.len() <= 64);
        assert!(!w.load.custom.contains_key("nan"));
    }

    #[tokio::test]
    async fn disconnect_revoked_and_expired_sessions_isolates_victims() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let policy = crate::auth::AuthPolicy::default();
        let now = crate::now_ms() / 1000;
        let p_revoked = crate::auth::Principal {
            jti: Some("jti-bad".into()),
            exp: Some(now + 3600),
            ..worker_principal("ns-a")
        };
        let p_keep = crate::auth::Principal {
            jti: Some("jti-ok".into()),
            exp: Some(now + 3600),
            ..worker_principal("ns-b")
        };
        let s_bad = runtime
            .open_session_for(hello("w-bad", "", Vec::new()), p_revoked, &policy)
            .unwrap();
        let s_ok = runtime
            .open_session_for(hello("w-ok", "", Vec::new()), p_keep, &policy)
            .unwrap();

        policy.apply_revocations(crate::auth::RevocationSnapshot {
            version: 1,
            revoked_jtis: vec!["jti-bad".into()],
        });
        assert_eq!(runtime.disconnect_revoked_and_expired_sessions(&policy), 1);
        let workers = runtime.list_workers();
        assert!(
            !workers
                .iter()
                .any(|w| w.session_id == s_bad.session_id && w.offline_since_ms.is_none())
        );
        assert!(workers.iter().any(|w| w.session_id == s_bad.session_id
            && !w.connected
            && w.offline_since_ms.is_some()));
        assert!(
            workers
                .iter()
                .any(|w| w.session_id == s_ok.session_id && w.connected)
        );
    }

    #[tokio::test]
    async fn tenant_quotas_isolate_noisy_namespace() {
        let runtime = Runtime::start(RuntimeConfig {
            tenant_quotas: crate::runtime::api::TenantQuotas {
                max_sessions_per_namespace: Some(1),
                max_pending_jobs_per_namespace: Some(1),
                max_interfaces_per_namespace: Some(1),
                ..Default::default()
            },
            ..Default::default()
        })
        .await
        .unwrap();
        let auth = crate::auth::AuthPolicy::default();

        let _s1 = runtime
            .open_session_for(
                hello("w1", "", Vec::new()),
                worker_principal("noisy"),
                &auth,
            )
            .unwrap();
        // Second session in "noisy" is blocked, while "clean" succeeds.
        assert!(
            runtime
                .open_session_for(
                    hello("w2", "", Vec::new()),
                    worker_principal("noisy"),
                    &auth
                )
                .is_err()
        );
        let _clean = runtime
            .open_session_for(
                hello("w1", "", Vec::new()),
                worker_principal("clean"),
                &auth,
            )
            .unwrap();

        let mut spec1 = JobSpec::default();
        spec1.demand.interface = "unserved.a".into();
        spec1.policy.durability = Some(Durability::Ephemeral);
        runtime
            .submit(SubmitRequest {
                namespace: Some("noisy".into()),
                spec: spec1,
                ..Default::default()
            })
            .await
            .unwrap();
        // Second pending job / interface in "noisy" rejected; "clean" succeeds.
        let mut spec2 = JobSpec::default();
        spec2.demand.interface = "unserved.b".into();
        spec2.policy.durability = Some(Durability::Ephemeral);
        assert!(
            runtime
                .submit(SubmitRequest {
                    namespace: Some("noisy".into()),
                    spec: spec2.clone(),
                    ..Default::default()
                })
                .await
                .is_err()
        );
        runtime
            .submit(SubmitRequest {
                namespace: Some("clean".into()),
                spec: spec2,
                ..Default::default()
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn lifecycle_counters_and_drain_session_behave_accurately() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let auth = crate::auth::AuthPolicy::default();
        let alpha = worker_principal("alpha");
        let mut h = runtime
            .open_session_for(hello("w-drain", "", Vec::new()), alpha.clone(), &auth)
            .unwrap();
        let _welcome = next_message(&mut h).await;

        // Cross-namespace drain reports NotFound without affecting the session.
        let err = runtime
            .drain_session(Some("beta"), &h.session_id)
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::NotFound);
        assert!(!runtime.list_workers()[0].draining);

        // Submit + dispatch + succeed 1 job, fail 1 job, cancel 1 queued job.
        let mut spec = JobSpec::default();
        spec.demand.interface = "echo".into();
        spec.policy.durability = Some(Durability::Ephemeral);
        spec.policy.max_attempts = Some(1);

        runtime
            .submit(SubmitRequest {
                namespace: Some("alpha".into()),
                spec: spec.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        let a1 = next_assign(&mut h).await;
        let (link1, _) = runtime
            .open_attempt_for(
                &alpha,
                &auth,
                &pb::AttemptOpen {
                    lease_id: a1.lease_id.clone(),
                    generation: a1.generation,
                    resume_after_sequence: 0,
                },
            )
            .await
            .unwrap();
        runtime
            .finish_attempt(&link1, AttemptOutcome::Succeeded, Vec::new())
            .await
            .unwrap();

        // Fail 1 job cleanly.
        runtime
            .submit(SubmitRequest {
                namespace: Some("alpha".into()),
                spec: spec.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        let a2 = next_assign(&mut h).await;
        let (link2, _) = runtime
            .open_attempt_for(
                &alpha,
                &auth,
                &pb::AttemptOpen {
                    lease_id: a2.lease_id,
                    generation: a2.generation,
                    resume_after_sequence: 0,
                },
            )
            .await
            .unwrap();
        runtime
            .finish_attempt(
                &link2,
                AttemptOutcome::Failed(ErrorInfo::new("boom", "boom", false)),
                Vec::new(),
            )
            .await
            .unwrap();

        // Drain session in matching namespace.
        runtime.drain_session(Some("alpha"), &h.session_id).unwrap();
        assert!(runtime.list_workers()[0].draining);
        assert!(matches!(
            next_message(&mut h).await,
            pb::server_message::Msg::Drain(_)
        ));

        // Submit & cancel a queued job while worker is draining.
        let j3 = runtime
            .submit(SubmitRequest {
                namespace: Some("alpha".into()),
                spec,
                ..Default::default()
            })
            .await
            .unwrap()
            .job
            .job_id;
        runtime
            .cancel_in("alpha", &j3, "test cancel".into())
            .await
            .unwrap();

        let stats = runtime.snapshot().stats;
        assert_eq!(stats.jobs_submitted_total, 3);
        assert_eq!(stats.attempts_started_total, 2);
        assert_eq!(stats.jobs_succeeded_total, 1);
        assert_eq!(stats.jobs_failed_total, 1);
        assert_eq!(stats.jobs_cancelled_total, 1);
    }

    #[tokio::test]
    async fn max_interfaces_per_namespace_covers_ephemeral_accepting_and_workers() {
        use crate::journal::{
            BoxFuture, CommitOutcome, JournalBackend, JournalOp, Leadership, LeaseHandle, Recovery,
        };

        struct HoldAcceptBackend {
            gate: Arc<tokio::sync::Notify>,
            held_tx: Arc<std::sync::Mutex<Vec<oneshot::Sender<CommitOutcome>>>>,
        }

        impl JournalBackend for HoldAcceptBackend {
            fn try_acquire_leadership(&self) -> BoxFuture<'_, anyhow::Result<Option<Leadership>>> {
                Box::pin(async {
                    Ok(Some(Leadership {
                        term: 1,
                        recovery: Recovery {
                            generation: 1,
                            active: Vec::new(),
                            terminal: Vec::new(),
                            workers: Vec::new(),
                            live_settings_json: None,
                        },
                        lease: LeaseHandle::always_held(),
                    }))
                })
            }
            fn enqueue(
                &self,
                _term: u64,
                op: JournalOp,
            ) -> Result<oneshot::Receiver<CommitOutcome>, RuntimeError> {
                let (tx, rx) = oneshot::channel();
                if matches!(op, JournalOp::Accept(_)) {
                    self.held_tx.lock().unwrap().push(tx);
                    self.gate.notify_waiters();
                } else {
                    let _ = tx.send(CommitOutcome::Committed);
                }
                Ok(rx)
            }
        }

        let gate = Arc::new(tokio::sync::Notify::new());
        let held_tx = Arc::new(std::sync::Mutex::new(Vec::new()));
        let backend = Arc::new(HoldAcceptBackend {
            gate: Arc::clone(&gate),
            held_tx: Arc::clone(&held_tx),
        });
        let runtime = Runtime::start_with_backend(
            RuntimeConfig {
                tenant_quotas: crate::runtime::api::TenantQuotas {
                    max_sessions_per_namespace: None,
                    max_pending_jobs_per_namespace: None,
                    max_interfaces_per_namespace: Some(2),
                    ..Default::default()
                },
                ..Default::default()
            },
            Some(backend),
        )
        .await
        .unwrap();
        let auth = crate::auth::AuthPolicy::default();

        // 1. Ephemeral distinct interface cap (without pending-job cap collision).
        let make_spec = |iface: &str, dur: Durability| {
            let mut spec = JobSpec::default();
            spec.demand.interface = iface.into();
            spec.policy.durability = Some(dur);
            spec
        };
        for iface in ["eph.a", "eph.b", "eph.a"] {
            runtime
                .submit(SubmitRequest {
                    namespace: Some("ns-eph".into()),
                    spec: make_spec(iface, Durability::Ephemeral),
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        assert_eq!(
            runtime
                .submit(SubmitRequest {
                    namespace: Some("ns-eph".into()),
                    spec: make_spec("eph.c", Durability::Ephemeral),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .kind,
            ErrorKind::ResourceExhausted
        );

        // 2. Concurrent durable Accepting jobs count distinct interfaces before commit.
        let rt1 = runtime.clone();
        let s1 = tokio::spawn(async move {
            rt1.submit(SubmitRequest {
                namespace: Some("ns-dur".into()),
                spec: make_spec("dur.a", Durability::Durable),
                ..Default::default()
            })
            .await
        });
        let rt2 = runtime.clone();
        let s2 = tokio::spawn(async move {
            rt2.submit(SubmitRequest {
                namespace: Some("ns-dur".into()),
                spec: make_spec("dur.b", Durability::Durable),
                ..Default::default()
            })
            .await
        });
        while held_tx.lock().unwrap().len() < 2 {
            gate.notified().await;
        }
        assert_eq!(
            runtime
                .submit(SubmitRequest {
                    namespace: Some("ns-dur".into()),
                    spec: make_spec("dur.c", Durability::Durable),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .kind,
            ErrorKind::ResourceExhausted
        );
        for tx in held_tx.lock().unwrap().drain(..) {
            let _ = tx.send(CommitOutcome::Committed);
        }
        s1.await.unwrap().unwrap();
        s2.await.unwrap().unwrap();

        // 3. Worker Hello.interfaces cap (fresh, cross-session, and resume replacement).
        let mut too_many = hello("w-over", "", Vec::new());
        too_many.interfaces = vec!["i.1".into(), "i.2".into(), "i.3".into()];
        assert!(
            runtime
                .open_session_for(too_many, worker_principal("ns-w"), &auth)
                .is_err()
        );

        let mut h1_hello = hello("w-1", "", Vec::new());
        h1_hello.interfaces = vec!["i.1".into(), "i.2".into()];
        let h1 = runtime
            .open_session_for(h1_hello, worker_principal("ns-w"), &auth)
            .unwrap();
        let mut h2_hello = hello("w-2", "", Vec::new());
        h2_hello.interfaces = vec!["i.2".into(), "i.3".into()];
        assert!(
            runtime
                .open_session_for(h2_hello, worker_principal("ns-w"), &auth)
                .is_err()
        );
        // Resuming w-1 replaces its own interface set, so ["i.3", "i.4"] stays within cap 2.
        let mut resume_h1 = hello("w-1", &h1.session_id, Vec::new());
        resume_h1.interfaces = vec!["i.3".into(), "i.4".into()];
        let _resumed = runtime
            .open_session_for(resume_h1, worker_principal("ns-w"), &auth)
            .unwrap();
        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn active_lease_revocation_fences_immediately_expires_via_maintenance_and_preserves_drain()
     {
        let runtime = Runtime::start(RuntimeConfig {
            reconnect_grace: Some(Duration::from_secs(60)),
            default_max_attempts: 2,
            ..Default::default()
        })
        .await
        .unwrap();
        let policy = crate::auth::AuthPolicy::default();
        let now_s = crate::now_ms() / 1000;
        let p_rev = crate::auth::Principal {
            jti: Some("jti-active".into()),
            exp: Some(now_s + 3600),
            ..worker_principal("ns-r")
        };
        let mut handle = runtime
            .open_session_for(hello("w-rev", "", Vec::new()), p_rev.clone(), &policy)
            .unwrap();
        let mut spec = JobSpec::default();
        spec.demand.interface = "echo".into();
        spec.policy.durability = Some(Durability::Ephemeral);
        let job = runtime
            .submit(SubmitRequest {
                namespace: Some("ns-r".into()),
                spec: spec.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .job;
        let assign = next_assign(&mut handle).await;
        let (link, _) = runtime
            .open_attempt_for(
                &p_rev,
                &policy,
                &pb::AttemptOpen {
                    lease_id: assign.lease_id.clone(),
                    generation: assign.generation,
                    resume_after_sequence: 0,
                },
            )
            .await
            .unwrap();
        runtime
            .push_frame(
                &assign.lease_id,
                pb::Frame {
                    sequence: 1,
                    data: Bytes::from_static(b"ok"),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        // Revoke JTI: session + lease fenced IMMEDIATELY without waiting 60s reconnect_grace.
        policy.apply_revocations(crate::auth::RevocationSnapshot {
            version: 1,
            revoked_jtis: vec!["jti-active".into()],
        });
        assert_eq!(runtime.disconnect_revoked_and_expired_sessions(&policy), 1);
        assert_eq!(runtime.snapshot().workers.total, 0);
        assert!(
            runtime
                .list_workers()
                .iter()
                .all(|w| !w.connected && w.offline_since_ms.is_some())
        );
        assert!(handle.messages.recv().await.is_none());
        assert_eq!(
            runtime
                .get_job_in("ns-r", &job.job_id, false)
                .await
                .unwrap()
                .state,
            JobState::Queued
        );
        assert_eq!(
            runtime
                .push_frame(
                    &assign.lease_id,
                    pb::Frame {
                        sequence: 2,
                        data: Bytes::from_static(b"stale"),
                        ..Default::default()
                    },
                )
                .await
                .unwrap_err()
                .kind,
            ErrorKind::StaleLease
        );
        assert!(matches!(
            runtime
                .finish_attempt(&link, AttemptOutcome::Succeeded, Vec::new())
                .await
                .unwrap(),
            FinishStatus::Fenced(_)
        ));

        // TOCTOU check under runtime lock rejects revoked credentials on open_session_for / open_attempt_for.
        let before_rej = policy.auth_rejections_total();
        assert!(matches!(
            runtime.open_session_for(hello("w-rev", "", Vec::new()), p_rev.clone(), &policy),
            Err(WorkerOpenError::Unauthenticated(_))
        ));
        assert!(matches!(
            runtime
                .open_attempt_for(
                    &p_rev,
                    &policy,
                    &pb::AttemptOpen {
                        lease_id: assign.lease_id,
                        generation: assign.generation,
                        resume_after_sequence: 0,
                    },
                )
                .await,
            Err(WorkerOpenError::Unauthenticated(_))
        ));
        assert_eq!(policy.auth_rejections_total(), before_rej + 2);

        // Built-in maintenance loop sweeps expired session even without revocation poller.
        let p_exp = crate::auth::Principal {
            jti: Some("jti-exp".into()),
            exp: Some(crate::now_ms() / 1000 + 1),
            ..worker_principal("ns-exp")
        };
        let mut h_exp = runtime
            .open_session_for(hello("w-exp", "", Vec::new()), p_exp, &policy)
            .unwrap();
        let _welcome = next_message(&mut h_exp).await;
        tokio::time::timeout(Duration::from_secs(4), async {
            while h_exp.messages.recv().await.is_some() {}
        })
        .await
        .expect("maintenance loop must evict expired worker session");
        assert!(
            !runtime
                .list_workers()
                .iter()
                .any(|w| w.session_id == h_exp.session_id && w.offline_since_ms.is_none())
        );

        // Draining set while disconnected in reconnect grace survives reconnect and sends Drain.
        let p_drain = worker_principal("ns-d");
        let mut h_drain = runtime
            .open_session_for(hello("w-d", "", Vec::new()), p_drain.clone(), &policy)
            .unwrap();
        runtime
            .submit(SubmitRequest {
                namespace: Some("ns-d".into()),
                spec,
                ..Default::default()
            })
            .await
            .unwrap();
        let d_assign = next_assign(&mut h_drain).await;
        let sid = h_drain.session_id.clone();
        runtime.session_closed(&sid, h_drain.connection);
        runtime.drain_session(Some("ns-d"), &sid).unwrap();
        let mut h_resumed = runtime
            .open_session_for(
                hello("w-d", &sid, vec![d_assign.lease_id]),
                p_drain,
                &policy,
            )
            .unwrap();
        assert!(matches!(
            next_message(&mut h_resumed).await,
            pb::server_message::Msg::Welcome(_)
        ));
        assert!(matches!(
            next_message(&mut h_resumed).await,
            pb::server_message::Msg::Drain(_)
        ));
        assert!(
            runtime
                .list_workers()
                .iter()
                .any(|w| w.session_id == sid && w.draining)
        );
        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn unbounded_error_and_reason_strings_are_truncated_at_utf8_boundaries() {
        use crate::runtime::api::{MAX_ERROR_CODE_BYTES, MAX_ERROR_MESSAGE_BYTES};

        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let mut w = runtime
            .open_session(hello("w-err", "", Vec::new()))
            .unwrap();
        let long_msg = "é".repeat(3_000); // 6000 bytes, 2-byte UTF-8 chars
        let long_code = "🦀".repeat(50); // 200 bytes, 4-byte UTF-8 chars

        // 1. ErrorInfo::bounded caps both code and message cleanly on UTF-8 char boundaries.
        let bounded = ErrorInfo::bounded(long_code, long_msg.clone(), false);
        assert!(bounded.code.len() <= MAX_ERROR_CODE_BYTES);
        assert_eq!(bounded.code.len(), MAX_ERROR_CODE_BYTES);
        assert!(bounded.message.len() <= MAX_ERROR_MESSAGE_BYTES);
        assert_eq!(bounded.message.len(), MAX_ERROR_MESSAGE_BYTES);

        // 2. AssignReply.reject_reason capped cleanly.
        let mut spec = JobSpec::default();
        spec.demand.interface = "echo".into();
        spec.policy.durability = Some(Durability::Ephemeral);
        spec.policy.max_attempts = Some(1);
        let j1 = runtime
            .submit(SubmitRequest {
                spec: spec.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .job;
        let a1 = next_assign(&mut w).await;
        runtime
            .session_message(
                &w.session_id,
                w.connection,
                pb::worker_message::Msg::AssignReply(pb::AssignReply {
                    lease_id: a1.lease_id,
                    accepted: false,
                    reject_reason: long_msg.clone(),
                }),
            )
            .unwrap();
        let v1 = runtime.get_job(&j1.job_id, false).await.unwrap();
        assert!(v1.error.unwrap().message.len() <= MAX_ERROR_MESSAGE_BYTES);

        // 3. CancelRequest.reason capped cleanly.
        spec.demand.interface = "unserved".into();
        let j2 = runtime
            .submit(SubmitRequest {
                spec,
                ..Default::default()
            })
            .await
            .unwrap()
            .job;
        let cancelled = runtime.cancel(&j2.job_id, long_msg).await.unwrap();
        assert!(cancelled.error.unwrap().message.len() <= MAX_ERROR_MESSAGE_BYTES);
        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn lifecycle_counters_ignore_recovery_and_rolled_back_commits() {
        use crate::journal::{
            BoxFuture, CommitOutcome, JournalBackend, JournalOp, Leadership, LeaseHandle, Recovery,
            StoredJob,
        };
        use std::sync::atomic::{AtomicBool, Ordering};

        struct RollbackBackend {
            rollback_accept: AtomicBool,
            rollback_start: AtomicBool,
        }

        impl JournalBackend for RollbackBackend {
            fn try_acquire_leadership(&self) -> BoxFuture<'_, anyhow::Result<Option<Leadership>>> {
                let mut spec = JobSpec::default();
                spec.demand.interface = "echo".into();
                spec.policy.durability = Some(Durability::Durable);
                let recovered = StoredJob {
                    job_id: "recovered-0".into(),
                    state: JobState::Queued,
                    spec,
                    spec_hash: "hr".into(),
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
                        term: 1,
                        recovery: Recovery {
                            generation: 1,
                            active: vec![recovered],
                            terminal: Vec::new(),
                            workers: Vec::new(),
                            live_settings_json: None,
                        },
                        lease: LeaseHandle::always_held(),
                    }))
                })
            }
            fn enqueue(
                &self,
                _term: u64,
                op: JournalOp,
            ) -> Result<oneshot::Receiver<CommitOutcome>, RuntimeError> {
                let (tx, rx) = oneshot::channel();
                let outcome = match op {
                    JournalOp::Accept(_) if self.rollback_accept.load(Ordering::Acquire) => {
                        CommitOutcome::RolledBack("disk full".into())
                    }
                    JournalOp::AttemptStart(_) if self.rollback_start.load(Ordering::Acquire) => {
                        CommitOutcome::RolledBack("disk full".into())
                    }
                    _ => CommitOutcome::Committed,
                };
                let _ = tx.send(outcome);
                Ok(rx)
            }
        }

        let backend = Arc::new(RollbackBackend {
            rollback_accept: AtomicBool::new(true),
            rollback_start: AtomicBool::new(true),
        });
        let runtime = Runtime::start_with_backend(
            RuntimeConfig::default(),
            Some(Arc::clone(&backend) as Arc<dyn JournalBackend>),
        )
        .await
        .unwrap();
        // Recovered job did NOT increment jobs_submitted_total.
        assert_eq!(runtime.stats().jobs_submitted_total, 0);

        // Rolled-back durable accept does NOT increment jobs_submitted_total.
        let mut spec = JobSpec::default();
        spec.demand.interface = "echo".into();
        spec.policy.durability = Some(Durability::Durable);
        assert!(
            runtime
                .submit(SubmitRequest {
                    spec: spec.clone(),
                    ..Default::default()
                })
                .await
                .is_err()
        );
        assert_eq!(runtime.stats().jobs_submitted_total, 0);

        // Restore journal writes via Probe, then trigger rolled-back AttemptStart on recovered job.
        backend.rollback_accept.store(false, Ordering::Release);
        {
            let _ = runtime.inner.commit(JournalOp::Probe, |_, _| {});
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        let _w = runtime.open_session(hello("w-rb", "", Vec::new())).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(runtime.stats().attempts_started_total, 0);

        // Once AttemptStart commits, attempts_started_total increments cleanly.
        backend.rollback_start.store(false, Ordering::Release);
        {
            let _ = runtime.inner.commit(JournalOp::Probe, |_, _| {});
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            while runtime.stats().attempts_started_total == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("committed attempt start must increment counter");
        assert_eq!(runtime.stats().attempts_started_total, 1);
        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn tenant_quotas_prefix_overrides_cap_guests_and_preserve_default_tenants() {
        use crate::error::ErrorKind;
        use crate::runtime::api::{NamespaceQuotaOverride, TenantQuotas};

        let hello_ifaces = |worker_id: &str, ifaces: &[&str]| pb::Hello {
            interfaces: ifaces.iter().map(|s| (*s).to_string()).collect(),
            ..hello(worker_id, "", Vec::new())
        };

        // 1. Unconfigured prefix_overrides behaves identically to base TenantQuotas
        //    (including exact error kind and error message at runtime).
        let base_only = TenantQuotas {
            max_sessions_per_namespace: Some(1),
            max_pending_jobs_per_namespace: Some(1),
            max_interfaces_per_namespace: Some(1),
            prefix_overrides: Vec::new(),
        };
        let resolved_base = base_only.resolve_for("guest-abc");
        assert_eq!(resolved_base.matched_prefix, None);
        assert_eq!(resolved_base.max_sessions_per_namespace, Some(1));
        assert_eq!(resolved_base.max_pending_jobs_per_namespace, Some(1));
        assert_eq!(resolved_base.max_interfaces_per_namespace, Some(1));
        assert_eq!(resolved_base.max_total_sessions, None);
        assert_eq!(resolved_base.max_total_pending_jobs, None);
        {
            let rt_base = Runtime::start(RuntimeConfig {
                tenant_quotas: base_only,
                ..Default::default()
            })
            .await
            .unwrap();
            let auth_base = crate::auth::AuthPolicy::default();
            let _s = rt_base
                .open_session_for(
                    hello_ifaces("bw-1", &["echo"]),
                    worker_principal("guest-abc"),
                    &auth_base,
                )
                .unwrap();
            match rt_base.open_session_for(
                hello_ifaces("bw-2", &["echo"]),
                worker_principal("guest-abc"),
                &auth_base,
            ) {
                Err(WorkerOpenError::Runtime(err)) => {
                    assert_eq!(err.kind, ErrorKind::ResourceExhausted);
                    assert_eq!(
                        err.message(),
                        "worker session limit reached for namespace 'guest-abc'"
                    );
                }
                Ok(_) => panic!("expected ResourceExhausted without prefix_overrides"),
                Err(other) => panic!("unexpected error without prefix_overrides: {other:?}"),
            }
            let mut base_spec = JobSpec::default();
            base_spec.demand.interface = "unserved.a".into();
            base_spec.policy.durability = Some(Durability::Ephemeral);
            rt_base
                .submit(SubmitRequest {
                    namespace: Some("guest-abc".into()),
                    spec: base_spec.clone(),
                    ..Default::default()
                })
                .await
                .unwrap();
            // Unconfigured prefix_overrides must not populate pending_namespaces index.
            assert!(rt_base.inner.lock().job_index.pending_namespaces_is_empty());
            let err = rt_base
                .submit(SubmitRequest {
                    namespace: Some("guest-abc".into()),
                    spec: base_spec,
                    ..Default::default()
                })
                .await
                .unwrap_err();
            assert_eq!(err.kind, ErrorKind::ResourceExhausted);
            assert_eq!(
                err.message(),
                "unfinished job limit reached for namespace 'guest-abc'"
            );
            rt_base.shutdown().await;
        }

        // 2. Longest-prefix match: `guest-vip-` beats `guest-` and inherits omitted fields.
        let runtime = Runtime::start(RuntimeConfig {
            tenant_quotas: TenantQuotas {
                max_sessions_per_namespace: Some(4),
                max_pending_jobs_per_namespace: Some(5),
                max_interfaces_per_namespace: Some(4),
                prefix_overrides: vec![
                    NamespaceQuotaOverride {
                        prefix: "guest-".into(),
                        max_sessions_per_namespace: Some(2),
                        max_pending_jobs_per_namespace: Some(2),
                        max_interfaces_per_namespace: Some(1),
                        max_total_sessions: Some(3),
                        max_total_pending_jobs: Some(3),
                    },
                    NamespaceQuotaOverride {
                        prefix: "guest-vip-".into(),
                        max_sessions_per_namespace: Some(3),
                        max_pending_jobs_per_namespace: None, // inherits base 5
                        max_interfaces_per_namespace: None,   // inherits base 4
                        max_total_sessions: Some(3),
                        max_total_pending_jobs: Some(6),
                    },
                ],
            },
            ..Default::default()
        })
        .await
        .unwrap();
        let auth = crate::auth::AuthPolicy::default();

        // Longest-prefix resolution check.
        let vip = runtime
            .inner
            .config
            .tenant_quotas
            .resolve_for("guest-vip-1");
        assert_eq!(vip.matched_prefix, Some("guest-vip-"));
        assert_eq!(vip.max_sessions_per_namespace, Some(3));
        assert_eq!(vip.max_pending_jobs_per_namespace, Some(5));
        assert_eq!(vip.max_interfaces_per_namespace, Some(4));

        // 3. Per-namespace guest session + interface caps (2 sessions, 1 interface).
        let g1_s1 = runtime
            .open_session_for(
                hello_ifaces("gw-1", &["echo"]),
                worker_principal("guest-1"),
                &auth,
            )
            .unwrap();
        let g1_s1_id = g1_s1.session_id.clone();
        // Registering a 2nd distinct interface in guest-1 fails with ResourceExhausted.
        match runtime.open_session_for(
            hello_ifaces("gw-iface", &["other"]),
            worker_principal("guest-1"),
            &auth,
        ) {
            Err(WorkerOpenError::Runtime(err)) => {
                assert_eq!(err.kind, ErrorKind::ResourceExhausted);
                assert!(
                    err.message()
                        .contains("registered interface limit reached for namespace 'guest-1'"),
                    "{}",
                    err.message()
                );
            }
            Ok(_) => panic!("expected ResourceExhausted for guest interface cap, got Ok"),
            Err(other) => panic!("expected Runtime error for guest interface cap, got {other:?}"),
        }
        let _g1_s2 = runtime
            .open_session_for(
                hello_ifaces("gw-2", &["echo"]),
                worker_principal("guest-1"),
                &auth,
            )
            .unwrap();
        // 3rd session in guest-1 hits per-namespace limit (2) with ResourceExhausted.
        match runtime.open_session_for(
            hello_ifaces("gw-3", &["echo"]),
            worker_principal("guest-1"),
            &auth,
        ) {
            Err(WorkerOpenError::Runtime(err)) => {
                assert_eq!(err.kind, ErrorKind::ResourceExhausted);
                assert!(
                    err.message().contains("namespace 'guest-1'"),
                    "{}",
                    err.message()
                );
            }
            Ok(_) => panic!("expected ResourceExhausted for guest per-ns session cap, got Ok"),
            Err(other) => {
                panic!("expected Runtime error for guest per-ns session cap, got {other:?}")
            }
        }

        // 4. Prefix aggregate session cap (3 total across guest-*).
        let _g2_s1 = runtime
            .open_session_for(
                hello_ifaces("gw-4", &["echo"]),
                worker_principal("guest-2"),
                &auth,
            )
            .unwrap();
        // guest-3's 1st session is rejected by aggregate cap (3) with ResourceExhausted.
        match runtime.open_session_for(
            hello_ifaces("gw-5", &["echo"]),
            worker_principal("guest-3"),
            &auth,
        ) {
            Err(WorkerOpenError::Runtime(err)) => {
                assert_eq!(err.kind, ErrorKind::ResourceExhausted);
                assert!(
                    err.message().contains("namespace prefix 'guest-'"),
                    "{}",
                    err.message()
                );
            }
            Ok(_) => panic!("expected ResourceExhausted for guest aggregate session cap, got Ok"),
            Err(other) => {
                panic!("expected Runtime error for guest aggregate session cap, got {other:?}")
            }
        }

        // 4b. Resuming an existing session while BOTH per-namespace (2/2) and prefix
        //     aggregate (3/3) session caps are full must succeed and not double-count.
        assert_eq!(runtime.inner.lock().sessions.len(), 3);
        let mut resume_hello = hello_ifaces("gw-1", &["echo"]);
        resume_hello.resume_session_id = g1_s1_id.clone();
        drop(g1_s1);
        let _g1_s1_resumed = runtime
            .open_session_for(resume_hello, worker_principal("guest-1"), &auth)
            .expect("resuming an existing session must bypass saturated prefix session cap");
        assert_eq!(_g1_s1_resumed.session_id, g1_s1_id);
        assert_eq!(runtime.inner.lock().sessions.len(), 3);
        // Aggregate cap is still full (3/3), so guest-3 remains rejected.
        assert!(matches!(
            runtime.open_session_for(
                hello_ifaces("gw-6", &["echo"]),
                worker_principal("guest-3"),
                &auth,
            ),
            Err(WorkerOpenError::Runtime(err)) if err.kind == ErrorKind::ResourceExhausted
        ));

        // 5. Authenticated `gh-*` tenant is completely unaffected by guest aggregate saturation.
        let mut gh_sessions = Vec::new();
        for i in 0..4 {
            let iface = format!("iface.{i}");
            gh_sessions.push(
                runtime
                    .open_session_for(
                        hello_ifaces(&format!("ghw-{i}"), &[iface.as_str()]),
                        worker_principal("gh-42"),
                        &auth,
                    )
                    .unwrap(),
            );
        }

        // 6. Guest per-namespace pending cap (2), interface cap (1), and aggregate pending cap (3).
        let make_spec = |iface: &str| {
            let mut spec = JobSpec::default();
            spec.demand.interface = iface.into();
            spec.policy.durability = Some(Durability::Ephemeral);
            spec
        };
        let g1_j1 = runtime
            .submit(SubmitRequest {
                namespace: Some("guest-1".into()),
                spec: make_spec("unserved.a"),
                ..Default::default()
            })
            .await
            .unwrap();
        // 2nd distinct queued interface in guest-1 rejected (max_interfaces_per_namespace = 1).
        let err = runtime
            .submit(SubmitRequest {
                namespace: Some("guest-1".into()),
                spec: make_spec("unserved.b"),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::ResourceExhausted);
        // 2nd job on same interface in guest-1 succeeds.
        runtime
            .submit(SubmitRequest {
                namespace: Some("guest-1".into()),
                spec: make_spec("unserved.a"),
                ..Default::default()
            })
            .await
            .unwrap();
        // 3rd job in guest-1 hits per-namespace pending limit (2).
        let err = runtime
            .submit(SubmitRequest {
                namespace: Some("guest-1".into()),
                spec: make_spec("unserved.a"),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::ResourceExhausted);
        assert!(
            err.message().contains("namespace 'guest-1'"),
            "{}",
            err.message()
        );

        // guest-2 takes the 3rd aggregate guest-* slot.
        runtime
            .submit(SubmitRequest {
                namespace: Some("guest-2".into()),
                spec: make_spec("unserved.a"),
                ..Default::default()
            })
            .await
            .unwrap();
        // guest-3 is blocked by prefix aggregate pending cap (3).
        let err = runtime
            .submit(SubmitRequest {
                namespace: Some("guest-3".into()),
                spec: make_spec("unserved.a"),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::ResourceExhausted);
        assert!(
            err.message().contains("namespace prefix 'guest-'"),
            "{}",
            err.message()
        );

        // Meanwhile `gh-42` still gets its full default quota (5 pending across 4 interfaces).
        for i in 0..5 {
            runtime
                .submit(SubmitRequest {
                    namespace: Some("gh-42".into()),
                    spec: make_spec(&format!("unserved.{}", i % 4)),
                    ..Default::default()
                })
                .await
                .unwrap();
        }

        // Cancelling a guest-1 pending job immediately frees aggregate headroom for guest-3.
        runtime
            .cancel_in("guest-1", &g1_j1.job.job_id, "free-slot".into())
            .await
            .unwrap();
        runtime
            .submit(SubmitRequest {
                namespace: Some("guest-3".into()),
                spec: make_spec("unserved.a"),
                ..Default::default()
            })
            .await
            .unwrap();

        // `guest-vip-1` matches the longer prefix `guest-vip-` (inherits base pending 5,
        // aggregate 6) rather than `guest-`'s tighter 2/3 caps.
        for _ in 0..3 {
            runtime
                .submit(SubmitRequest {
                    namespace: Some("guest-vip-1".into()),
                    spec: make_spec("unserved.vip"),
                    ..Default::default()
                })
                .await
                .unwrap();
        }

        drop(gh_sessions);
        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn worker_registry_retains_offline_enforces_cap_and_persists_across_sqlite_restart() {
        let dir = std::env::temp_dir().join(format!("anyserve-wkreg-{}", new_id()));
        std::fs::create_dir_all(&dir).unwrap();
        let journal_path = dir.join("journal.sqlite");
        let make_cfg = || RuntimeConfig {
            max_offline_workers: 2,
            worker_retention: Duration::from_secs(3600),
            journal: Some(crate::runtime::api::JournalConfig::new(
                journal_path.clone(),
            )),
            ..Default::default()
        };

        let rt1 = Runtime::start(make_cfg()).await.unwrap();
        let make_hello = |worker_id: &str, iface: &str| pb::Hello {
            worker_id: worker_id.into(),
            pool: "edge".into(),
            interfaces: vec![iface.into()],
            max_concurrency: 4,
            ..Default::default()
        };

        // Connect 3 workers and disconnect them sequentially; cap = 2 must evict oldest (wk-1).
        for (wid, iface) in [
            ("wk-1", "iface.old.v1"),
            ("wk-2", "iface.keep.v1"),
            ("wk-3", "iface.keep.v1"),
        ] {
            let s = rt1.open_session(make_hello(wid, iface)).unwrap();
            assert_eq!(
                rt1.list_workers()
                    .iter()
                    .filter(|w| w.worker_id == wid && w.offline_since_ms.is_none())
                    .count(),
                1
            );
            // Cannot forget while online.
            assert_eq!(
                rt1.forget_worker(None, "default", wid)
                    .await
                    .unwrap_err()
                    .kind,
                ErrorKind::Conflict
            );
            rt1.session_closed(&s.session_id, s.connection);
            drop(s);
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        let listed = rt1.list_workers();
        let ids: Vec<&str> = listed.iter().map(|w| w.worker_id.as_str()).collect();
        assert_eq!(
            ids,
            vec!["wk-2", "wk-3"],
            "oldest offline wk-1 should be evicted by max_offline_workers=2"
        );
        assert!(
            listed.iter().all(|w| w.offline_since_ms.is_some()
                && w.offline_reason.as_deref() == Some("disconnected"))
        );
        assert!(rt1.find_worker("default", "wk-2").is_some());
        assert!(rt1.find_worker("default", "wk-1").is_none());

        // Snapshot exposes offline count & interface offline_workers while keeping live total = 0.
        let snap = rt1.snapshot();
        assert_eq!(snap.workers.total, 0);
        assert_eq!(snap.workers.offline, 2);
        let iface_stat = snap
            .stats
            .interfaces
            .get("iface.keep.v1")
            .expect("iface stat");
        assert_eq!(iface_stat.sessions, 0);
        assert_eq!(iface_stat.offline_workers, 2);
        assert!(iface_stat.last_seen_at_ms.is_some());

        // Reconnect wk-2: transitions back to online preserving first_seen_ms.
        let orig_first_seen = rt1.find_worker("default", "wk-2").unwrap().first_seen_ms;
        let s2 = rt1
            .open_session(make_hello("wk-2", "iface.keep.v1"))
            .unwrap();
        let w2_live = rt1.find_worker("default", "wk-2").unwrap();
        assert!(w2_live.connected);
        assert!(w2_live.offline_since_ms.is_none());
        assert_eq!(w2_live.first_seen_ms, orig_first_seen);

        // Shut down while wk-2 is still live and wk-3 is offline -> flush journal, reopen.
        tokio::time::sleep(Duration::from_millis(50)).await;
        rt1.shutdown().await;
        drop(s2);

        let rt2 = Runtime::start(make_cfg()).await.unwrap();
        let recovered = rt2.list_workers();
        let r_ids: Vec<&str> = recovered.iter().map(|w| w.worker_id.as_str()).collect();
        assert_eq!(r_ids, vec!["wk-2", "wk-3"]);
        let r2 = rt2.find_worker("default", "wk-2").unwrap();
        assert!(r2.offline_since_ms.is_some());
        assert_eq!(
            r2.offline_reason.as_deref(),
            Some("control plane restarted")
        );
        let r3 = rt2.find_worker("default", "wk-3").unwrap();
        assert_eq!(r3.offline_reason.as_deref(), Some("disconnected"));

        // Forget wk-3 durably and verify it stays gone across another restart.
        rt2.forget_worker(None, "default", "wk-3").await.unwrap();
        assert_eq!(
            rt2.forget_worker(None, "default", "wk-3")
                .await
                .unwrap_err()
                .kind,
            ErrorKind::NotFound
        );
        rt2.shutdown().await;

        let rt3 = Runtime::start(make_cfg()).await.unwrap();
        let r_ids_after: Vec<String> = rt3
            .list_workers()
            .into_iter()
            .map(|w| w.worker_id)
            .collect();
        assert_eq!(r_ids_after, vec!["wk-2"]);
        rt3.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn ephemeral_succeeded_replay_commits_matching_outputs_and_rejects_mismatch() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let mut session = runtime.open_session(hello("w", "", Vec::new())).unwrap();

        submit_slot_job(&runtime).await;
        let lease1 = next_assign(&mut session).await.lease_id;
        let (link1, _) = runtime
            .open_attempt(&pb::AttemptOpen {
                lease_id: lease1.clone(),
                generation: runtime.generation(),
                resume_after_sequence: 0,
            })
            .await
            .unwrap();
        let out_alpha = || vec![Object::inline(b"alpha".to_vec())];
        let out_beta = || vec![Object::inline(b"beta".to_vec())];

        assert_eq!(
            runtime
                .finish_attempt(&link1, AttemptOutcome::Succeeded, out_alpha())
                .await
                .unwrap(),
            FinishStatus::Committed
        );
        assert_eq!(
            runtime
                .finish_attempt(&link1, AttemptOutcome::Succeeded, out_alpha())
                .await
                .unwrap(),
            FinishStatus::Committed
        );
        let (replay1, _) = runtime
            .open_attempt(&pb::AttemptOpen {
                lease_id: lease1,
                generation: runtime.generation(),
                resume_after_sequence: 0,
            })
            .await
            .unwrap();
        assert!(matches!(replay1, AttemptLink::Replay { .. }));
        assert!(matches!(
            runtime
                .finish_attempt(&replay1, AttemptOutcome::Succeeded, out_beta())
                .await
                .unwrap(),
            FinishStatus::Rejected(_)
        ));
        assert!(matches!(
            runtime
                .finish_attempt(
                    &replay1,
                    AttemptOutcome::Failed(ErrorInfo::new("boom", "failed", false)),
                    Vec::new(),
                )
                .await
                .unwrap(),
            FinishStatus::Rejected(_)
        ));

        submit_slot_job(&runtime).await;
        let lease2 = next_assign(&mut session).await.lease_id;
        let (link2, _) = runtime
            .open_attempt(&pb::AttemptOpen {
                lease_id: lease2,
                generation: runtime.generation(),
                resume_after_sequence: 0,
            })
            .await
            .unwrap();
        assert_eq!(
            runtime
                .finish_attempt(&link2, AttemptOutcome::Succeeded, out_beta())
                .await
                .unwrap(),
            FinishStatus::Committed
        );
        assert!(matches!(
            runtime
                .finish_attempt(&link2, AttemptOutcome::Succeeded, out_alpha())
                .await
                .unwrap(),
            FinishStatus::Rejected(_)
        ));
        assert_eq!(
            runtime
                .finish_attempt(&link2, AttemptOutcome::Succeeded, out_beta())
                .await
                .unwrap(),
            FinishStatus::Committed
        );
    }

    #[tokio::test]
    async fn session_messages_batch_processes_all_messages_and_isolates_errors() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let mut session = runtime.open_session(hello("w", "", Vec::new())).unwrap();
        assert!(matches!(
            next_message(&mut session).await,
            pb::server_message::Msg::Welcome(_)
        ));
        runtime
            .session_message(
                &session.session_id,
                session.connection,
                pb::worker_message::Msg::Credit(pb::Credit { free_slots: 1 }),
            )
            .unwrap();

        let job1 = submit_slot_job(&runtime).await;
        let assign1 = next_assign(&mut session).await;
        assert_eq!(assign1.job_id, job1);

        let job2 = submit_slot_job(&runtime).await;
        assert_eq!(
            runtime.get_job(&job2, false).await.unwrap().state,
            JobState::Queued
        );

        let mut batch = vec![
            pb::worker_message::Msg::AssignReply(pb::AssignReply {
                lease_id: assign1.lease_id.clone(),
                accepted: true,
                reject_reason: String::new(),
            }),
            pb::worker_message::Msg::AssignReply(pb::AssignReply {
                lease_id: "stale-lease".to_string(),
                accepted: true,
                reject_reason: String::new(),
            }),
            pb::worker_message::Msg::Credit(pb::Credit { free_slots: 1 }),
            pb::worker_message::Msg::Heartbeat(pb::Heartbeat {
                load: Some(pb::Load {
                    queued: 3,
                    running: 2,
                    utilization: 0.5,
                    custom: Default::default(),
                }),
            }),
        ];
        let errors =
            runtime.session_messages_batch(&session.session_id, session.connection, &mut batch);
        assert!(batch.is_empty());
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].kind, ErrorKind::StaleLease);

        let assign2 = next_assign(&mut session).await;
        assert_eq!(assign2.job_id, job2);

        let worker = runtime.find_worker("default", "w").unwrap();
        assert_eq!(worker.load.queued, 3);
        assert_eq!(worker.load.running, 2);
        assert_eq!(worker.load.utilization, 0.5);

        let mut bad_then_good = vec![
            pb::worker_message::Msg::Hello(hello("w", "", Vec::new())),
            pb::worker_message::Msg::Credit(pb::Credit { free_slots: 0 }),
        ];
        let errors = runtime.session_messages_batch(
            &session.session_id,
            session.connection,
            &mut bad_then_good,
        );
        assert!(bad_then_good.is_empty());
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].kind, ErrorKind::InvalidArgument);
        assert_eq!(runtime.find_worker("default", "w").unwrap().free_slots, 0);
        check(&runtime);
    }
}
