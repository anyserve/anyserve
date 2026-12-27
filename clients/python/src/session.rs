use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[cfg(feature = "direct")]
use anyserve_client::direct::{DirectCancel, DirectEndpoint};
use anyserve_client::execution::{Attempt, AttemptClient, RpcStream, WorkerSession, v2};
#[cfg(feature = "direct")]
use anyserve_client::execution::{DirectAttempt, DirectAttemptError, DirectStreamAttempt};
use bytes::Bytes;
use pyo3::exceptions::PyValueError;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyString};
use tokio::sync::{mpsc, watch};

#[cfg(feature = "direct")]
use crate::direct::{DirectOption, direct_error_to_py, direct_status_to_py, parse_direct_option};
use crate::execution::{objects_from_py, objects_to_py};
use crate::{
    SharedRuntime, connection_error, error, extract_bytes, lock, metadata_to_py, non_empty_map,
    py_dict, py_set, resolve_env, select_cancel, shared_runtime, status_error,
};

#[cfg(feature = "direct")]
fn direct_attempt_err(err: DirectAttemptError) -> PyErr {
    match err {
        DirectAttemptError::Rpc(s) => status_error(s),
        DirectAttemptError::Direct(d) => direct_error_to_py(d),
    }
}

fn parse_hello(dict: &Bound<'_, PyDict>) -> PyResult<v2::Hello> {
    let mut hello = v2::Hello {
        max_concurrency: 1,
        sdk_version: env!("CARGO_PKG_VERSION").to_owned(),
        ..Default::default()
    };
    for (k, v) in dict.iter() {
        if v.is_none() {
            continue;
        }
        let Ok(key) = k.cast::<PyString>() else {
            continue;
        };
        match key.to_str()? {
            "worker_id" => hello.worker_id = v.extract()?,
            "interfaces" => hello.interfaces = v.extract()?,
            "attributes" => hello.attributes = non_empty_map(&v)?,
            "capacity" => hello.total_capacity = non_empty_map(&v)?,
            "max_concurrency" => hello.max_concurrency = v.extract()?,
            "resume_session_id" => hello.resume_session_id = v.extract()?,
            "held_lease_ids" => hello.held_lease_ids = v.extract()?,
            "metadata" => hello.metadata = non_empty_map(&v)?,
            "pool" => hello.pool = v.extract()?,
            _ => {}
        }
    }
    Ok(hello)
}

#[pyclass(module = "anyserve._native")]
pub struct WorkerConnection {
    runtime: SharedRuntime,
    control: mpsc::Sender<v2::WorkerMessage>,
    messages: Mutex<Option<RpcStream<v2::ServerMessage>>>,
    data: AttemptClient,
    limits: v2::Limits,
    heartbeat_timeout: Duration,
    heartbeat: tokio::task::JoinHandle<()>,
    load: Arc<Mutex<Option<v2::Load>>>,
    #[cfg(feature = "direct")]
    direct: Mutex<Option<Arc<DirectEndpoint>>>,
    #[cfg(feature = "direct")]
    owns_direct: bool,
    #[pyo3(get)]
    session_id: String,
    #[pyo3(get)]
    generation: u64,
    #[pyo3(get)]
    resumed_lease_ids: Vec<String>,
}

#[pymethods]
impl WorkerConnection {
    #[new]
    #[pyo3(signature = (endpoint, hello, token=None, namespace=None, direct=None))]
    fn new(
        py: Python<'_>,
        endpoint: String,
        hello: &Bound<'_, PyDict>,
        token: Option<String>,
        namespace: Option<String>,
        direct: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        #[allow(unused_mut)]
        let mut hello = parse_hello(hello)?;
        let token = resolve_env(token, anyserve_client::TOKEN_ENV);
        let namespace = resolve_env(namespace, anyserve_client::NAMESPACE_ENV);
        #[cfg(feature = "direct")]
        let direct_opt = parse_direct_option(direct)?;
        #[cfg(not(feature = "direct"))]
        crate::direct::ensure_direct_not_requested(direct)?;

        py.detach(move || {
            let runtime = shared_runtime()?;
            #[cfg(feature = "direct")]
            let (direct_ep, owns_direct) = match direct_opt {
                Some(DirectOption::Config(cfg)) => (
                    Some(
                        runtime
                            .block_on(DirectEndpoint::bind(*cfg))
                            .map_err(direct_error_to_py)?,
                    ),
                    true,
                ),
                Some(DirectOption::Endpoint(ep)) => (Some(ep), false),
                None => (None, false),
            };
            #[cfg(feature = "direct")]
            if direct_ep.is_some() {
                DirectEndpoint::apply_worker_attributes(&mut hello);
            }

            let session_result = runtime.block_on(async {
                let mut session = WorkerSession::connect_with_namespace(
                    &endpoint,
                    token.as_deref(),
                    namespace.as_deref(),
                    hello,
                )
                .await
                .map_err(connection_error)?;
                match session.messages.message().await.map_err(status_error)? {
                    Some(v2::ServerMessage {
                        msg: Some(v2::server_message::Msg::Welcome(welcome)),
                    }) => Ok::<_, PyErr>((session, welcome)),
                    _ => Err(error("worker session did not start with Welcome")),
                }
            });
            let (session, welcome) = match session_result {
                Ok(pair) => pair,
                Err(err) => {
                    #[cfg(feature = "direct")]
                    if owns_direct && let Some(ep) = direct_ep {
                        runtime.block_on(ep.close());
                    }
                    return Err(err);
                }
            };
            let limits = welcome
                .limits
                .ok_or_else(|| error("Welcome has no data limits"))?;
            let control = session.control;
            let hb_tx = control.clone();
            let load = Arc::new(Mutex::new(None::<v2::Load>));
            let hb_load = Arc::clone(&load);
            let heartbeat = runtime.spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_millis(u64::from(
                    welcome.heartbeat_interval_ms.max(1),
                )));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    interval.tick().await;
                    let load = hb_load.lock().ok().and_then(|g| g.clone());
                    let msg = v2::WorkerMessage {
                        msg: Some(v2::worker_message::Msg::Heartbeat(v2::Heartbeat { load })),
                    };
                    if hb_tx.send(msg).await.is_err() {
                        return;
                    }
                }
            });
            Ok(Self {
                runtime,
                control,
                messages: Mutex::new(Some(session.messages)),
                data: session.data,
                limits,
                heartbeat_timeout: Duration::from_millis(u64::from(welcome.heartbeat_timeout_ms)),
                heartbeat,
                load,
                #[cfg(feature = "direct")]
                direct: Mutex::new(direct_ep),
                #[cfg(feature = "direct")]
                owns_direct,
                session_id: welcome.session_id,
                generation: welcome.generation,
                resumed_lease_ids: welcome.resumed_lease_ids,
            })
        })
    }

    #[getter]
    fn direct_endpoint_id(&self) -> Option<String> {
        #[cfg(feature = "direct")]
        {
            self.direct
                .lock()
                .ok()
                .and_then(|g| g.as_ref().map(|ep| ep.id().to_string()))
        }
        #[cfg(not(feature = "direct"))]
        None
    }

    fn direct_status(&self, py: Python<'_>) -> PyResult<Option<Py<PyDict>>> {
        #[cfg(feature = "direct")]
        {
            let Some(ep) = lock(&self.direct, "worker direct")?.clone() else {
                return Ok(None);
            };
            let info = py.detach(|| ep.status());
            direct_status_to_py(py, info).map(Some)
        }
        #[cfg(not(feature = "direct"))]
        {
            let _ = py;
            Ok(None)
        }
    }

    #[pyo3(signature = (timeout_secs=1.0))]
    fn receive(&self, py: Python<'_>, timeout_secs: f64) -> PyResult<Option<Py<PyDict>>> {
        if !timeout_secs.is_finite() || timeout_secs <= 0.0 {
            return Err(error("timeout_secs must be finite and positive"));
        }
        let message = py.detach(|| {
            let mut guard = lock(&self.messages, "worker messages")?;
            let messages = guard
                .as_mut()
                .ok_or_else(|| error("worker session is closed"))?;
            self.runtime.block_on(async {
                match tokio::time::timeout(
                    Duration::from_secs_f64(timeout_secs),
                    messages.message(),
                )
                .await
                {
                    Err(_) => Ok(None),
                    Ok(Ok(Some(m))) => Ok(m.msg),
                    Ok(Ok(None)) => Err(error("worker session closed")),
                    Ok(Err(s)) => Err(status_error(s)),
                }
            })
        })?;
        let Some(message) = message else {
            return Ok(None);
        };
        let dict = PyDict::new(py);
        match message {
            v2::server_message::Msg::Assign(inner) => {
                let (cancelled, _) = watch::channel(false);
                #[cfg(feature = "direct")]
                let direct = lock(&self.direct, "worker direct")?.clone();
                py_set!(
                    dict, py,
                    "type" => intern!(py, "assignment"),
                    "lease_id" => &inner.lease_id,
                    "job_id" => &inner.job_id,
                    "assignment" => Assignment {
                        runtime: Arc::clone(&self.runtime),
                        inner,
                        data: self.data.clone(),
                        limits: self.limits,
                        heartbeat_timeout: self.heartbeat_timeout,
                        cancelled,
                        #[cfg(feature = "direct")]
                        direct,
                        #[cfg(feature = "direct")]
                        direct_cancel: DirectCancel::new(),
                    },
                );
            }
            v2::server_message::Msg::Cancel(c) => {
                py_set!(dict, py, "type" => intern!(py, "cancel"), "lease_id" => c.lease_id, "reason" => c.reason);
            }
            v2::server_message::Msg::Fence(f) => {
                py_set!(dict, py, "type" => intern!(py, "fence"), "lease_id" => f.lease_id, "reason" => f.reason);
            }
            v2::server_message::Msg::Drain(_) => {
                py_set!(dict, py, "type" => intern!(py, "drain"));
            }
            v2::server_message::Msg::Welcome(_) => return Err(error("duplicate Welcome")),
        }
        Ok(Some(dict.unbind()))
    }

    fn credit(&self, py: Python<'_>, free_slots: u32) -> PyResult<()> {
        self.send(
            py,
            v2::worker_message::Msg::Credit(v2::Credit { free_slots }),
        )
    }

    #[pyo3(signature = (lease_id, accepted=true, reason=String::new()))]
    fn accept(
        &self,
        py: Python<'_>,
        lease_id: String,
        accepted: bool,
        reason: String,
    ) -> PyResult<()> {
        self.send(
            py,
            v2::worker_message::Msg::AssignReply(v2::AssignReply {
                lease_id,
                accepted,
                reject_reason: reason,
            }),
        )
    }

    fn cancel_ack(&self, py: Python<'_>, lease_id: String) -> PyResult<()> {
        self.send(
            py,
            v2::worker_message::Msg::CancelAck(v2::CancelAck { lease_id }),
        )
    }

    #[pyo3(signature = (preempting=false))]
    fn drain(&self, py: Python<'_>, preempting: bool) -> PyResult<()> {
        self.send(
            py,
            v2::worker_message::Msg::Draining(v2::Draining { preempting }),
        )
    }

    #[pyo3(signature = (queued=0, running=0, utilization=0.0, custom=None))]
    fn update_load(
        &self,
        queued: u32,
        running: u32,
        utilization: f64,
        custom: Option<HashMap<String, f64>>,
    ) -> PyResult<()> {
        if !utilization.is_finite() {
            return Err(PyValueError::new_err("utilization must be finite"));
        }
        let custom = custom.unwrap_or_default();
        if let Some((k, _)) = custom.iter().find(|(_, v)| !v.is_finite()) {
            return Err(PyValueError::new_err(format!(
                "load custom metric '{k}' must be finite"
            )));
        }
        *lock(&self.load, "worker load")? = Some(v2::Load {
            queued,
            running,
            utilization: utilization.clamp(0.0, 1.0),
            custom,
        });
        Ok(())
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.heartbeat.abort();
        py.detach(|| {
            *lock(&self.messages, "worker messages")? = None;
            #[cfg(feature = "direct")]
            if self.owns_direct
                && let Some(ep) = lock(&self.direct, "worker direct")?.take()
            {
                self.runtime.block_on(ep.close());
            }
            Ok(())
        })
    }
}

impl WorkerConnection {
    fn send(&self, py: Python<'_>, msg: v2::worker_message::Msg) -> PyResult<()> {
        py.detach(|| {
            self.runtime
                .block_on(self.control.send(v2::WorkerMessage { msg: Some(msg) }))
                .map_err(error)
        })
    }
}

impl Drop for WorkerConnection {
    fn drop(&mut self) {
        self.heartbeat.abort();
    }
}

#[pyclass(module = "anyserve._native")]
pub struct Assignment {
    runtime: SharedRuntime,
    inner: v2::Assign,
    data: AttemptClient,
    limits: v2::Limits,
    heartbeat_timeout: Duration,
    cancelled: watch::Sender<bool>,
    #[cfg(feature = "direct")]
    direct: Option<Arc<DirectEndpoint>>,
    #[cfg(feature = "direct")]
    direct_cancel: DirectCancel,
}

#[pymethods]
impl Assignment {
    #[getter]
    fn job_id(&self) -> &str {
        &self.inner.job_id
    }
    #[getter]
    fn lease_id(&self) -> &str {
        &self.inner.lease_id
    }
    #[getter]
    fn attempt_id(&self) -> &str {
        &self.inner.attempt_id
    }
    #[getter]
    fn interface(&self) -> &str {
        &self.inner.interface
    }
    #[getter]
    fn cancelled(&self) -> bool {
        *self.cancelled.borrow()
    }
    #[getter]
    fn reserved_capacity(&self) -> HashMap<String, i64> {
        self.inner.reserved_capacity.clone()
    }
    fn cancel(&self) {
        self.cancelled.send_replace(true);
        #[cfg(feature = "direct")]
        self.direct_cancel.cancel();
    }
    fn open(&self, py: Python<'_>) -> PyResult<WorkerAttempt> {
        self.open_mode(py, true)
    }
    fn open_stream(&self, py: Python<'_>) -> PyResult<WorkerAttempt> {
        self.open_mode(py, false)
    }
}

impl Assignment {
    fn open_mode(&self, py: Python<'_>, buffered: bool) -> PyResult<WorkerAttempt> {
        let mut data = self.data.clone();
        let mut cancelled = self.cancelled.subscribe();
        #[cfg(feature = "direct")]
        let direct = self.direct.clone();
        #[cfg(feature = "direct")]
        let direct_cancel = self.direct_cancel.clone();

        let (attempt_inner, terminal_replay) = py.detach(|| {
            self.runtime
                .block_on(select_cancel(&mut cancelled, "attempt cancelled", async {
                    #[cfg(feature = "direct")]
                    if let Some(ep) = direct {
                        macro_rules! open_direct {
                            ($f:ident, $var:ident) => {{
                                let a = Attempt::$f(
                                    &mut data,
                                    &self.inner,
                                    &self.limits,
                                    self.heartbeat_timeout,
                                    ep,
                                    &direct_cancel,
                                )
                                .await
                                .map_err(direct_attempt_err)?;
                                let r = a.terminal_replay();
                                Ok((AttemptInner::$var(a), r))
                            }};
                        }
                        return if buffered {
                            open_direct!(open_with_direct, Direct)
                        } else {
                            open_direct!(open_stream_with_direct, DirectStream)
                        };
                    }
                    let a = if buffered {
                        Attempt::open(&mut data, &self.inner, &self.limits, self.heartbeat_timeout)
                            .await
                    } else {
                        Attempt::open_stream(
                            &mut data,
                            &self.inner,
                            &self.limits,
                            self.heartbeat_timeout,
                        )
                        .await
                    }
                    .map_err(status_error)?;
                    let replay = a.terminal_replay;
                    Ok((AttemptInner::Plain(a), replay))
                }))
        })?;
        Ok(WorkerAttempt {
            terminal_replay,
            runtime: Arc::clone(&self.runtime),
            inner: Mutex::new((attempt_inner, cancelled)),
            assignment: self.inner.clone(),
            data: self.data.clone(),
            limits: self.limits,
            cancelled: self.cancelled.clone(),
        })
    }
}

enum AttemptInner {
    Plain(Attempt),
    #[cfg(feature = "direct")]
    Direct(DirectAttempt),
    #[cfg(feature = "direct")]
    DirectStream(DirectStreamAttempt),
}

macro_rules! dispatch_attempt {
    ($self:expr, $a:ident => $body:expr) => {
        match $self {
            AttemptInner::Plain($a) => $body,
            #[cfg(feature = "direct")]
            AttemptInner::Direct($a) => $body,
            #[cfg(feature = "direct")]
            AttemptInner::DirectStream($a) => $body,
        }
    };
}

enum FinishArg {
    Succeeded(Vec<v2::Object>),
    Failed(v2::ErrorInfo),
}

impl AttemptInner {
    fn inputs(&self) -> &[v2::Object] {
        match self {
            Self::Plain(a) => &a.inputs,
            #[cfg(feature = "direct")]
            Self::Direct(a) => a.inputs(),
            #[cfg(feature = "direct")]
            Self::DirectStream(a) => a.inputs(),
        }
    }

    fn params(&self) -> &Bytes {
        match self {
            Self::Plain(a) => &a.params,
            #[cfg(feature = "direct")]
            Self::Direct(a) => a.params(),
            #[cfg(feature = "direct")]
            Self::DirectStream(a) => a.params(),
        }
    }

    fn is_p2p(&self) -> bool {
        match self {
            Self::Plain(_) => false,
            #[cfg(feature = "direct")]
            Self::Direct(a) => a.direct_path().is_some() || a.client_supports_direct(),
            #[cfg(feature = "direct")]
            Self::DirectStream(a) => a.is_p2p(),
        }
    }

    fn direct_path(&self) -> Option<&'static str> {
        match self {
            Self::Plain(_) => None,
            #[cfg(feature = "direct")]
            Self::Direct(a) => a.direct_path().map(|p| p.as_str()),
            #[cfg(feature = "direct")]
            Self::DirectStream(a) => a.direct_path().map(|p| p.as_str()),
        }
    }

    fn p2p_bytes_in(&self) -> u64 {
        match self {
            Self::Plain(_) => 0,
            #[cfg(feature = "direct")]
            Self::Direct(a) => a
                .input_reports()
                .iter()
                .fold(0u64, |acc, r| acc.saturating_add(r.bytes)),
            #[cfg(feature = "direct")]
            Self::DirectStream(a) => a.p2p_bytes_in(),
        }
    }

    fn p2p_bytes_out(&self) -> u64 {
        match self {
            Self::Plain(_) => 0,
            #[cfg(feature = "direct")]
            Self::Direct(_) => 0,
            #[cfg(feature = "direct")]
            Self::DirectStream(a) => a.p2p_bytes_out(),
        }
    }

    async fn finish(
        &mut self,
        data: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        outcome: FinishArg,
    ) -> PyResult<()> {
        #[cfg(feature = "direct")]
        macro_rules! commit_direct {
            ($a:expr, $out:expr) => {
                match $out {
                    FinishArg::Succeeded(outputs) => $a
                        .commit_succeeded_objects(data, assignment, limits, outputs)
                        .await
                        .map_err(direct_attempt_err),
                    FinishArg::Failed(info) => $a
                        .commit_failed(data, assignment, limits, info)
                        .await
                        .map_err(status_error),
                }
            };
        }
        match self {
            Self::Plain(a) => match outcome {
                FinishArg::Succeeded(outputs) => a
                    .commit(
                        data,
                        assignment,
                        limits,
                        &outputs,
                        v2::finish::Outcome::Succeeded(v2::Succeeded {}),
                    )
                    .await
                    .map_err(status_error),
                FinishArg::Failed(info) => a
                    .commit(
                        data,
                        assignment,
                        limits,
                        &[],
                        v2::finish::Outcome::Failed(info),
                    )
                    .await
                    .map_err(status_error),
            },
            #[cfg(feature = "direct")]
            Self::Direct(a) => commit_direct!(a, outcome),
            #[cfg(feature = "direct")]
            Self::DirectStream(a) => commit_direct!(a, outcome),
        }
    }
}

#[pyclass(module = "anyserve._native")]
pub struct WorkerAttempt {
    #[pyo3(get)]
    terminal_replay: bool,
    runtime: SharedRuntime,
    inner: Mutex<(AttemptInner, watch::Receiver<bool>)>,
    assignment: v2::Assign,
    data: AttemptClient,
    limits: v2::Limits,
    cancelled: watch::Sender<bool>,
}

impl WorkerAttempt {
    fn read_inner<T>(&self, f: impl FnOnce(&AttemptInner) -> T) -> PyResult<T> {
        Ok(f(&lock(&self.inner, "worker attempt")?.0))
    }

    fn read_inner_py<T: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&AttemptInner) -> T + Send,
    ) -> PyResult<T> {
        if let Ok(guard) = self.inner.try_lock() {
            return Ok(f(&guard.0));
        }
        py.detach(|| self.read_inner(f))
    }

    fn finish(
        &self,
        py: Python<'_>,
        outcome: FinishArg,
        handler_duration_ms: Option<u64>,
    ) -> PyResult<()> {
        if *self.cancelled.borrow() {
            return Err(error("attempt cancelled"));
        }
        let mut data = self.data.clone();
        py.detach(|| {
            let mut guard = lock(&self.inner, "worker attempt")?;
            let (attempt, cancelled) = &mut *guard;
            if let Some(ms) = handler_duration_ms {
                dispatch_attempt!(attempt, a => a.set_handler_duration_ms(ms));
            }
            self.runtime.block_on(select_cancel(
                cancelled,
                "attempt cancelled",
                attempt.finish(&mut data, &self.assignment, &self.limits, outcome),
            ))
        })
    }
}

#[pymethods]
impl WorkerAttempt {
    #[getter]
    fn job_id(&self) -> &str {
        &self.assignment.job_id
    }
    #[getter]
    fn attempt_id(&self) -> &str {
        &self.assignment.attempt_id
    }
    #[getter]
    fn lease_id(&self) -> &str {
        &self.assignment.lease_id
    }
    #[getter]
    fn metadata(&self) -> HashMap<String, String> {
        self.assignment.metadata.clone()
    }
    #[getter]
    fn cancelled(&self) -> bool {
        *self.cancelled.borrow()
    }
    #[getter]
    fn is_p2p(&self, py: Python<'_>) -> PyResult<bool> {
        self.read_inner_py(py, AttemptInner::is_p2p)
    }
    #[getter]
    fn direct_path(&self, py: Python<'_>) -> PyResult<Option<&'static str>> {
        self.read_inner_py(py, AttemptInner::direct_path)
    }
    #[getter]
    fn p2p_bytes_in(&self, py: Python<'_>) -> PyResult<u64> {
        self.read_inner_py(py, AttemptInner::p2p_bytes_in)
    }
    #[getter]
    fn p2p_bytes_out(&self, py: Python<'_>) -> PyResult<u64> {
        self.read_inner_py(py, AttemptInner::p2p_bytes_out)
    }
    #[getter]
    fn inputs(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        if let Ok(guard) = self.inner.try_lock() {
            return objects_to_py(py, guard.0.inputs());
        }
        let inputs = py.detach(|| self.read_inner(|a| a.inputs().to_vec()))?;
        objects_to_py(py, &inputs)
    }
    #[getter]
    fn params(&self, py: Python<'_>) -> PyResult<Py<PyBytes>> {
        if let Ok(guard) = self.inner.try_lock() {
            return Ok(PyBytes::new(py, guard.0.params()).unbind());
        }
        let bytes = py.detach(|| self.read_inner(|a| a.params().clone()))?;
        Ok(PyBytes::new(py, &bytes).unbind())
    }

    fn input_chunk(&self, py: Python<'_>) -> PyResult<Option<Py<PyDict>>> {
        if *self.cancelled.borrow() {
            return Err(error("attempt cancelled"));
        }
        let input = py.detach(|| {
            let mut guard = lock(&self.inner, "worker attempt")?;
            let (attempt, cancelled) = &mut *guard;
            self.runtime
                .block_on(select_cancel(cancelled, "attempt cancelled", async {
                    match attempt {
                        AttemptInner::Plain(a) => a.input_chunk().await,
                        #[cfg(feature = "direct")]
                        AttemptInner::Direct(_) => Ok(None),
                        #[cfg(feature = "direct")]
                        AttemptInner::DirectStream(a) => a.input_chunk().await,
                    }
                    .map_err(status_error)
                }))
        })?;
        input
            .map(|i| {
                py_dict!(
                    py,
                    "data" => PyBytes::new(py, &i.data),
                    "object_index" => i.object_index,
                    "uri" => i.uri,
                    "metadata" => metadata_to_py(py, &i.metadata)?,
                    "parameter_chunk" => i.parameter_chunk,
                    "object_end" => i.object_end,
                )
            })
            .transpose()
    }

    #[pyo3(signature = (data, metadata=None, progress=false))]
    fn frame(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        metadata: Option<HashMap<String, String>>,
        progress: bool,
    ) -> PyResult<()> {
        if *self.cancelled.borrow() {
            return Err(error("attempt cancelled"));
        }
        let data = extract_bytes(data.as_borrowed())?;
        let meta = metadata.unwrap_or_default();
        py.detach(|| {
            let mut guard = lock(&self.inner, "worker attempt")?;
            let (attempt, cancelled) = &mut *guard;
            self.runtime
                .block_on(select_cancel(cancelled, "attempt cancelled", async {
                    dispatch_attempt!(attempt, a => a.frame(data, meta, progress).await)
                        .map_err(status_error)
                }))
        })
    }

    #[pyo3(signature = (outputs=None, handler_duration_ms=None))]
    fn complete(
        &self,
        py: Python<'_>,
        outputs: Option<&Bound<'_, PyAny>>,
        handler_duration_ms: Option<u64>,
    ) -> PyResult<()> {
        let outputs = outputs
            .map(objects_from_py)
            .transpose()?
            .unwrap_or_default();
        self.finish(py, FinishArg::Succeeded(outputs), handler_duration_ms)
    }

    #[pyo3(signature = (message, retryable=false, code=None, handler_duration_ms=None))]
    fn fail(
        &self,
        py: Python<'_>,
        message: String,
        retryable: bool,
        code: Option<String>,
        handler_duration_ms: Option<u64>,
    ) -> PyResult<()> {
        let code = code
            .filter(|c| !c.trim().is_empty())
            .unwrap_or_else(|| "worker_failed".to_owned());
        self.finish(
            py,
            FinishArg::Failed(v2::ErrorInfo {
                code,
                message,
                retryable,
            }),
            handler_duration_ms,
        )
    }
}
