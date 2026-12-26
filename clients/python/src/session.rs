use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[cfg(feature = "direct")]
use anyserve_client::direct::{DirectCancel, DirectEndpoint};
use anyserve_client::execution::{Attempt, AttemptClient, RpcStream, WorkerSession, v2};
#[cfg(feature = "direct")]
use anyserve_client::execution::{DirectAttempt, DirectAttemptError, DirectStreamAttempt};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};
use tokio::sync::{mpsc, watch};

#[cfg(feature = "direct")]
use crate::direct::{DirectOption, direct_error_to_py, direct_status_to_py, parse_direct_option};
use crate::execution::{error, field, objects_from_py, objects_to_py};
use crate::{
    SharedRuntime, connection_error, extract_bytes, metadata_to_py, shared_runtime, status_error,
};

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
        let mut hello = v2::Hello {
            worker_id: field!(hello, "worker_id", String, String::new()),
            interfaces: field!(hello, "interfaces", Vec<String>, Vec::new()),
            attributes: field!(hello, "attributes", HashMap<String, String>, HashMap::new()),
            total_capacity: field!(hello, "capacity", HashMap<String, i64>, HashMap::new()),
            max_concurrency: field!(hello, "max_concurrency", u32, 1),
            resume_session_id: field!(hello, "resume_session_id", String, String::new()),
            held_lease_ids: field!(hello, "held_lease_ids", Vec<String>, Vec::new()),
            sdk_version: env!("CARGO_PKG_VERSION").to_owned(),
            metadata: field!(hello, "metadata", HashMap<String, String>, HashMap::new()),
            pool: field!(hello, "pool", String, String::new()),
        };
        let token = token.or_else(|| std::env::var(anyserve_client::TOKEN_ENV).ok());
        let namespace = namespace.or_else(|| std::env::var(anyserve_client::NAMESPACE_ENV).ok());
        #[cfg(feature = "direct")]
        let direct_opt = parse_direct_option(direct)?;
        #[cfg(not(feature = "direct"))]
        {
            crate::direct::ensure_direct_not_requested(direct)?;
        }

        py.detach(move || {
            let runtime = shared_runtime().map_err(error)?;
            #[cfg(feature = "direct")]
            let (direct_ep, owns_direct) = match direct_opt {
                Some(DirectOption::Config(cfg)) => {
                    let ep = runtime
                        .block_on(DirectEndpoint::bind(*cfg))
                        .map_err(direct_error_to_py)?;
                    (Some(ep), true)
                }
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
                let welcome = match session.messages.message().await.map_err(status_error)? {
                    Some(v2::ServerMessage {
                        msg: Some(v2::server_message::Msg::Welcome(welcome)),
                    }) => welcome,
                    _ => return Err(error("worker session did not start with Welcome")),
                };
                Ok::<_, PyErr>((session, welcome))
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
            let heartbeats = control.clone();
            let load = Arc::new(Mutex::new(None::<v2::Load>));
            let hb_load = Arc::clone(&load);
            let heartbeat = runtime.spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_millis(u64::from(
                    welcome.heartbeat_interval_ms.max(1),
                )));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    interval.tick().await;
                    let current_load = hb_load.lock().ok().and_then(|guard| guard.clone());
                    if heartbeats
                        .send(v2::WorkerMessage {
                            msg: Some(v2::worker_message::Msg::Heartbeat(v2::Heartbeat {
                                load: current_load,
                            })),
                        })
                        .await
                        .is_err()
                    {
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
        {
            None
        }
    }

    fn direct_status(&self, py: Python<'_>) -> PyResult<Option<Py<PyDict>>> {
        #[cfg(feature = "direct")]
        {
            let ep = self
                .direct
                .lock()
                .map_err(|_| error("worker direct lock poisoned"))?
                .clone();
            let Some(ep) = ep else {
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
            let mut messages = self
                .messages
                .lock()
                .map_err(|_| error("worker messages lock poisoned"))?;
            let Some(messages) = messages.as_mut() else {
                return Err(error("worker session is closed"));
            };
            self.runtime.block_on(async {
                match tokio::time::timeout(
                    Duration::from_secs_f64(timeout_secs),
                    messages.message(),
                )
                .await
                {
                    Err(_) => Ok(None),
                    Ok(Ok(Some(message))) => Ok(message.msg),
                    Ok(Ok(None)) => Err(error("worker session closed")),
                    Ok(Err(status)) => Err(status_error(status)),
                }
            })
        })?;
        let Some(message) = message else {
            return Ok(None);
        };
        let dict = PyDict::new(py);
        let kind_key = intern!(py, "type");
        match message {
            v2::server_message::Msg::Assign(inner) => {
                dict.set_item(kind_key, intern!(py, "assignment"))?;
                dict.set_item(intern!(py, "lease_id"), &inner.lease_id)?;
                dict.set_item(intern!(py, "job_id"), &inner.job_id)?;
                let (cancelled, _) = watch::channel(false);
                #[cfg(feature = "direct")]
                let direct = self
                    .direct
                    .lock()
                    .map_err(|_| error("worker direct lock poisoned"))?
                    .clone();
                dict.set_item(
                    intern!(py, "assignment"),
                    Assignment {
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
                )?;
            }
            v2::server_message::Msg::Cancel(cancel) => {
                dict.set_item(kind_key, intern!(py, "cancel"))?;
                dict.set_item(intern!(py, "lease_id"), cancel.lease_id)?;
                dict.set_item(intern!(py, "reason"), cancel.reason)?;
            }
            v2::server_message::Msg::Fence(fence) => {
                dict.set_item(kind_key, intern!(py, "fence"))?;
                dict.set_item(intern!(py, "lease_id"), fence.lease_id)?;
                dict.set_item(intern!(py, "reason"), fence.reason)?;
            }
            v2::server_message::Msg::Drain(_) => {
                dict.set_item(kind_key, intern!(py, "drain"))?;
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
            return Err(pyo3::exceptions::PyValueError::new_err(
                "utilization must be finite",
            ));
        }
        let custom = custom.unwrap_or_default();
        for (k, v) in &custom {
            if !v.is_finite() {
                return Err(pyo3::exceptions::PyValueError::new_err(format!(
                    "load custom metric '{k}' must be finite"
                )));
            }
        }
        let mut guard = self
            .load
            .lock()
            .map_err(|_| error("worker load lock poisoned"))?;
        *guard = Some(v2::Load {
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
            *self
                .messages
                .lock()
                .map_err(|_| error("worker messages lock poisoned"))? = None;
            #[cfg(feature = "direct")]
            if self.owns_direct
                && let Some(ep) = self
                    .direct
                    .lock()
                    .map_err(|_| error("worker direct lock poisoned"))?
                    .take()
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
            self.runtime.block_on(async {
                #[cfg(feature = "direct")]
                if let Some(ep) = direct {
                    return tokio::select! {
                        biased;
                        res = async {
                            if buffered {
                                Attempt::open_with_direct(
                                    &mut data,
                                    &self.inner,
                                    &self.limits,
                                    self.heartbeat_timeout,
                                    ep,
                                    &direct_cancel,
                                )
                                .await
                                .map(|a| {
                                    let replay = a.terminal_replay();
                                    (AttemptInner::Direct(a), replay)
                                })
                            } else {
                                Attempt::open_stream_with_direct(
                                    &mut data,
                                    &self.inner,
                                    &self.limits,
                                    self.heartbeat_timeout,
                                    ep,
                                    &direct_cancel,
                                )
                                .await
                                .map(|a| {
                                    let replay = a.terminal_replay();
                                    (AttemptInner::DirectStream(a), replay)
                                })
                            }
                        } => match res {
                            Ok(pair) => Ok(pair),
                            Err(DirectAttemptError::Rpc(status)) => Err(status_error(status)),
                            Err(DirectAttemptError::Direct(err)) => Err(direct_error_to_py(err)),
                        },
                        _ = wait_for_cancel(&mut cancelled) => Err(error("attempt cancelled")),
                    };
                }
                tokio::select! {
                    attempt = async {
                        if buffered { Attempt::open(&mut data, &self.inner, &self.limits, self.heartbeat_timeout).await }
                        else { Attempt::open_stream(&mut data, &self.inner, &self.limits, self.heartbeat_timeout).await }
                    } => attempt.map_err(status_error).map(|a| {
                        let replay = a.terminal_replay;
                        (AttemptInner::Plain(a), replay)
                    }),
                    _ = wait_for_cancel(&mut cancelled) => Err(error("attempt cancelled")),
                }
            })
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

    fn params(&self) -> &bytes::Bytes {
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
                .map(|r| r.bytes)
                .fold(0u64, u64::saturating_add),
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

    fn set_handler_duration_ms(&mut self, ms: u64) {
        match self {
            Self::Plain(a) => a.set_handler_duration_ms(ms),
            #[cfg(feature = "direct")]
            Self::Direct(a) => a.set_handler_duration_ms(ms),
            #[cfg(feature = "direct")]
            Self::DirectStream(a) => a.set_handler_duration_ms(ms),
        }
    }

    #[allow(clippy::result_large_err)]
    async fn input_chunk(&mut self) -> Result<Option<v2::InputData>, tonic::Status> {
        match self {
            Self::Plain(a) => a.input_chunk().await,
            #[cfg(feature = "direct")]
            Self::Direct(_) => Ok(None),
            #[cfg(feature = "direct")]
            Self::DirectStream(a) => a.input_chunk().await,
        }
    }

    #[allow(clippy::result_large_err)]
    async fn frame(
        &mut self,
        data: bytes::Bytes,
        metadata: HashMap<String, String>,
        progress: bool,
    ) -> Result<(), tonic::Status> {
        match self {
            Self::Plain(a) => a.frame(data, metadata, progress).await,
            #[cfg(feature = "direct")]
            Self::Direct(a) => a.frame(data, metadata, progress).await,
            #[cfg(feature = "direct")]
            Self::DirectStream(a) => a.frame(data, metadata, progress).await,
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
    fn is_p2p(&self) -> PyResult<bool> {
        Ok(self
            .inner
            .lock()
            .map_err(|_| error("worker attempt lock poisoned"))?
            .0
            .is_p2p())
    }
    #[getter]
    fn direct_path(&self) -> PyResult<Option<&'static str>> {
        Ok(self
            .inner
            .lock()
            .map_err(|_| error("worker attempt lock poisoned"))?
            .0
            .direct_path())
    }
    #[getter]
    fn p2p_bytes_in(&self) -> PyResult<u64> {
        Ok(self
            .inner
            .lock()
            .map_err(|_| error("worker attempt lock poisoned"))?
            .0
            .p2p_bytes_in())
    }
    #[getter]
    fn p2p_bytes_out(&self) -> PyResult<u64> {
        Ok(self
            .inner
            .lock()
            .map_err(|_| error("worker attempt lock poisoned"))?
            .0
            .p2p_bytes_out())
    }
    #[getter]
    fn inputs(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyList>> {
        let inputs = py.detach(|| {
            Ok::<_, PyErr>(
                self.inner
                    .lock()
                    .map_err(|_| error("worker attempt lock poisoned"))?
                    .0
                    .inputs()
                    .to_vec(),
            )
        })?;
        objects_to_py(py, &inputs)
    }
    #[getter]
    fn params(&self, py: Python<'_>) -> PyResult<Py<PyBytes>> {
        let bytes = py.detach(|| {
            Ok::<_, PyErr>(
                self.inner
                    .lock()
                    .map_err(|_| error("worker attempt lock poisoned"))?
                    .0
                    .params()
                    .clone(),
            )
        })?;
        Ok(PyBytes::new(py, &bytes).unbind())
    }
    fn input_chunk(&self, py: Python<'_>) -> PyResult<Option<Py<PyDict>>> {
        if *self.cancelled.borrow() {
            return Err(error("attempt cancelled"));
        }
        let input = py.detach(|| {
            let mut inner = self
                .inner
                .lock()
                .map_err(|_| error("worker attempt lock poisoned"))?;
            let (attempt, cancelled) = &mut *inner;
            self.runtime.block_on(async {
                tokio::select! {
                    biased;
                    input = attempt.input_chunk() => input.map_err(status_error),
                    _ = wait_for_cancel(cancelled) => Err(error("attempt cancelled")),
                }
            })
        })?;
        input
            .map(|input| {
                let dict = PyDict::new(py);
                dict.set_item(intern!(py, "data"), PyBytes::new(py, &input.data))?;
                dict.set_item(intern!(py, "object_index"), input.object_index)?;
                dict.set_item(intern!(py, "uri"), input.uri)?;
                dict.set_item(
                    intern!(py, "metadata"),
                    metadata_to_py(py, &input.metadata)?,
                )?;
                dict.set_item(intern!(py, "parameter_chunk"), input.parameter_chunk)?;
                dict.set_item(intern!(py, "object_end"), input.object_end)?;
                Ok(dict.unbind())
            })
            .transpose()
    }
    #[getter]
    fn cancelled(&self) -> bool {
        *self.cancelled.borrow()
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
        py.detach(|| {
            let mut inner = self
                .inner
                .lock()
                .map_err(|_| error("worker attempt lock poisoned"))?;
            let (attempt, cancelled) = &mut *inner;
            self.runtime.block_on(async {
                tokio::select! {
                    biased;
                    sent = attempt.frame(data.into(), metadata.unwrap_or_default(), progress) => sent.map_err(status_error),
                    _ = wait_for_cancel(cancelled) => Err(error("attempt cancelled")),
                }
            })
        })
    }
    #[pyo3(signature = (outputs=None, handler_duration_ms=None))]
    fn complete(
        &self,
        py: Python<'_>,
        outputs: Option<&Bound<'_, PyAny>>,
        handler_duration_ms: Option<u64>,
    ) -> PyResult<()> {
        let outputs = match outputs {
            Some(items) => objects_from_py(items)?,
            None => Vec::new(),
        };
        self.finish_succeeded(py, outputs, handler_duration_ms)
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
        self.finish_failed(
            py,
            v2::ErrorInfo {
                code,
                message,
                retryable,
            },
            handler_duration_ms,
        )
    }
}
impl WorkerAttempt {
    fn finish_succeeded(
        &self,
        py: Python<'_>,
        outputs: Vec<v2::Object>,
        handler_duration_ms: Option<u64>,
    ) -> PyResult<()> {
        if *self.cancelled.borrow() {
            return Err(error("attempt cancelled"));
        }
        let mut data = self.data.clone();
        py.detach(|| {
            let mut inner = self
                .inner
                .lock()
                .map_err(|_| error("worker attempt lock poisoned"))?;
            let (attempt, cancelled) = &mut *inner;
            if let Some(ms) = handler_duration_ms {
                attempt.set_handler_duration_ms(ms);
            }
            self.runtime.block_on(async {
                tokio::select! {
                    biased;
                    result = async {
                        match attempt {
                            AttemptInner::Plain(a) => a
                                .commit(
                                    &mut data,
                                    &self.assignment,
                                    &self.limits,
                                    &outputs,
                                    v2::finish::Outcome::Succeeded(v2::Succeeded {}),
                                )
                                .await
                                .map_err(status_error),
                            #[cfg(feature = "direct")]
                            AttemptInner::Direct(a) => a
                                .commit_succeeded_objects(
                                    &mut data,
                                    &self.assignment,
                                    &self.limits,
                                    outputs,
                                )
                                .await
                                .map_err(|e| match e {
                                    DirectAttemptError::Rpc(s) => status_error(s),
                                    DirectAttemptError::Direct(d) => direct_error_to_py(d),
                                }),
                            #[cfg(feature = "direct")]
                            AttemptInner::DirectStream(a) => a
                                .commit_succeeded_objects(
                                    &mut data,
                                    &self.assignment,
                                    &self.limits,
                                    outputs,
                                )
                                .await
                                .map_err(|e| match e {
                                    DirectAttemptError::Rpc(s) => status_error(s),
                                    DirectAttemptError::Direct(d) => direct_error_to_py(d),
                                }),
                        }
                    } => result,
                    _ = wait_for_cancel(cancelled) => Err(error("attempt cancelled")),
                }
            })
        })
    }

    fn finish_failed(
        &self,
        py: Python<'_>,
        info: v2::ErrorInfo,
        handler_duration_ms: Option<u64>,
    ) -> PyResult<()> {
        if *self.cancelled.borrow() {
            return Err(error("attempt cancelled"));
        }
        let mut data = self.data.clone();
        py.detach(|| {
            let mut inner = self
                .inner
                .lock()
                .map_err(|_| error("worker attempt lock poisoned"))?;
            let (attempt, cancelled) = &mut *inner;
            if let Some(ms) = handler_duration_ms {
                attempt.set_handler_duration_ms(ms);
            }
            self.runtime.block_on(async {
                tokio::select! {
                    biased;
                    result = async {
                        match attempt {
                            AttemptInner::Plain(a) => a
                                .commit(
                                    &mut data,
                                    &self.assignment,
                                    &self.limits,
                                    &[],
                                    v2::finish::Outcome::Failed(info),
                                )
                                .await
                                .map_err(status_error),
                            #[cfg(feature = "direct")]
                            AttemptInner::Direct(a) => a
                                .commit_failed(&mut data, &self.assignment, &self.limits, info)
                                .await
                                .map_err(status_error),
                            #[cfg(feature = "direct")]
                            AttemptInner::DirectStream(a) => a
                                .commit_failed(&mut data, &self.assignment, &self.limits, info)
                                .await
                                .map_err(status_error),
                        }
                    } => result,
                    _ = wait_for_cancel(cancelled) => Err(error("attempt cancelled")),
                }
            })
        })
    }
}
async fn wait_for_cancel(cancelled: &mut watch::Receiver<bool>) {
    loop {
        if *cancelled.borrow_and_update() {
            return;
        }
        if cancelled.changed().await.is_err() {
            return;
        }
    }
}
