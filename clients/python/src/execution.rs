use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

#[cfg(feature = "direct")]
use anyserve_client::direct::{DirectCancel, DirectEndpoint};
#[cfg(feature = "direct")]
use anyserve_client::execution::{
    DirectExecutionEvents, DirectStreamSender, DirectStreamingInvocation,
};
use anyserve_client::execution::{ExecutionClient as Client, ExecutionEvents as ClientEvents, v2};
use bytes::Bytes;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyString};

#[cfg(feature = "direct")]
use crate::direct::{DirectOption, direct_error_to_py, direct_status_to_py, parse_direct_option};
use crate::{
    PyObjectRef, SharedRuntime, connection_error, direct_only, error, extract_bytes, lock,
    metadata_to_py, non_empty_map, py_dict, py_set, resolve_env, select_cancel, shared_runtime,
    status_error,
};

#[derive(Default)]
struct DirectEventTelemetry {
    direct_path: Option<&'static str>,
    fell_back_inline: bool,
    fallback_from_job_id: Option<String>,
    p2p_bytes_in: u64,
    p2p_bytes_out: u64,
}

enum EventStreamInner {
    Plain(Box<ClientEvents>),
    #[cfg(feature = "direct")]
    Direct(Box<DirectExecutionEvents>),
    #[cfg(feature = "direct")]
    DirectStream(DirectStreamingInvocation),
}

impl EventStreamInner {
    #[allow(clippy::result_large_err)]
    async fn message(&mut self) -> Result<Option<v2::ExecutionEvent>, tonic::Status> {
        match self {
            Self::Plain(s) => s.message().await,
            #[cfg(feature = "direct")]
            Self::Direct(s) => s.message().await,
            #[cfg(feature = "direct")]
            Self::DirectStream(s) => s.message().await,
        }
    }

    #[allow(unused_variables)]
    fn snapshot_telemetry(&self, out: &mut DirectEventTelemetry) {
        match self {
            Self::Plain(_) => {}
            #[cfg(feature = "direct")]
            Self::Direct(s) => {
                out.fell_back_inline = s.fell_back_inline();
                if out.fallback_from_job_id.is_none() {
                    out.fallback_from_job_id = s.fallback_from_job_id().map(str::to_owned);
                }
                let reports = s.output_reports();
                if let Some(first) = reports.first() {
                    out.direct_path = Some(first.path.as_str());
                }
                let bytes = reports
                    .iter()
                    .fold(0u64, |acc, r| acc.saturating_add(r.bytes));
                if bytes > 0 {
                    out.p2p_bytes_in = bytes;
                }
            }
            #[cfg(feature = "direct")]
            Self::DirectStream(s) => {
                out.direct_path = s.direct_path().map(|p| p.as_str());
                out.fell_back_inline = s.fell_back_inline();
                if out.fallback_from_job_id.is_none() {
                    out.fallback_from_job_id = s.fallback_from_job_id();
                }
                out.p2p_bytes_in = s.p2p_bytes_in();
                out.p2p_bytes_out = s.p2p_bytes_out();
            }
        }
    }
}

#[derive(Clone)]
enum InputSenderInner {
    Plain(tokio::sync::mpsc::Sender<v2::InvokeRequest>),
    #[cfg(feature = "direct")]
    Direct(DirectStreamSender),
}

#[pyclass(module = "anyserve._native")]
pub struct ExecutionTransport {
    runtime: SharedRuntime,
    client: Client,
    #[pyo3(get)]
    direct_enabled: bool,
    #[cfg(feature = "direct")]
    owns_direct: bool,
}

impl ExecutionTransport {
    fn rpc<T: Send, Fut: Future<Output = Result<T, tonic::Status>>>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(Client) -> Fut + Send,
    ) -> PyResult<T> {
        let client = self.client.clone();
        py.detach(|| self.runtime.block_on(f(client)).map_err(status_error))
    }

    fn events(
        &self,
        stream: EventStreamInner,
        input: Option<InputSenderInner>,
        #[cfg(feature = "direct")] direct_cancel: Option<DirectCancel>,
    ) -> ExecutionEvents {
        ExecutionEvents::new(
            Arc::clone(&self.runtime),
            stream,
            input,
            #[cfg(feature = "direct")]
            direct_cancel,
        )
    }

    #[cfg(feature = "direct")]
    fn fetch_direct_ep(&self, py: Python<'_>) -> PyResult<Option<Arc<DirectEndpoint>>> {
        if !self.direct_enabled {
            return Ok(None);
        }
        let client = self.client.clone();
        py.detach(|| {
            self.runtime
                .block_on(client.direct_endpoint())
                .map_err(direct_error_to_py)
        })
    }
}

#[pymethods]
impl ExecutionTransport {
    #[new]
    #[pyo3(signature = (endpoint, token=None, namespace=None, direct=None))]
    fn new(
        py: Python<'_>,
        endpoint: String,
        token: Option<String>,
        namespace: Option<String>,
        direct: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let token = resolve_env(token, anyserve_client::TOKEN_ENV);
        let namespace = resolve_env(namespace, anyserve_client::NAMESPACE_ENV);
        #[cfg(feature = "direct")]
        let direct_opt = parse_direct_option(direct)?;
        #[cfg(not(feature = "direct"))]
        crate::direct::ensure_direct_not_requested(direct)?;
        #[cfg(feature = "direct")]
        let direct_enabled = direct_opt.is_some();
        #[cfg(feature = "direct")]
        let owns_direct = matches!(direct_opt, Some(DirectOption::Config(_)));
        #[cfg(not(feature = "direct"))]
        let direct_enabled = false;

        py.detach(move || {
            let runtime = shared_runtime()?;
            #[allow(unused_mut)]
            let mut client = runtime
                .block_on(Client::connect_with_options(
                    &endpoint,
                    token.as_deref(),
                    namespace.as_deref(),
                ))
                .map_err(connection_error)?;
            #[cfg(feature = "direct")]
            match direct_opt {
                Some(DirectOption::Config(cfg)) => client = client.with_direct(*cfg),
                Some(DirectOption::Endpoint(ep)) => client = client.with_direct_endpoint(ep),
                None => {}
            }
            Ok(Self {
                runtime,
                client,
                direct_enabled,
                #[cfg(feature = "direct")]
                owns_direct,
            })
        })
    }

    fn direct_endpoint_id(&self, py: Python<'_>) -> PyResult<Option<String>> {
        #[cfg(feature = "direct")]
        {
            Ok(self.fetch_direct_ep(py)?.map(|ep| ep.id().to_string()))
        }
        #[cfg(not(feature = "direct"))]
        {
            let _ = py;
            Ok(None)
        }
    }

    fn direct_status(&self, py: Python<'_>) -> PyResult<Option<Py<PyDict>>> {
        #[cfg(feature = "direct")]
        {
            let Some(ep) = self.fetch_direct_ep(py)? else {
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

    fn close_direct(&self, py: Python<'_>) -> PyResult<()> {
        #[cfg(feature = "direct")]
        if self.owns_direct
            && let Some(ep) = self.client.direct_endpoint_if_initialized()
        {
            py.detach(|| {
                self.runtime.block_on(ep.close());
            });
        }
        #[cfg(not(feature = "direct"))]
        let _ = py;
        Ok(())
    }

    #[pyo3(signature = (spec, job_id=None, conflict_policy=None))]
    fn submit(
        &self,
        py: Python<'_>,
        spec: &Bound<'_, PyDict>,
        job_id: Option<String>,
        conflict_policy: Option<String>,
    ) -> PyResult<Py<PyDict>> {
        let spec = parse_spec(spec)?;
        let policy = match conflict_policy.as_deref() {
            None | Some("return_existing" | "use_existing") => v2::ConflictPolicy::UseExisting,
            Some("reject" | "fail") => v2::ConflictPolicy::Fail,
            Some(other) => {
                return Err(PyValueError::new_err(format!(
                    "unsupported conflict_policy '{other}' (expected 'return_existing' or 'reject')"
                )));
            }
        };
        let resp = self.rpc(py, |mut c| async move {
            c.submit_with_policy(job_id, spec, policy).await
        })?;
        let job = resp
            .job
            .ok_or_else(|| PyRuntimeError::new_err("missing submitted job"))?;
        let dict = job_to_py(py, job)?;
        dict.bind(py)
            .set_item(intern!(py, "created"), resp.created)?;
        Ok(dict)
    }

    #[pyo3(signature = (spec, direct=false))]
    fn execute(
        &self,
        py: Python<'_>,
        spec: &Bound<'_, PyDict>,
        direct: bool,
    ) -> PyResult<Py<PyDict>> {
        let spec = parse_spec(spec)?;
        let ev = if direct {
            direct_only!(py, spec; {
                let mut client = self.client.clone();
                py.detach(|| {
                    self.runtime.block_on(async {
                        let mut events = client.invoke_direct(spec).await.map_err(status_error)?;
                        while let Some(ev) = events.message().await.map_err(status_error)? {
                            if matches!(ev.event, Some(v2::execution_event::Event::Finished(_))) {
                                return Ok(ev);
                            }
                        }
                        Err(error("execution ended without a terminal event"))
                    })
                })
            })?
        } else {
            self.rpc(py, |mut c| async move { c.execute(spec).await })?
        };
        event_to_py(py, ev)
    }

    #[pyo3(signature = (spec, direct=false))]
    fn invoke(
        &self,
        py: Python<'_>,
        spec: &Bound<'_, PyDict>,
        direct: bool,
    ) -> PyResult<ExecutionEvents> {
        let spec = parse_spec(spec)?;
        if direct {
            return direct_only!(py, spec; {
                let events = self.rpc(py, |mut c| async move { c.invoke_direct(spec).await })?;
                let cancel = events.cancel_handle();
                Ok(self.events(EventStreamInner::Direct(Box::new(events)), None, Some(cancel)))
            });
        }
        let events = self.rpc(py, |mut c| async move { c.invoke(spec).await })?;
        Ok(self.events(
            EventStreamInner::Plain(Box::new(events)),
            None,
            #[cfg(feature = "direct")]
            None,
        ))
    }

    #[pyo3(signature = (spec, direct=false))]
    fn invoke_stream(
        &self,
        py: Python<'_>,
        spec: &Bound<'_, PyDict>,
        direct: bool,
    ) -> PyResult<ExecutionEvents> {
        let spec = parse_spec(spec)?;
        if direct {
            return direct_only!(py, spec; {
                let inv = self.rpc(py, |mut c| async move { c.invoke_stream_direct(spec).await })?;
                let (sender, cancel) = (inv.sender(), inv.cancel_handle());
                Ok(self.events(
                    EventStreamInner::DirectStream(inv),
                    Some(InputSenderInner::Direct(sender)),
                    Some(cancel),
                ))
            });
        }
        let inv = self.rpc(py, |mut c| async move { c.invoke_stream(spec).await })?;
        Ok(self.events(
            EventStreamInner::Plain(Box::new(inv.events)),
            Some(InputSenderInner::Plain(inv.input)),
            #[cfg(feature = "direct")]
            None,
        ))
    }

    #[pyo3(signature = (states=None, limit=100, page_token="".to_owned()))]
    fn list(
        &self,
        py: Python<'_>,
        states: Option<Vec<String>>,
        limit: u32,
        page_token: String,
    ) -> PyResult<Py<PyDict>> {
        let proto_states = states
            .unwrap_or_default()
            .into_iter()
            .map(|s| match s.as_str() {
                "queued" | "pending" => Ok(v2::JobState::Queued as i32),
                "running" | "leased" => Ok(v2::JobState::Running as i32),
                "succeeded" => Ok(v2::JobState::Succeeded as i32),
                "failed" => Ok(v2::JobState::Failed as i32),
                "cancelled" => Ok(v2::JobState::Cancelled as i32),
                other => Err(PyValueError::new_err(format!(
                    "unsupported job state '{other}'"
                ))),
            })
            .collect::<PyResult<Vec<_>>>()?;
        let resp = self.rpc(py, |mut c| async move {
            c.list(v2::ListJobsRequest {
                states: proto_states,
                limit,
                page_token,
            })
            .await
        })?;
        let jobs = PyList::empty(py);
        for job in resp.jobs {
            jobs.append(job_to_py(py, job)?)?;
        }
        py_dict!(py, "jobs" => jobs, "next_page_token" => resp.next_page_token)
    }

    #[pyo3(signature = (job_id, after_sequence=0))]
    fn watch(
        &self,
        py: Python<'_>,
        job_id: String,
        after_sequence: u64,
    ) -> PyResult<ExecutionEvents> {
        let events = self.rpc(
            py,
            |mut c| async move { c.watch(job_id, after_sequence).await },
        )?;
        Ok(self.events(
            EventStreamInner::Plain(Box::new(events)),
            None,
            #[cfg(feature = "direct")]
            None,
        ))
    }

    #[pyo3(signature = (job_id, include_outputs=true))]
    fn get(&self, py: Python<'_>, job_id: String, include_outputs: bool) -> PyResult<Py<PyDict>> {
        let job = self.rpc(
            py,
            |mut c| async move { c.get(job_id, include_outputs).await },
        )?;
        job_to_py(py, job)
    }

    #[pyo3(signature = (job_id, reason="caller cancelled".to_owned()))]
    fn cancel(&self, py: Python<'_>, job_id: String, reason: String) -> PyResult<Py<PyDict>> {
        let job = self.rpc(py, |mut c| async move { c.cancel(job_id, reason).await })?;
        job_to_py(py, job)
    }
}

/// Unified event stream + optional duplex input sender.
#[pyclass(module = "anyserve._native")]
pub struct ExecutionEvents {
    runtime: SharedRuntime,
    events: Mutex<Option<(EventStreamInner, tokio::sync::watch::Receiver<bool>)>>,
    input: Mutex<Option<InputSenderInner>>,
    closed: tokio::sync::watch::Sender<bool>,
    telemetry: Option<Mutex<DirectEventTelemetry>>,
    #[cfg(feature = "direct")]
    direct_cancel: Option<DirectCancel>,
}

impl ExecutionEvents {
    fn new(
        runtime: SharedRuntime,
        stream: EventStreamInner,
        input: Option<InputSenderInner>,
        #[cfg(feature = "direct")] direct_cancel: Option<DirectCancel>,
    ) -> Self {
        let telemetry = (!matches!(stream, EventStreamInner::Plain(_)))
            .then(|| Mutex::new(DirectEventTelemetry::default()));
        let closed = tokio::sync::watch::channel(false).0;
        let closed_rx = closed.subscribe();
        Self {
            runtime,
            events: Mutex::new(Some((stream, closed_rx))),
            input: Mutex::new(input),
            closed,
            telemetry,
            #[cfg(feature = "direct")]
            direct_cancel,
        }
    }

    fn snapshot(&self, stream: &EventStreamInner) {
        if let Some(slot) = &self.telemetry
            && let Ok(mut stats) = slot.lock()
        {
            stream.snapshot_telemetry(&mut stats);
        }
    }

    fn read_telemetry<T>(&self, default: T, f: impl FnOnce(&DirectEventTelemetry) -> T) -> T {
        self.telemetry
            .as_ref()
            .and_then(|s| s.lock().ok().map(|g| f(&g)))
            .unwrap_or(default)
    }

    fn send_msg(
        &self,
        py: Python<'_>,
        chunk: Option<(Bytes, HashMap<String, String>)>,
    ) -> PyResult<()> {
        if *self.closed.borrow() {
            return Err(error("invocation is closed"));
        }
        let sender = lock(&self.input, "invocation input")?
            .clone()
            .ok_or_else(|| error("invocation is closed"))?;
        let mut closed = self.closed.subscribe();
        py.detach(move || {
            self.runtime
                .block_on(select_cancel(&mut closed, "invocation is closed", async {
                    match (sender, chunk) {
                        (InputSenderInner::Plain(tx), Some((data, metadata))) => tx
                            .send(v2::InvokeRequest {
                                msg: Some(v2::invoke_request::Msg::Input(v2::InputChunk {
                                    data,
                                    metadata,
                                })),
                            })
                            .await
                            .map_err(error),
                        (InputSenderInner::Plain(tx), None) => tx
                            .send(v2::InvokeRequest {
                                msg: Some(v2::invoke_request::Msg::InputEnd(v2::InputEnd {})),
                            })
                            .await
                            .map_err(error),
                        #[cfg(feature = "direct")]
                        (InputSenderInner::Direct(tx), Some((data, metadata))) => tx
                            .send_with_metadata(data, metadata)
                            .await
                            .map_err(status_error),
                        #[cfg(feature = "direct")]
                        (InputSenderInner::Direct(tx), None) => {
                            tx.finish_input().await.map_err(status_error)
                        }
                    }
                }))
        })
    }
}

#[pymethods]
impl ExecutionEvents {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<PyDict>>> {
        if *self.closed.borrow() {
            return Ok(None);
        }
        let next = py.detach(|| {
            let mut events = lock(&self.events, "execution events")?;
            if *self.closed.borrow() {
                if let Some((stream, _)) = events.as_ref() {
                    self.snapshot(stream);
                }
                *events = None;
                return Ok(None);
            }
            let Some((stream, closed)) = events.as_mut() else {
                return Ok(None);
            };
            let result = self
                .runtime
                .block_on(async {
                    if *closed.borrow_and_update() {
                        return Ok(None);
                    }
                    tokio::select! {
                        biased;
                        next = stream.message() => next,
                        _ = closed.changed() => Ok(None),
                    }
                })
                .map_err(status_error);
            self.snapshot(stream);
            if matches!(result, Ok(None) | Err(_)) || *self.closed.borrow() {
                *events = None;
            }
            result
        })?;
        next.map(|ev| event_to_py(py, ev)).transpose()
    }

    #[pyo3(signature = (data, metadata=None))]
    fn send(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        metadata: Option<HashMap<String, String>>,
    ) -> PyResult<()> {
        let data = extract_bytes(data.as_borrowed())?;
        self.send_msg(py, Some((data, metadata.unwrap_or_default())))
    }

    fn finish_input(&self, py: Python<'_>) -> PyResult<()> {
        self.send_msg(py, None)
    }

    #[getter]
    fn direct_path(&self) -> Option<&'static str> {
        self.read_telemetry(None, |s| s.direct_path)
    }
    #[getter]
    fn fell_back_inline(&self) -> bool {
        self.read_telemetry(false, |s| s.fell_back_inline)
    }
    #[getter]
    fn fallback_from_job_id(&self) -> Option<String> {
        self.read_telemetry(None, |s| s.fallback_from_job_id.clone())
    }
    #[getter]
    fn p2p_bytes_in(&self) -> u64 {
        self.read_telemetry(0, |s| s.p2p_bytes_in)
    }
    #[getter]
    fn p2p_bytes_out(&self) -> u64 {
        self.read_telemetry(0, |s| s.p2p_bytes_out)
    }

    /// Release the HTTP/2 response immediately; Invoke then cancels its job.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.closed.send_replace(true);
        #[cfg(feature = "direct")]
        if let Some(cancel) = &self.direct_cancel {
            cancel.cancel();
        }
        *lock(&self.input, "invocation input")? = None;
        py.detach(|| {
            let mut guard = lock(&self.events, "execution events")?;
            if let Some((stream, _)) = guard.as_ref() {
                self.snapshot(stream);
            }
            *guard = None;
            Ok(())
        })
    }
}

fn parse_spec(dict: &Bound<'_, PyDict>) -> PyResult<v2::JobSpec> {
    let mut demand = v2::Demand::default();
    let mut policy = v2::ExecutionPolicy {
        durability: v2::Durability::Durable as i32,
        ..Default::default()
    };
    let mut inputs = Vec::new();
    let mut params = Bytes::new();
    let mut metadata = HashMap::new();

    for (k, v) in dict.iter() {
        let Ok(key) = k.cast::<PyString>() else {
            continue;
        };
        match key.to_str()? {
            "interface" => demand.interface = v.extract()?,
            "inputs" => inputs = objects_from_py(&v)?,
            "durability" => {
                policy.durability = match v.cast::<PyString>()?.to_str()? {
                    "durable" => v2::Durability::Durable as i32,
                    "ephemeral" => v2::Durability::Ephemeral as i32,
                    _ => {
                        return Err(PyValueError::new_err(
                            "durability must be durable or ephemeral",
                        ));
                    }
                };
            }
            "params" => params = extract_bytes(v.as_borrowed())?,
            "required_attributes" => demand.required_attributes = non_empty_map(&v)?,
            "preferred_attributes" => demand.preferred_attributes = non_empty_map(&v)?,
            "required_capacity" => demand.required_capacity = non_empty_map(&v)?,
            "affinity_key" => demand.affinity_key = v.extract()?,
            "metadata" => metadata = non_empty_map(&v)?,
            "priority" => policy.priority = v.extract()?,
            "queue_timeout_ms" => policy.queue_timeout_ms = v.extract()?,
            "execution_timeout_ms" => policy.execution_timeout_ms = v.extract()?,
            "total_timeout_ms" => policy.total_timeout_ms = v.extract()?,
            "spillover_after_ms" => policy.spillover_after_ms = v.extract()?,
            "max_attempts" => policy.max_attempts = v.extract()?,
            "fairness_key" => policy.fairness_key = v.extract()?,
            "concurrency_key" => policy.concurrency_key = v.extract()?,
            _ => {}
        }
    }
    if demand.interface.trim().is_empty() {
        return Err(PyValueError::new_err("interface must be non-empty"));
    }
    Ok(v2::JobSpec {
        demand: Some(demand),
        inputs,
        params,
        metadata,
        policy: Some(policy),
    })
}

pub(crate) fn objects_from_py(objects: &Bound<'_, PyAny>) -> PyResult<Vec<v2::Object>> {
    let mut out = Vec::with_capacity(objects.len().unwrap_or(0));
    for item in objects.try_iter()? {
        let obj: PyObjectRef = item?.extract()?;
        let body = match (obj.inline, obj.uri) {
            (Some(data), None) => v2::object::Body::Inline(data),
            (None, Some(uri)) if uri.is_empty() => {
                return Err(PyValueError::new_err("object URI must not be empty"));
            }
            (None, Some(uri)) => v2::object::Body::Uri(uri),
            _ => {
                return Err(PyValueError::new_err(
                    "object requires exactly one of inline or uri",
                ));
            }
        };
        out.push(v2::Object {
            body: Some(body),
            metadata: obj.metadata.unwrap_or_default(),
        });
    }
    Ok(out)
}

pub(crate) fn objects_to_py(py: Python<'_>, objects: &[v2::Object]) -> PyResult<Py<PyList>> {
    let list = PyList::empty(py);
    for object in objects {
        let dict = PyDict::new(py);
        match &object.body {
            Some(v2::object::Body::Inline(data)) => {
                dict.set_item(intern!(py, "inline"), PyBytes::new(py, data))?;
            }
            Some(v2::object::Body::Uri(uri)) => dict.set_item(intern!(py, "uri"), uri)?,
            None => {}
        }
        dict.set_item(
            intern!(py, "metadata"),
            metadata_to_py(py, &object.metadata)?,
        )?;
        list.append(dict)?;
    }
    Ok(list.unbind())
}

fn job_to_py(py: Python<'_>, job: v2::Job) -> PyResult<Py<PyDict>> {
    let durability = if job.durability == v2::Durability::Durable as i32 {
        intern!(py, "durable")
    } else {
        intern!(py, "ephemeral")
    };
    py_dict!(
        py,
        "job_id" => job.job_id,
        "namespace" => job.namespace,
        "state" => state_name(py, job.state),
        "durability" => durability,
        "interface" => job.interface,
        "attempt_count" => job.attempt_count,
        "current_attempt_id" => job.current_attempt_id,
        "current_worker_id" => job.current_worker_id,
        "created_at_ms" => job.created_at_ms,
        "updated_at_ms" => job.updated_at_ms,
        "outputs" => objects_to_py(py, &job.outputs)?,
        "metadata" => metadata_to_py(py, &job.metadata)?,
        "spec_hash" => job.spec_hash,
        "error" => job.error.map(|i| error_to_py(py, i)).transpose()?,
    )
}

fn event_to_py(py: Python<'_>, event: v2::ExecutionEvent) -> PyResult<Py<PyDict>> {
    let dict = PyDict::new(py);
    py_set!(
        dict, py,
        "job_id" => event.job_id,
        "sequence" => event.sequence,
        "attempt_id" => event.attempt_id,
        "at_ms" => event.at_ms,
    );
    match event.event {
        Some(v2::execution_event::Event::Accepted(_)) => {
            py_set!(dict, py, "type" => intern!(py, "accepted"));
        }
        Some(v2::execution_event::Event::Assigned(a)) => {
            py_set!(
                dict, py,
                "type" => intern!(py, "assigned"),
                "worker_id" => a.worker_id,
                "attempt_number" => a.attempt_number,
            );
        }
        Some(v2::execution_event::Event::Output(o)) => {
            py_set!(
                dict, py,
                "type" => intern!(py, "output"),
                "data" => PyBytes::new(py, &o.data),
                "metadata" => metadata_to_py(py, &o.metadata)?,
                "progress" => o.progress,
            );
        }
        Some(v2::execution_event::Event::AttemptRestarted(r)) => {
            py_set!(
                dict, py,
                "type" => intern!(py, "attempt_restarted"),
                "previous_attempt_id" => r.previous_attempt_id,
                "error" => r.reason.map(|i| error_to_py(py, i)).transpose()?,
            );
        }
        Some(v2::execution_event::Event::Finished(f)) => {
            py_set!(
                dict, py,
                "type" => intern!(py, "finished"),
                "state" => state_name(py, f.state),
                "outputs" => objects_to_py(py, &f.outputs)?,
                "error" => f.error.map(|i| error_to_py(py, i)).transpose()?,
            );
        }
        None => return Err(PyRuntimeError::new_err("execution event has no body")),
    }
    Ok(dict.unbind())
}

fn error_to_py(py: Python<'_>, info: v2::ErrorInfo) -> PyResult<Py<PyDict>> {
    py_dict!(py, "code" => info.code, "message" => info.message, "retryable" => info.retryable)
}

fn state_name(py: Python<'_>, state: i32) -> &Bound<'_, PyString> {
    match v2::JobState::try_from(state) {
        Ok(v2::JobState::Queued) => intern!(py, "queued"),
        Ok(v2::JobState::Running) => intern!(py, "running"),
        Ok(v2::JobState::Succeeded) => intern!(py, "succeeded"),
        Ok(v2::JobState::Failed) => intern!(py, "failed"),
        Ok(v2::JobState::Cancelled) => intern!(py, "cancelled"),
        _ => intern!(py, "unspecified"),
    }
}
