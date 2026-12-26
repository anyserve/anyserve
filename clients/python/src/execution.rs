use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[cfg(feature = "direct")]
use anyserve_client::direct::DirectCancel;
#[cfg(feature = "direct")]
use anyserve_client::execution::{
    DirectExecutionEvents, DirectStreamSender, DirectStreamingInvocation,
};
use anyserve_client::execution::{ExecutionClient as Client, ExecutionEvents as ClientEvents, v2};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyString};

#[cfg(feature = "direct")]
use crate::direct::{DirectOption, direct_error_to_py, direct_status_to_py, parse_direct_option};
use crate::{
    PyObjectRef, SharedRuntime, connection_error, extract_bytes, lock_shared, metadata_to_py,
    shared_runtime, status_error,
};

macro_rules! field {
    ($dict:expr, $key:literal, $ty:ty, $default:expr) => {
        $dict
            .get_item(pyo3::intern!($dict.py(), $key))?
            .map(|value| value.extract::<$ty>())
            .transpose()?
            .unwrap_or($default)
    };
}
pub(crate) use field;

#[derive(Default, Clone)]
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
            Self::Plain(stream) => stream.message().await,
            #[cfg(feature = "direct")]
            Self::Direct(stream) => stream.message().await,
            #[cfg(feature = "direct")]
            Self::DirectStream(stream) => stream.message().await,
        }
    }

    #[allow(unused_variables)]
    fn snapshot_telemetry(&self, out: &mut DirectEventTelemetry) {
        match self {
            Self::Plain(_) => {}
            #[cfg(feature = "direct")]
            Self::Direct(stream) => {
                out.fell_back_inline = stream.fell_back_inline();
                out.fallback_from_job_id = stream.fallback_from_job_id().map(str::to_owned);
                if let Some(first) = stream.output_reports().first() {
                    out.direct_path = Some(first.path.as_str());
                }
                let out_bytes: u64 = stream
                    .output_reports()
                    .iter()
                    .map(|r| r.bytes)
                    .fold(0u64, u64::saturating_add);
                if out_bytes > 0 {
                    out.p2p_bytes_in = out_bytes;
                }
            }
            #[cfg(feature = "direct")]
            Self::DirectStream(stream) => {
                out.direct_path = stream.direct_path().map(|p| p.as_str());
                out.fell_back_inline = stream.fell_back_inline();
                out.fallback_from_job_id = stream.fallback_from_job_id();
                out.p2p_bytes_in = stream.p2p_bytes_in();
                out.p2p_bytes_out = stream.p2p_bytes_out();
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
        let token = token.or_else(|| std::env::var(anyserve_client::TOKEN_ENV).ok());
        let namespace = namespace.or_else(|| std::env::var(anyserve_client::NAMESPACE_ENV).ok());
        #[cfg(feature = "direct")]
        let direct_opt = parse_direct_option(direct)?;
        #[cfg(not(feature = "direct"))]
        {
            crate::direct::ensure_direct_not_requested(direct)?;
        }
        #[cfg(feature = "direct")]
        let direct_enabled = direct_opt.is_some();
        #[cfg(not(feature = "direct"))]
        let direct_enabled = false;

        py.detach(move || {
            let runtime = shared_runtime().map_err(error)?;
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
                Some(DirectOption::Config(cfg)) => {
                    client = client.with_direct(*cfg);
                }
                Some(DirectOption::Endpoint(ep)) => {
                    client = client.with_direct_endpoint(ep);
                }
                None => {}
            }
            Ok(Self {
                runtime,
                client,
                direct_enabled,
            })
        })
    }

    fn direct_endpoint_id(&self, py: Python<'_>) -> PyResult<Option<String>> {
        #[cfg(feature = "direct")]
        {
            if !self.direct_enabled {
                return Ok(None);
            }
            let client = self.client.clone();
            let id = py.detach(|| {
                self.runtime
                    .block_on(client.direct_endpoint())
                    .map_err(direct_error_to_py)
                    .map(|opt| opt.map(|ep| ep.id().to_string()))
            })?;
            Ok(id)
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
            if !self.direct_enabled {
                return Ok(None);
            }
            let client = self.client.clone();
            let info = py.detach(|| {
                self.runtime
                    .block_on(client.direct_endpoint())
                    .map_err(direct_error_to_py)
                    .map(|opt| opt.map(|ep| ep.status()))
            })?;
            info.map(|st| direct_status_to_py(py, st)).transpose()
        }
        #[cfg(not(feature = "direct"))]
        {
            let _ = py;
            Ok(None)
        }
    }

    fn close_direct(&self, py: Python<'_>) -> PyResult<()> {
        #[cfg(feature = "direct")]
        {
            if !self.direct_enabled {
                return Ok(());
            }
            let client = self.client.clone();
            py.detach(|| {
                self.runtime.block_on(async {
                    if let Ok(Some(ep)) = client.direct_endpoint().await {
                        ep.close().await;
                    }
                });
            });
            Ok(())
        }
        #[cfg(not(feature = "direct"))]
        {
            let _ = py;
            Ok(())
        }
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
        let mut client = self.client.clone();
        let response = py.detach(|| {
            self.runtime
                .block_on(client.submit_with_policy(job_id, spec, policy))
                .map_err(status_error)
        })?;
        let dict = job_to_py(
            py,
            response
                .job
                .ok_or_else(|| PyRuntimeError::new_err("missing submitted job"))?,
        )?;
        dict.bind(py)
            .set_item(intern!(py, "created"), response.created)?;
        Ok(dict)
    }

    fn execute(&self, py: Python<'_>, spec: &Bound<'_, PyDict>) -> PyResult<Py<PyDict>> {
        let spec = parse_spec(spec)?;
        let mut client = self.client.clone();
        let ev = py.detach(|| {
            self.runtime
                .block_on(client.execute(spec))
                .map_err(status_error)
        })?;
        event_to_py(py, ev)
    }

    fn execute_direct(&self, py: Python<'_>, spec: &Bound<'_, PyDict>) -> PyResult<Py<PyDict>> {
        #[cfg(feature = "direct")]
        {
            let spec = parse_spec(spec)?;
            let mut client = self.client.clone();
            let ev = py.detach(|| {
                self.runtime.block_on(async {
                    let mut events = client.invoke_direct(spec).await.map_err(status_error)?;
                    while let Some(event) = events.message().await.map_err(status_error)? {
                        if matches!(event.event, Some(v2::execution_event::Event::Finished(_))) {
                            return Ok(event);
                        }
                    }
                    Err(error("execution ended without a terminal event"))
                })
            })?;
            event_to_py(py, ev)
        }
        #[cfg(not(feature = "direct"))]
        {
            let _ = (py, spec);
            Err(PyRuntimeError::new_err(
                "anyserve._native was built without the 'direct' feature",
            ))
        }
    }

    #[pyo3(signature = (states=None, limit=100, page_token="".to_owned()))]
    fn list(
        &self,
        py: Python<'_>,
        states: Option<Vec<String>>,
        limit: u32,
        page_token: String,
    ) -> PyResult<Py<PyDict>> {
        let mut proto_states = Vec::new();
        for s in states.unwrap_or_default() {
            let code = match s.as_str() {
                "queued" | "pending" => v2::JobState::Queued as i32,
                "running" | "leased" => v2::JobState::Running as i32,
                "succeeded" => v2::JobState::Succeeded as i32,
                "failed" => v2::JobState::Failed as i32,
                "cancelled" => v2::JobState::Cancelled as i32,
                other => {
                    return Err(PyValueError::new_err(format!(
                        "unsupported job state '{other}'"
                    )));
                }
            };
            proto_states.push(code);
        }
        let mut client = self.client.clone();
        let resp = py.detach(|| {
            self.runtime
                .block_on(client.list(v2::ListJobsRequest {
                    states: proto_states,
                    limit,
                    page_token,
                }))
                .map_err(status_error)
        })?;
        let jobs = PyList::empty(py);
        for job in resp.jobs {
            jobs.append(job_to_py(py, job)?)?;
        }
        let dict = PyDict::new(py);
        dict.set_item(intern!(py, "jobs"), jobs)?;
        dict.set_item(intern!(py, "next_page_token"), resp.next_page_token)?;
        Ok(dict.unbind())
    }

    fn invoke(&self, py: Python<'_>, spec: &Bound<'_, PyDict>) -> PyResult<ExecutionEvents> {
        let spec = parse_spec(spec)?;
        let mut client = self.client.clone();
        let events = py.detach(|| {
            self.runtime
                .block_on(client.invoke(spec))
                .map_err(status_error)
        })?;
        Ok(ExecutionEvents::new(
            Arc::clone(&self.runtime),
            EventStreamInner::Plain(Box::new(events)),
            #[cfg(feature = "direct")]
            None,
        ))
    }

    fn invoke_direct(&self, py: Python<'_>, spec: &Bound<'_, PyDict>) -> PyResult<ExecutionEvents> {
        #[cfg(feature = "direct")]
        {
            let spec = parse_spec(spec)?;
            let mut client = self.client.clone();
            let events = py.detach(|| {
                self.runtime
                    .block_on(client.invoke_direct(spec))
                    .map_err(status_error)
            })?;
            let cancel = events.cancel_handle();
            Ok(ExecutionEvents::new(
                Arc::clone(&self.runtime),
                EventStreamInner::Direct(Box::new(events)),
                Some(cancel),
            ))
        }
        #[cfg(not(feature = "direct"))]
        {
            let _ = (py, spec);
            Err(PyRuntimeError::new_err(
                "anyserve._native was built without the 'direct' feature",
            ))
        }
    }

    fn invoke_stream(&self, py: Python<'_>, spec: &Bound<'_, PyDict>) -> PyResult<InputInvocation> {
        let spec = parse_spec(spec)?;
        let mut client = self.client.clone();
        let invocation = py.detach(|| {
            self.runtime
                .block_on(client.invoke_stream(spec))
                .map_err(status_error)
        })?;
        let (events, closed) = shared_events(EventStreamInner::Plain(Box::new(invocation.events)));
        Ok(InputInvocation {
            input: Arc::new(Mutex::new(Some(InputSenderInner::Plain(invocation.input)))),
            runtime: Arc::clone(&self.runtime),
            events,
            closed,
            telemetry: Arc::new(Mutex::new(DirectEventTelemetry::default())),
            #[cfg(feature = "direct")]
            direct_cancel: None,
        })
    }

    fn invoke_stream_direct(
        &self,
        py: Python<'_>,
        spec: &Bound<'_, PyDict>,
    ) -> PyResult<InputInvocation> {
        #[cfg(feature = "direct")]
        {
            let spec = parse_spec(spec)?;
            let mut client = self.client.clone();
            let invocation = py.detach(|| {
                self.runtime
                    .block_on(client.invoke_stream_direct(spec))
                    .map_err(status_error)
            })?;
            let sender = invocation.sender();
            let cancel = invocation.cancel_handle();
            let (events, closed) = shared_events(EventStreamInner::DirectStream(invocation));
            Ok(InputInvocation {
                input: Arc::new(Mutex::new(Some(InputSenderInner::Direct(sender)))),
                runtime: Arc::clone(&self.runtime),
                events,
                closed,
                telemetry: Arc::new(Mutex::new(DirectEventTelemetry::default())),
                direct_cancel: Some(cancel),
            })
        }
        #[cfg(not(feature = "direct"))]
        {
            let _ = (py, spec);
            Err(PyRuntimeError::new_err(
                "anyserve._native was built without the 'direct' feature",
            ))
        }
    }

    #[pyo3(signature = (job_id, after_sequence=0))]
    fn watch(
        &self,
        py: Python<'_>,
        job_id: String,
        after_sequence: u64,
    ) -> PyResult<ExecutionEvents> {
        let mut client = self.client.clone();
        let events = py.detach(|| {
            self.runtime
                .block_on(client.watch(job_id, after_sequence))
                .map_err(status_error)
        })?;
        Ok(ExecutionEvents::new(
            Arc::clone(&self.runtime),
            EventStreamInner::Plain(Box::new(events)),
            #[cfg(feature = "direct")]
            None,
        ))
    }

    #[pyo3(signature = (job_id, include_outputs=true))]
    fn get(&self, py: Python<'_>, job_id: String, include_outputs: bool) -> PyResult<Py<PyDict>> {
        let mut client = self.client.clone();
        let job = py.detach(|| {
            self.runtime
                .block_on(client.get(job_id, include_outputs))
                .map_err(status_error)
        })?;
        job_to_py(py, job)
    }

    #[pyo3(signature = (job_id, reason="caller cancelled".to_owned()))]
    fn cancel(&self, py: Python<'_>, job_id: String, reason: String) -> PyResult<Py<PyDict>> {
        let mut client = self.client.clone();
        let job = py.detach(|| {
            self.runtime
                .block_on(client.cancel(job_id, reason))
                .map_err(status_error)
        })?;
        job_to_py(py, job)
    }
}

type SharedEventStream = Arc<Mutex<Option<(EventStreamInner, tokio::sync::watch::Receiver<bool>)>>>;

#[pyclass(module = "anyserve._native")]
pub struct InputInvocation {
    runtime: SharedRuntime,
    input: Arc<Mutex<Option<InputSenderInner>>>,
    events: SharedEventStream,
    closed: tokio::sync::watch::Sender<bool>,
    telemetry: Arc<Mutex<DirectEventTelemetry>>,
    #[cfg(feature = "direct")]
    direct_cancel: Option<DirectCancel>,
}
#[pymethods]
impl InputInvocation {
    #[getter]
    fn events(&self) -> ExecutionEvents {
        ExecutionEvents {
            runtime: Arc::clone(&self.runtime),
            events: Arc::clone(&self.events),
            closed: self.closed.clone(),
            telemetry: Arc::clone(&self.telemetry),
            #[cfg(feature = "direct")]
            direct_cancel: self.direct_cancel.clone(),
        }
    }
    #[pyo3(signature = (data, metadata=None))]
    fn send(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        metadata: Option<HashMap<String, String>>,
    ) -> PyResult<()> {
        if *self.closed.borrow() {
            return Err(error("invocation is closed"));
        }
        let data = extract_bytes(data.as_borrowed())?;
        let sender = lock_shared(&self.input, "invocation input")
            .map_err(error)?
            .clone()
            .ok_or_else(|| error("invocation is closed"))?;
        let mut closed = self.closed.subscribe();
        py.detach(move || {
            self.runtime.block_on(async {
                if *closed.borrow_and_update() {
                    return Err(error("invocation is closed"));
                }
                match sender {
                    InputSenderInner::Plain(input) => {
                        let msg = v2::invoke_request::Msg::Input(v2::InputChunk {
                            data: data.into(),
                            metadata: metadata.unwrap_or_default(),
                        });
                        tokio::select! {
                            biased;
                            result = input.send(v2::InvokeRequest { msg: Some(msg) }) => result.map_err(error),
                            _ = closed.changed() => Err(error("invocation is closed")),
                        }
                    }
                    #[cfg(feature = "direct")]
                    InputSenderInner::Direct(input) => {
                        let meta = metadata.unwrap_or_default();
                        tokio::select! {
                            biased;
                            result = input.send_with_metadata(data, meta) => result.map_err(status_error),
                            _ = closed.changed() => Err(error("invocation is closed")),
                        }
                    }
                }
            })
        })
    }
    fn finish_input(&self, py: Python<'_>) -> PyResult<()> {
        if *self.closed.borrow() {
            return Err(error("invocation is closed"));
        }
        let sender = lock_shared(&self.input, "invocation input")
            .map_err(error)?
            .clone()
            .ok_or_else(|| error("invocation is closed"))?;
        let mut closed = self.closed.subscribe();
        py.detach(move || {
            self.runtime.block_on(async {
                if *closed.borrow_and_update() {
                    return Err(error("invocation is closed"));
                }
                match sender {
                    InputSenderInner::Plain(input) => {
                        let msg = v2::invoke_request::Msg::InputEnd(v2::InputEnd {});
                        tokio::select! {
                            biased;
                            result = input.send(v2::InvokeRequest { msg: Some(msg) }) => result.map_err(error),
                            _ = closed.changed() => Err(error("invocation is closed")),
                        }
                    }
                    #[cfg(feature = "direct")]
                    InputSenderInner::Direct(input) => {
                        tokio::select! {
                            biased;
                            result = input.finish_input() => result.map_err(status_error),
                            _ = closed.changed() => Err(error("invocation is closed")),
                        }
                    }
                }
            })
        })
    }
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.closed.send_replace(true);
        #[cfg(feature = "direct")]
        if let Some(cancel) = &self.direct_cancel {
            cancel.cancel();
        }
        *lock_shared(&self.input, "invocation input").map_err(error)? = None;
        close_events(py, &self.events, &self.closed, &self.telemetry)
    }
}

#[pyclass(module = "anyserve._native")]
pub struct ExecutionEvents {
    runtime: SharedRuntime,
    events: SharedEventStream,
    closed: tokio::sync::watch::Sender<bool>,
    telemetry: Arc<Mutex<DirectEventTelemetry>>,
    #[cfg(feature = "direct")]
    direct_cancel: Option<DirectCancel>,
}

fn shared_events(
    events: EventStreamInner,
) -> (SharedEventStream, tokio::sync::watch::Sender<bool>) {
    let closed = tokio::sync::watch::channel(false).0;
    let closed_rx = closed.subscribe();
    (Arc::new(Mutex::new(Some((events, closed_rx)))), closed)
}

fn close_events(
    py: Python<'_>,
    events: &SharedEventStream,
    closed: &tokio::sync::watch::Sender<bool>,
    telemetry: &Arc<Mutex<DirectEventTelemetry>>,
) -> PyResult<()> {
    closed.send_replace(true);
    py.detach(|| {
        let mut guard = lock_shared(events, "execution events").map_err(error)?;
        if let Some((stream, _)) = guard.as_ref()
            && let Ok(mut stats) = telemetry.lock()
        {
            stream.snapshot_telemetry(&mut stats);
        }
        *guard = None;
        Ok(())
    })
}

impl ExecutionEvents {
    fn new(
        runtime: SharedRuntime,
        events: EventStreamInner,
        #[cfg(feature = "direct")] direct_cancel: Option<DirectCancel>,
    ) -> Self {
        let (events, closed) = shared_events(events);
        Self {
            runtime,
            events,
            closed,
            telemetry: Arc::new(Mutex::new(DirectEventTelemetry::default())),
            #[cfg(feature = "direct")]
            direct_cancel,
        }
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
            let mut events = lock_shared(&self.events, "execution events").map_err(error)?;
            if *self.closed.borrow() {
                if let Some((stream, _)) = events.as_ref()
                    && let Ok(mut stats) = self.telemetry.lock()
                {
                    stream.snapshot_telemetry(&mut stats);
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
            if let Ok(mut stats) = self.telemetry.lock() {
                stream.snapshot_telemetry(&mut stats);
            }
            if matches!(result, Ok(None) | Err(_)) || *self.closed.borrow() {
                *events = None;
            }
            result
        })?;
        next.map(|event| event_to_py(py, event)).transpose()
    }
    #[getter]
    fn direct_path(&self) -> Option<&'static str> {
        self.telemetry.lock().ok().and_then(|s| s.direct_path)
    }
    #[getter]
    fn fell_back_inline(&self) -> bool {
        self.telemetry
            .lock()
            .ok()
            .is_some_and(|s| s.fell_back_inline)
    }
    #[getter]
    fn fallback_from_job_id(&self) -> Option<String> {
        self.telemetry
            .lock()
            .ok()
            .and_then(|s| s.fallback_from_job_id.clone())
    }
    #[getter]
    fn p2p_bytes_in(&self) -> u64 {
        self.telemetry.lock().ok().map_or(0, |s| s.p2p_bytes_in)
    }
    #[getter]
    fn p2p_bytes_out(&self) -> u64 {
        self.telemetry.lock().ok().map_or(0, |s| s.p2p_bytes_out)
    }
    /// Release the HTTP/2 response immediately; Invoke then cancels its job.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        #[cfg(feature = "direct")]
        if let Some(cancel) = &self.direct_cancel {
            cancel.cancel();
        }
        close_events(py, &self.events, &self.closed, &self.telemetry)
    }
}

fn non_empty_map<K, V>(v: &Bound<'_, PyAny>) -> PyResult<HashMap<K, V>>
where
    for<'py> HashMap<K, V>: FromPyObjectOwned<'py>,
{
    if v.cast::<PyDict>().is_ok_and(|d| d.is_empty()) {
        return Ok(HashMap::new());
    }
    v.extract().map_err(Into::into)
}

fn parse_spec(dict: &Bound<'_, PyDict>) -> PyResult<v2::JobSpec> {
    let mut demand = v2::Demand::default();
    let mut policy = v2::ExecutionPolicy {
        durability: v2::Durability::Durable as i32,
        ..Default::default()
    };
    let mut inputs = Vec::new();
    let mut params = Vec::new();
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
        params: params.into(),
        metadata,
        policy: Some(policy),
    })
}

pub(crate) fn objects_from_py(objects: &Bound<'_, PyAny>) -> PyResult<Vec<v2::Object>> {
    let mut out = Vec::with_capacity(objects.len().unwrap_or(0));
    for item in objects.try_iter()? {
        let object: PyObjectRef = item?.extract()?;
        let body = match (object.inline, object.uri) {
            (Some(data), None) => v2::object::Body::Inline(data.into()),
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
            metadata: object.metadata.unwrap_or_default(),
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
                dict.set_item(intern!(py, "inline"), PyBytes::new(py, data))?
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
    let dict = PyDict::new(py);
    dict.set_item(intern!(py, "job_id"), job.job_id)?;
    dict.set_item(intern!(py, "namespace"), job.namespace)?;
    dict.set_item(intern!(py, "state"), state_name(py, job.state))?;
    dict.set_item(
        intern!(py, "durability"),
        if job.durability == v2::Durability::Durable as i32 {
            intern!(py, "durable")
        } else {
            intern!(py, "ephemeral")
        },
    )?;
    dict.set_item(intern!(py, "interface"), job.interface)?;
    dict.set_item(intern!(py, "attempt_count"), job.attempt_count)?;
    dict.set_item(intern!(py, "current_attempt_id"), job.current_attempt_id)?;
    dict.set_item(intern!(py, "current_worker_id"), job.current_worker_id)?;
    dict.set_item(intern!(py, "created_at_ms"), job.created_at_ms)?;
    dict.set_item(intern!(py, "updated_at_ms"), job.updated_at_ms)?;
    dict.set_item(intern!(py, "outputs"), objects_to_py(py, &job.outputs)?)?;
    dict.set_item(intern!(py, "metadata"), metadata_to_py(py, &job.metadata)?)?;
    dict.set_item(intern!(py, "spec_hash"), job.spec_hash)?;
    dict.set_item(
        intern!(py, "error"),
        job.error.map(|info| error_to_py(py, info)).transpose()?,
    )?;
    Ok(dict.unbind())
}

fn event_to_py(py: Python<'_>, event: v2::ExecutionEvent) -> PyResult<Py<PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item(intern!(py, "job_id"), event.job_id)?;
    dict.set_item(intern!(py, "sequence"), event.sequence)?;
    dict.set_item(intern!(py, "attempt_id"), event.attempt_id)?;
    dict.set_item(intern!(py, "at_ms"), event.at_ms)?;
    let kind_key = intern!(py, "type");
    match event.event {
        Some(v2::execution_event::Event::Accepted(_)) => {
            dict.set_item(kind_key, intern!(py, "accepted"))?
        }
        Some(v2::execution_event::Event::Assigned(assignment)) => {
            dict.set_item(kind_key, intern!(py, "assigned"))?;
            dict.set_item(intern!(py, "worker_id"), assignment.worker_id)?;
            dict.set_item(intern!(py, "attempt_number"), assignment.attempt_number)?;
        }
        Some(v2::execution_event::Event::Output(output)) => {
            dict.set_item(kind_key, intern!(py, "output"))?;
            dict.set_item(intern!(py, "data"), PyBytes::new(py, &output.data))?;
            dict.set_item(
                intern!(py, "metadata"),
                metadata_to_py(py, &output.metadata)?,
            )?;
            dict.set_item(intern!(py, "progress"), output.progress)?;
        }
        Some(v2::execution_event::Event::AttemptRestarted(restart)) => {
            dict.set_item(kind_key, intern!(py, "attempt_restarted"))?;
            dict.set_item(
                intern!(py, "previous_attempt_id"),
                restart.previous_attempt_id,
            )?;
            dict.set_item(
                intern!(py, "error"),
                restart
                    .reason
                    .map(|info| error_to_py(py, info))
                    .transpose()?,
            )?;
        }
        Some(v2::execution_event::Event::Finished(finish)) => {
            dict.set_item(kind_key, intern!(py, "finished"))?;
            dict.set_item(intern!(py, "state"), state_name(py, finish.state))?;
            dict.set_item(intern!(py, "outputs"), objects_to_py(py, &finish.outputs)?)?;
            dict.set_item(
                intern!(py, "error"),
                finish.error.map(|info| error_to_py(py, info)).transpose()?,
            )?;
        }
        None => return Err(PyRuntimeError::new_err("execution event has no body")),
    }
    Ok(dict.unbind())
}

fn error_to_py(py: Python<'_>, info: v2::ErrorInfo) -> PyResult<Py<PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item(intern!(py, "code"), info.code)?;
    dict.set_item(intern!(py, "message"), info.message)?;
    dict.set_item(intern!(py, "retryable"), info.retryable)?;
    Ok(dict.unbind())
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
pub(crate) fn error(error: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(error.to_string())
}
