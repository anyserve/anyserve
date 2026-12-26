//! PyO3 bindings for the `iroh` P2P direct data plane (`DirectEndpointHandle` & config parsing).

#[cfg(feature = "direct")]
use std::net::SocketAddr;
#[cfg(feature = "direct")]
use std::path::PathBuf;
#[cfg(feature = "direct")]
use std::sync::{Arc, Mutex};
#[cfg(feature = "direct")]
use std::time::Duration;

#[cfg(feature = "direct")]
use anyserve_client::direct::{
    DirectCancel, DirectConfig, DirectEndpoint, DirectEndpointInfo, DirectError, EndpointAddr,
    EndpointId, RelayUrl, TransportAddr, generate_or_load_endpoint_id, load_endpoint_id,
};
use pyo3::exceptions::PyRuntimeError;
#[cfg(feature = "direct")]
use pyo3::exceptions::{PyTypeError, PyValueError};
#[cfg(feature = "direct")]
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::PyDict;
#[cfg(feature = "direct")]
use pyo3::types::{PyBool, PyList, PyString};

#[cfg(feature = "direct")]
use crate::{SharedRuntime, shared_runtime};

#[cfg(feature = "direct")]
pub(crate) enum DirectOption {
    Config(Box<DirectConfig>),
    Endpoint(Arc<DirectEndpoint>),
}

#[cfg(feature = "direct")]
pub(crate) fn direct_error_to_py(err: DirectError) -> PyErr {
    let code = err.error_code();
    let py_err = crate::DirectTransferError::new_err(err.to_string());
    Python::attach(|py| {
        let _ = py_err.value(py).setattr("code", code);
    });
    py_err
}

#[cfg(feature = "direct")]
pub(crate) fn direct_status_to_py(
    py: Python<'_>,
    info: DirectEndpointInfo,
) -> PyResult<Py<PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item(intern!(py, "endpoint_id"), info.endpoint_id.to_string())?;
    let addrs: Vec<String> = info
        .direct_addrs
        .into_iter()
        .map(|a| a.to_string())
        .collect();
    dict.set_item(intern!(py, "direct_addrs"), addrs)?;
    dict.set_item(intern!(py, "relay_urls"), info.relay_urls)?;
    dict.set_item(intern!(py, "pooled_connections"), info.pooled_connections)?;
    dict.set_item(intern!(py, "staged_inputs"), info.staged_inputs)?;
    dict.set_item(intern!(py, "cached_outputs"), info.cached_outputs)?;
    dict.set_item(intern!(py, "cached_output_bytes"), info.cached_output_bytes)?;
    dict.set_item(intern!(py, "pending_streams"), info.pending_streams)?;
    Ok(dict.unbind())
}

#[cfg(feature = "direct")]
fn parse_config_dict(dict: &Bound<'_, PyDict>) -> PyResult<DirectConfig> {
    let mut cfg = DirectConfig::default();
    let mut explicit_relay_url = false;
    for (k, v) in dict.iter() {
        if v.is_none() {
            continue;
        }
        let Ok(key) = k.cast::<PyString>() else {
            continue;
        };
        match key.to_str()? {
            "relay_url" => {
                let raw: String = v.extract()?;
                let trimmed = raw.trim().to_owned();
                cfg.relay_url = (!trimmed.is_empty()).then_some(trimmed);
                explicit_relay_url = true;
            }
            "relay_urls" => {
                if !explicit_relay_url {
                    let urls: Vec<String> = v.extract()?;
                    let cleaned: Vec<String> = urls
                        .into_iter()
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                        .collect();
                    cfg.relay_url = (!cleaned.is_empty()).then(|| cleaned.join(","));
                }
            }
            "relay_auth_token" => {
                let raw: String = v.extract()?;
                let trimmed = raw.trim().to_owned();
                cfg.relay_auth_token = (!trimmed.is_empty()).then_some(trimmed);
            }
            "disable_relays" => cfg.disable_relays = v.extract()?,
            "bind_addr" => {
                let raw: String = v.extract()?;
                let addr: SocketAddr = raw.trim().parse().map_err(|err| {
                    PyValueError::new_err(format!("invalid bind_addr '{raw}': {err}"))
                })?;
                cfg.bind_addr = Some(addr);
            }
            "secret_key_path" => {
                let raw: String = if v.hasattr("__fspath__")? {
                    v.call_method0("__fspath__")?.extract()?
                } else {
                    v.extract()?
                };
                let trimmed = raw.trim();
                if !trimmed.is_empty() {
                    cfg.secret_key_path = Some(PathBuf::from(trimmed));
                }
            }
            "allowed_peers" => {
                let raw_peers: Vec<String> = v.extract()?;
                let mut peers = Vec::with_capacity(raw_peers.len());
                for raw in raw_peers {
                    let id: EndpointId = raw.trim().parse().map_err(|err| {
                        PyValueError::new_err(format!(
                            "invalid allowed_peers EndpointId '{raw}': {err}"
                        ))
                    })?;
                    peers.push(id);
                }
                cfg.allowed_peers = Some(peers);
            }
            "advertise_direct_addrs" => cfg.advertise_direct_addrs = v.extract()?,
            "threshold_bytes" => cfg.threshold_bytes = v.extract()?,
            "inline_fallback_limit_bytes" => cfg.inline_fallback_limit_bytes = v.extract()?,
            "upgrade_window_ms" => {
                let ms: u64 = v.extract()?;
                cfg.upgrade_window = Duration::from_millis(ms);
            }
            "idle_timeout_ms" => {
                let ms: u64 = v.extract()?;
                cfg.idle_timeout = Duration::from_millis(ms);
            }
            "input_token_ttl_secs" => {
                let secs: u64 = v.extract()?;
                cfg.input_token_ttl = Duration::from_secs(secs);
            }
            "output_cache_max_bytes" => cfg.output_cache_max_bytes = v.extract()?,
            "output_cache_ttl_secs" => {
                let secs: u64 = v.extract()?;
                cfg.output_cache_ttl = Duration::from_secs(secs);
            }
            "max_concurrent_connections" => cfg.max_concurrent_connections = v.extract()?,
            "max_pooled_connections" => cfg.max_pooled_connections = v.extract()?,
            "max_streams_per_connection" => cfg.max_streams_per_connection = v.extract()?,
            "max_concurrent_fetches_per_token" => {
                cfg.max_concurrent_fetches_per_token = v.extract()?;
            }
            "max_object_bytes" => cfg.max_object_bytes = v.extract()?,
            "max_pending_streams" => cfg.max_pending_streams = v.extract()?,
            "stream_rendezvous_ttl_secs" => {
                let secs: u64 = v.extract()?;
                cfg.stream_rendezvous_ttl = Duration::from_secs(secs);
            }
            "max_stream_frame_bytes" => cfg.max_stream_frame_bytes = v.extract()?,
            "fallback_to_relay" => cfg.fallback_to_relay = v.extract()?,
            other => {
                return Err(PyValueError::new_err(format!(
                    "unsupported direct config field '{other}'"
                )));
            }
        }
    }
    Ok(cfg)
}

#[cfg(feature = "direct")]
pub(crate) fn parse_direct_option(
    obj: Option<&Bound<'_, PyAny>>,
) -> PyResult<Option<DirectOption>> {
    let Some(value) = obj else {
        return Ok(None);
    };
    if value.is_none() {
        return Ok(None);
    }
    if let Ok(flag) = value.cast::<PyBool>() {
        return Ok(flag.is_true().then(|| DirectOption::Config(Box::default())));
    }
    if let Ok(handle) = value.extract::<PyRef<'_, DirectEndpointHandle>>() {
        return Ok(Some(DirectOption::Endpoint(handle.endpoint()?)));
    }
    if let Ok(dict) = value.cast::<PyDict>() {
        return Ok(Some(DirectOption::Config(Box::new(parse_config_dict(
            dict,
        )?))));
    }
    if value.hasattr("to_native_dict")? {
        let converted = value.call_method0("to_native_dict")?;
        let dict = converted
            .cast::<PyDict>()
            .map_err(|_| PyTypeError::new_err("direct.to_native_dict() must return a dict"))?;
        return Ok(Some(DirectOption::Config(Box::new(parse_config_dict(
            dict,
        )?))));
    }
    Err(PyTypeError::new_err(
        "direct must be a bool, DirectConfig, DirectEndpoint, dict, or None",
    ))
}

#[cfg(not(feature = "direct"))]
pub(crate) fn ensure_direct_not_requested(obj: Option<&Bound<'_, PyAny>>) -> PyResult<()> {
    let Some(value) = obj else {
        return Ok(());
    };
    if value.is_none() {
        return Ok(());
    }
    if let Ok(flag) = value.extract::<bool>()
        && !flag
    {
        return Ok(());
    }
    Err(PyRuntimeError::new_err(
        "anyserve._native was built without the 'direct' feature",
    ))
}

#[pyclass(module = "anyserve._native")]
pub struct DirectEndpointHandle {
    #[cfg(feature = "direct")]
    runtime: SharedRuntime,
    #[cfg(feature = "direct")]
    endpoint: Mutex<Option<Arc<DirectEndpoint>>>,
}

#[cfg(feature = "direct")]
impl DirectEndpointHandle {
    pub(crate) fn endpoint(&self) -> PyResult<Arc<DirectEndpoint>> {
        self.endpoint
            .lock()
            .map_err(|_| PyRuntimeError::new_err("direct endpoint lock poisoned"))?
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err("direct endpoint is closed"))
    }
}

#[pymethods]
impl DirectEndpointHandle {
    #[new]
    #[pyo3(signature = (config=None))]
    fn new(py: Python<'_>, config: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        #[cfg(feature = "direct")]
        {
            let cfg = match parse_direct_option(config)? {
                None => DirectConfig::default(),
                Some(DirectOption::Config(cfg)) => *cfg,
                Some(DirectOption::Endpoint(ep)) => {
                    let runtime = shared_runtime().map_err(crate::execution::error)?;
                    return Ok(Self {
                        runtime,
                        endpoint: Mutex::new(Some(ep)),
                    });
                }
            };
            py.detach(move || {
                let runtime = shared_runtime().map_err(crate::execution::error)?;
                let endpoint = runtime
                    .block_on(DirectEndpoint::bind(cfg))
                    .map_err(direct_error_to_py)?;
                Ok(Self {
                    runtime,
                    endpoint: Mutex::new(Some(endpoint)),
                })
            })
        }
        #[cfg(not(feature = "direct"))]
        {
            let _ = (py, config);
            Err(PyRuntimeError::new_err(
                "anyserve._native was built without the 'direct' feature",
            ))
        }
    }

    #[getter]
    fn endpoint_id(&self) -> PyResult<String> {
        #[cfg(feature = "direct")]
        {
            Ok(self.endpoint()?.id().to_string())
        }
        #[cfg(not(feature = "direct"))]
        {
            Err(PyRuntimeError::new_err(
                "anyserve._native was built without the 'direct' feature",
            ))
        }
    }

    fn status(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        #[cfg(feature = "direct")]
        {
            let ep = self.endpoint()?;
            let info = py.detach(|| ep.status());
            direct_status_to_py(py, info)
        }
        #[cfg(not(feature = "direct"))]
        {
            let _ = py;
            Err(PyRuntimeError::new_err(
                "anyserve._native was built without the 'direct' feature",
            ))
        }
    }

    #[pyo3(signature = (peer_id, addrs=None, relay_urls=None, timeout_secs=10.0))]
    fn ping_peer(
        &self,
        py: Python<'_>,
        peer_id: String,
        addrs: Option<Vec<String>>,
        relay_urls: Option<Vec<String>>,
        timeout_secs: f64,
    ) -> PyResult<Py<PyDict>> {
        #[cfg(feature = "direct")]
        {
            if !timeout_secs.is_finite() || timeout_secs <= 0.0 {
                return Err(PyValueError::new_err(
                    "timeout_secs must be finite and positive",
                ));
            }
            let parsed_peer: EndpointId = peer_id.trim().parse().map_err(|err| {
                PyValueError::new_err(format!("invalid peer_id '{peer_id}': {err}"))
            })?;
            let mut transport_addrs = Vec::new();
            for raw in addrs.unwrap_or_default() {
                let addr: SocketAddr = raw.trim().parse().map_err(|err| {
                    PyValueError::new_err(format!("invalid peer address '{raw}': {err}"))
                })?;
                transport_addrs.push(TransportAddr::Ip(addr));
            }
            for raw in relay_urls.unwrap_or_default() {
                let url: RelayUrl = raw.trim().parse().map_err(|err| {
                    PyValueError::new_err(format!("invalid relay URL '{raw}': {err}"))
                })?;
                transport_addrs.push(TransportAddr::Relay(url));
            }
            let ep = self.endpoint()?;
            if transport_addrs.is_empty()
                && !ep.config().disable_relays
                && let Some(ref raw_relays) = ep.config().relay_url
            {
                for raw in raw_relays
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    if let Ok(url) = raw.parse::<RelayUrl>() {
                        transport_addrs.push(TransportAddr::Relay(url));
                    }
                }
            }
            let target = EndpointAddr::from_parts(parsed_peer, transport_addrs);
            let timeout = Duration::from_secs_f64(timeout_secs);
            let report = py.detach(|| {
                let cancel = DirectCancel::new();
                self.runtime.block_on(async {
                    tokio::time::timeout(timeout, ep.ping_peer(target, &cancel))
                        .await
                        .map_err(|_| PyRuntimeError::new_err("direct ping timed out"))?
                        .map_err(direct_error_to_py)
                })
            })?;
            let dict = PyDict::new(py);
            dict.set_item(intern!(py, "peer_id"), report.peer_id.to_string())?;
            dict.set_item(intern!(py, "path"), report.path.as_str())?;
            dict.set_item(intern!(py, "rtt_ms"), report.rtt.as_secs_f64() * 1000.0)?;
            Ok(dict.unbind())
        }
        #[cfg(not(feature = "direct"))]
        {
            let _ = (py, peer_id, addrs, relay_urls, timeout_secs);
            Err(PyRuntimeError::new_err(
                "anyserve._native was built without the 'direct' feature",
            ))
        }
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        #[cfg(feature = "direct")]
        {
            let ep = self
                .endpoint
                .lock()
                .map_err(|_| PyRuntimeError::new_err("direct endpoint lock poisoned"))?
                .take();
            if let Some(ep) = ep {
                py.detach(|| self.runtime.block_on(ep.close()));
            }
            Ok(())
        }
        #[cfg(not(feature = "direct"))]
        {
            let _ = py;
            Ok(())
        }
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (_exc_type=None, _exc=None, _tb=None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc: Option<&Bound<'_, PyAny>>,
        _tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        self.close(py)?;
        Ok(false)
    }

    #[staticmethod]
    #[pyo3(signature = (path, force=false))]
    fn keygen(path: &Bound<'_, PyAny>, force: bool) -> PyResult<String> {
        #[cfg(feature = "direct")]
        {
            let raw: String = if path.hasattr("__fspath__")? {
                path.call_method0("__fspath__")?.extract()?
            } else {
                path.extract()?
            };
            let key_path = std::path::Path::new(&raw);
            if force && key_path.exists() {
                std::fs::remove_file(key_path).map_err(|err| {
                    PyRuntimeError::new_err(format!("failed to overwrite '{raw}': {err}"))
                })?;
            }
            let id = generate_or_load_endpoint_id(key_path).map_err(direct_error_to_py)?;
            Ok(id.to_string())
        }
        #[cfg(not(feature = "direct"))]
        {
            let _ = (path, force);
            Err(PyRuntimeError::new_err(
                "anyserve._native was built without the 'direct' feature",
            ))
        }
    }

    #[staticmethod]
    fn load_id(path: &Bound<'_, PyAny>) -> PyResult<String> {
        #[cfg(feature = "direct")]
        {
            let raw: String = if path.hasattr("__fspath__")? {
                path.call_method0("__fspath__")?.extract()?
            } else {
                path.extract()?
            };
            let id = load_endpoint_id(std::path::Path::new(&raw)).map_err(direct_error_to_py)?;
            Ok(id.to_string())
        }
        #[cfg(not(feature = "direct"))]
        {
            let _ = path;
            Err(PyRuntimeError::new_err(
                "anyserve._native was built without the 'direct' feature",
            ))
        }
    }
}

#[cfg(feature = "direct")]
#[allow(dead_code)]
pub(crate) fn output_reports_to_py(
    py: Python<'_>,
    reports: &[anyserve_client::direct::DirectTransferReport],
) -> PyResult<Py<PyList>> {
    let list = PyList::empty(py);
    for r in reports {
        let dict = PyDict::new(py);
        dict.set_item(intern!(py, "path"), r.path.as_str())?;
        dict.set_item(intern!(py, "bytes"), r.bytes)?;
        dict.set_item(intern!(py, "sha256"), &r.sha256)?;
        list.append(dict)?;
    }
    Ok(list.unbind())
}
