//! PyO3 bindings for the `iroh` P2P direct data plane.

#[cfg(feature = "direct")]
use std::{
    fmt::Display,
    net::SocketAddr,
    path::PathBuf,
    str::FromStr,
    sync::{Arc, Mutex},
    time::Duration,
};

#[cfg(feature = "direct")]
use anyserve_client::direct::{
    DirectCancel, DirectConfig, DirectEndpoint, DirectEndpointInfo, DirectError, EndpointAddr,
    EndpointId, RelayUrl, TransportAddr, generate_or_load_endpoint_id, load_endpoint_id,
};
#[cfg(feature = "direct")]
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyDict;
#[cfg(feature = "direct")]
use pyo3::types::{PyBool, PyString};

use crate::direct_only;
#[cfg(feature = "direct")]
use crate::{SharedRuntime, err_with_attr, lock, py_dict, shared_runtime};

#[cfg(feature = "direct")]
pub(crate) enum DirectOption {
    Config(Box<DirectConfig>),
    Endpoint(Arc<DirectEndpoint>),
}

#[cfg(feature = "direct")]
pub(crate) fn direct_error_to_py(err: DirectError) -> PyErr {
    err_with_attr(
        crate::DirectTransferError::new_err(err.to_string()),
        "code",
        err.error_code(),
    )
}

#[cfg(feature = "direct")]
pub(crate) fn direct_status_to_py(
    py: Python<'_>,
    info: DirectEndpointInfo,
) -> PyResult<Py<PyDict>> {
    let addrs: Vec<String> = info.direct_addrs.iter().map(ToString::to_string).collect();
    py_dict!(
        py,
        "endpoint_id" => info.endpoint_id.to_string(),
        "direct_addrs" => addrs,
        "relay_urls" => info.relay_urls,
        "pooled_connections" => info.pooled_connections,
        "staged_inputs" => info.staged_inputs,
        "cached_outputs" => info.cached_outputs,
        "cached_output_bytes" => info.cached_output_bytes,
        "pending_streams" => info.pending_streams,
    )
}

#[cfg(feature = "direct")]
fn parse_str<T: FromStr>(raw: &str, label: &str) -> PyResult<T>
where
    T::Err: Display,
{
    raw.trim()
        .parse()
        .map_err(|e| PyValueError::new_err(format!("invalid {label} '{raw}': {e}")))
}

#[cfg(feature = "direct")]
fn trim_opt(v: &Bound<'_, PyAny>) -> PyResult<Option<String>> {
    let s: String = v.extract()?;
    let t = s.trim();
    Ok((!t.is_empty()).then(|| t.to_owned()))
}

#[cfg(feature = "direct")]
fn extract_path(v: &Bound<'_, PyAny>) -> PyResult<PathBuf> {
    let path: PathBuf = v.extract()?;
    match path.to_str() {
        Some(s) if s.trim() != s => Ok(PathBuf::from(s.trim())),
        _ => Ok(path),
    }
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
                cfg.relay_url = trim_opt(&v)?;
                explicit_relay_url = true;
            }
            "relay_urls" => {
                if !explicit_relay_url {
                    let urls: Vec<String> = v.extract()?;
                    let joined: Vec<&str> = urls
                        .iter()
                        .map(|s| s.trim())
                        .filter(|s| !s.is_empty())
                        .collect();
                    cfg.relay_url = (!joined.is_empty()).then(|| joined.join(","));
                }
            }
            "relay_auth_token" => cfg.relay_auth_token = trim_opt(&v)?,
            "disable_relays" => cfg.disable_relays = v.extract()?,
            "bind_addr" => cfg.bind_addr = Some(parse_str(&v.extract::<String>()?, "bind_addr")?),
            "secret_key_path" => {
                let p = extract_path(&v)?;
                if !p.as_os_str().is_empty() {
                    cfg.secret_key_path = Some(p);
                }
            }
            "allowed_peers" => {
                let raw: Vec<String> = v.extract()?;
                cfg.allowed_peers = Some(
                    raw.iter()
                        .map(|s| parse_str(s, "allowed_peers EndpointId"))
                        .collect::<PyResult<Vec<_>>>()?,
                );
            }
            "advertise_direct_addrs" => cfg.advertise_direct_addrs = v.extract()?,
            "threshold_bytes" => cfg.threshold_bytes = v.extract()?,
            "inline_fallback_limit_bytes" => cfg.inline_fallback_limit_bytes = v.extract()?,
            "upgrade_window_ms" => cfg.upgrade_window = Duration::from_millis(v.extract()?),
            "idle_timeout_ms" => cfg.idle_timeout = Duration::from_millis(v.extract()?),
            "input_token_ttl_secs" => cfg.input_token_ttl = Duration::from_secs(v.extract()?),
            "output_cache_max_bytes" => cfg.output_cache_max_bytes = v.extract()?,
            "output_cache_ttl_secs" => cfg.output_cache_ttl = Duration::from_secs(v.extract()?),
            "max_concurrent_connections" => cfg.max_concurrent_connections = v.extract()?,
            "max_pooled_connections" => cfg.max_pooled_connections = v.extract()?,
            "max_streams_per_connection" => cfg.max_streams_per_connection = v.extract()?,
            "max_concurrent_fetches_per_token" => {
                cfg.max_concurrent_fetches_per_token = v.extract()?
            }
            "max_object_bytes" => cfg.max_object_bytes = v.extract()?,
            "max_pending_streams" => cfg.max_pending_streams = v.extract()?,
            "stream_rendezvous_ttl_secs" => {
                cfg.stream_rendezvous_ttl = Duration::from_secs(v.extract()?)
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
    let Some(value) = obj.filter(|v| !v.is_none()) else {
        return Ok(None);
    };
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
    let Some(value) = obj.filter(|v| !v.is_none()) else {
        return Ok(());
    };
    if value.extract::<bool>().is_ok_and(|flag| !flag) {
        return Ok(());
    }
    Err(crate::no_direct_err())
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
        lock(&self.endpoint, "direct endpoint")?
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err("direct endpoint is closed"))
    }
}

#[pymethods]
impl DirectEndpointHandle {
    #[new]
    #[pyo3(signature = (config=None))]
    fn new(py: Python<'_>, config: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        direct_only!(py, config; {
            let cfg = match parse_direct_option(config)? {
                None => DirectConfig::default(),
                Some(DirectOption::Config(cfg)) => *cfg,
                Some(DirectOption::Endpoint(ep)) => {
                    return Ok(Self {
                        runtime: shared_runtime()?,
                        endpoint: Mutex::new(Some(ep)),
                    });
                }
            };
            py.detach(move || {
                let runtime = shared_runtime()?;
                let ep = runtime.block_on(DirectEndpoint::bind(cfg)).map_err(direct_error_to_py)?;
                Ok(Self { runtime, endpoint: Mutex::new(Some(ep)) })
            })
        })
    }

    #[getter]
    fn endpoint_id(&self) -> PyResult<String> {
        direct_only!(; Ok(self.endpoint()?.id().to_string()))
    }

    fn status(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        direct_only!(py; {
            let ep = self.endpoint()?;
            let info = py.detach(|| ep.status());
            direct_status_to_py(py, info)
        })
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
        direct_only!(py, peer_id, addrs, relay_urls, timeout_secs; {
            if !timeout_secs.is_finite() || timeout_secs <= 0.0 {
                return Err(PyValueError::new_err("timeout_secs must be finite and positive"));
            }
            let parsed_peer: EndpointId = parse_str(&peer_id, "peer_id")?;
            let mut transport_addrs = Vec::new();
            for raw in addrs.unwrap_or_default() {
                transport_addrs.push(TransportAddr::Ip(parse_str::<SocketAddr>(&raw, "peer address")?));
            }
            for raw in relay_urls.unwrap_or_default() {
                transport_addrs.push(TransportAddr::Relay(parse_str::<RelayUrl>(&raw, "relay URL")?));
            }
            let ep = self.endpoint()?;
            if transport_addrs.is_empty()
                && !ep.config().disable_relays
                && let Some(ref raw_relays) = ep.config().relay_url
            {
                transport_addrs.extend(
                    raw_relays
                        .split(',')
                        .map(str::trim)
                        .filter_map(|s| (!s.is_empty()).then(|| s.parse::<RelayUrl>().ok()).flatten())
                        .map(TransportAddr::Relay),
                );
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
            py_dict!(
                py,
                "peer_id" => report.peer_id.to_string(),
                "path" => report.path.as_str(),
                "rtt_ms" => report.rtt.as_secs_f64() * 1000.0,
            )
        })
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        #[cfg(feature = "direct")]
        if let Some(ep) = lock(&self.endpoint, "direct endpoint")?.take() {
            py.detach(|| self.runtime.block_on(ep.close()));
        }
        #[cfg(not(feature = "direct"))]
        let _ = py;
        Ok(())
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
        direct_only!(path, force; {
            let key_path = extract_path(path)?;
            if force && key_path.exists() {
                std::fs::remove_file(&key_path).map_err(|e| {
                    PyRuntimeError::new_err(format!("failed to overwrite '{}': {e}", key_path.display()))
                })?;
            }
            Ok(generate_or_load_endpoint_id(&key_path).map_err(direct_error_to_py)?.to_string())
        })
    }

    #[staticmethod]
    fn load_id(path: &Bound<'_, PyAny>) -> PyResult<String> {
        direct_only!(path; {
            let key_path = extract_path(path)?;
            Ok(load_endpoint_id(&key_path).map_err(direct_error_to_py)?.to_string())
        })
    }
}
