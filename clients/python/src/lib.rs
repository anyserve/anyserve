mod direct;
mod execution;
mod session;

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyString};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::watch;

pyo3::create_exception!(_native, RpcError, PyRuntimeError);
pyo3::create_exception!(_native, DirectTransferError, PyRuntimeError);

pub(crate) type SharedRuntime = Arc<Runtime>;

static SHARED_RUNTIME: Mutex<Option<(u32, SharedRuntime)>> = Mutex::new(None);

macro_rules! py_set {
    ($dict:expr, $py:expr, $($k:literal => $v:expr),* $(,)?) => {{
        $($dict.set_item(pyo3::intern!($py, $k), $v)?;)*
    }};
}
pub(crate) use py_set;

macro_rules! py_dict {
    ($py:expr, $($k:literal => $v:expr),* $(,)?) => {{
        let d = pyo3::types::PyDict::new($py);
        crate::py_set!(d, $py, $($k => $v),*);
        Ok::<_, pyo3::PyErr>(d.unbind())
    }};
}
pub(crate) use py_dict;

macro_rules! direct_only {
    ($($unused:expr),* ; $body:expr) => {{
        #[cfg(feature = "direct")]
        { $body }
        #[cfg(not(feature = "direct"))]
        {
            let _ = ($($unused,)*);
            Err(crate::no_direct_err())
        }
    }};
}
pub(crate) use direct_only;

pub(crate) struct PyObjectRef {
    pub(crate) inline: Option<Bytes>,
    pub(crate) uri: Option<String>,
    pub(crate) metadata: Option<HashMap<String, String>>,
}

impl<'a, 'py> FromPyObject<'a, 'py> for PyObjectRef {
    type Error = PyErr;

    fn extract(object: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        let mut out = Self {
            inline: None,
            uri: None,
            metadata: None,
        };
        for (k, v) in object.cast::<PyDict>()?.iter() {
            if v.is_none() {
                continue;
            }
            let Ok(key) = k.cast::<PyString>() else {
                continue;
            };
            match key.to_str()? {
                "inline" => out.inline = Some(extract_bytes(v.as_borrowed())?),
                "uri" => out.uri = Some(v.extract()?),
                "metadata" if !v.cast::<PyDict>().is_ok_and(|d| d.is_empty()) => {
                    out.metadata = Some(v.extract()?);
                }
                _ => {}
            }
        }
        Ok(out)
    }
}

pub(crate) fn extract_bytes(value: Borrowed<'_, '_, PyAny>) -> PyResult<Bytes> {
    if let Ok(b) = value.cast::<PyBytes>() {
        return Ok(Bytes::copy_from_slice(b.as_bytes()));
    }
    value.extract::<Vec<u8>>().map(Bytes::from)
}

pub(crate) fn non_empty_map<K, V>(v: &Bound<'_, PyAny>) -> PyResult<HashMap<K, V>>
where
    for<'py> HashMap<K, V>: FromPyObjectOwned<'py>,
{
    if v.cast::<PyDict>().is_ok_and(|d| d.is_empty()) {
        return Ok(HashMap::new());
    }
    v.extract().map_err(Into::into)
}

pub(crate) fn metadata_to_py<'py>(
    py: Python<'py>,
    map: &HashMap<String, String>,
) -> PyResult<Bound<'py, PyDict>> {
    if map.is_empty() {
        Ok(PyDict::new(py))
    } else {
        Ok(map.into_pyobject(py)?)
    }
}

pub(crate) fn resolve_env(value: Option<String>, env_key: &str) -> Option<String> {
    value.or_else(|| std::env::var(env_key).ok())
}

pub(crate) fn shared_runtime() -> PyResult<SharedRuntime> {
    let pid = std::process::id();
    let mut guard = lock(&SHARED_RUNTIME, "shared runtime")?;
    if let Some((cached_pid, rt)) = guard.as_ref() {
        if *cached_pid == pid {
            return Ok(Arc::clone(rt));
        }
        // Leak parent's Tokio runtime in forked child to avoid deadlocking on dead threads.
        if let Some((_, old_rt)) = guard.take() {
            std::mem::forget(old_rt);
        }
    }
    let rt = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map(Arc::new)
        .map_err(|err| error(format!("create tokio runtime: {err}")))?;
    *guard = Some((pid, Arc::clone(&rt)));
    Ok(rt)
}

pub(crate) fn lock<'a, T>(mutex: &'a Mutex<T>, what: &str) -> PyResult<MutexGuard<'a, T>> {
    mutex
        .lock()
        .map_err(|_| PyRuntimeError::new_err(format!("{what} lock poisoned")))
}

pub(crate) fn error(err: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(err.to_string())
}

#[cfg(not(feature = "direct"))]
pub(crate) fn no_direct_err() -> PyErr {
    PyRuntimeError::new_err("anyserve._native was built without the 'direct' feature")
}

pub(crate) fn err_with_attr<T: for<'py> IntoPyObject<'py>>(
    err: PyErr,
    name: &str,
    val: T,
) -> PyErr {
    Python::attach(|py| {
        let _ = err.value(py).setattr(name, val);
    });
    err
}

pub(crate) fn status_error(status: tonic::Status) -> PyErr {
    err_with_attr(
        RpcError::new_err(status.message().to_owned()),
        "status_code",
        status.code() as i32,
    )
}

pub(crate) fn connection_error(err: anyhow::Error) -> PyErr {
    match err.downcast_ref::<tonic::Status>() {
        Some(status) => status_error(status.clone()),
        None => error(err),
    }
}

pub(crate) async fn select_cancel<T>(
    cancelled: &mut watch::Receiver<bool>,
    reason: &str,
    fut: impl Future<Output = PyResult<T>>,
) -> PyResult<T> {
    if *cancelled.borrow_and_update() {
        return Err(error(reason));
    }
    tokio::select! {
        biased;
        res = fut => res,
        _ = wait_true(cancelled) => Err(error(reason)),
    }
}

async fn wait_true(flag: &mut watch::Receiver<bool>) {
    while !*flag.borrow_and_update() {
        if flag.changed().await.is_err() {
            return;
        }
    }
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("RpcError", m.py().get_type::<RpcError>())?;
    m.add(
        "DirectTransferError",
        m.py().get_type::<DirectTransferError>(),
    )?;
    m.add_class::<direct::DirectEndpointHandle>()?;
    m.add_class::<execution::ExecutionTransport>()?;
    m.add_class::<execution::ExecutionEvents>()?;
    m.add_class::<session::WorkerConnection>()?;
    m.add_class::<session::Assignment>()?;
    m.add_class::<session::WorkerAttempt>()?;
    Ok(())
}
