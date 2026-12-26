use std::collections::{BTreeMap, HashMap, VecDeque};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tonic::Status;

use super::{AttemptClient, AttemptLink, JitteredBackoff, RpcStream, v2};

/// One attempt's ordered data path with a byte window shared by frames/results.
/// The control session runs independently while this object waits on a slow reader.
pub struct Attempt {
    send: Option<mpsc::Sender<v2::AttemptUp>>,
    events: RpcStream<v2::AttemptDown>,
    heartbeat_timeout: Duration,
    chunk_bytes: usize,
    window_bytes: usize,
    next_sequence: u64,
    unacked: VecDeque<(u64, usize)>,
    frame_bytes: usize,
    result_sent: u64,
    result_acked: u64,
    input_done: bool,
    discard_input: bool,
    pending_input: VecDeque<v2::InputData>,
    pending_input_bytes: usize,
    opened_at: Instant,
    handler_duration_ms: Option<u64>,
    /// A committed lease reopened solely to validate a repeated Finish.
    pub terminal_replay: bool,
    pub inputs: Vec<v2::Object>,
    pub params: Bytes,
    /// Assignment job metadata copied from `Assign.metadata`.
    pub metadata: HashMap<String, String>,
}

enum ReceivedBody {
    Empty,
    Single(Bytes),
    Multi(Vec<u8>),
}

impl ReceivedBody {
    fn push(&mut self, data: Bytes) {
        if data.is_empty() {
            return;
        }
        match self {
            Self::Empty => *self = Self::Single(data),
            Self::Single(first) => {
                let mut buf = Vec::with_capacity(first.len() + data.len());
                buf.extend_from_slice(first);
                buf.extend_from_slice(&data);
                *self = Self::Multi(buf);
            }
            Self::Multi(buf) => buf.extend_from_slice(&data),
        }
    }

    fn into_bytes(self) -> Bytes {
        match self {
            Self::Empty => Bytes::new(),
            Self::Single(bytes) => bytes,
            Self::Multi(buf) => buf.into(),
        }
    }
}

struct ReceivedObject {
    data: ReceivedBody,
    uri: Option<String>,
    metadata: HashMap<String, String>,
}

/// Failure returned by [`Attempt::open_with_direct`] or [`DirectAttempt`] completion.
#[cfg(feature = "direct")]
#[derive(Debug)]
pub enum DirectAttemptError {
    /// Control-plane gRPC/WebSocket status error.
    Rpc(Status),
    /// Direct data-plane transfer/validation error. When returned from
    /// [`Attempt::open_with_direct`], the attempt has **already** been finished on
    /// the control plane with [`crate::direct::DirectError::to_attempt_failure_outcome`]
    /// so the user handler is never invoked and non-retryable errors consume zero
    /// retry attempts.
    Direct(crate::direct::DirectError),
}

#[cfg(feature = "direct")]
impl std::fmt::Display for DirectAttemptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rpc(status) => write!(f, "control-plane RPC error: {status}"),
            Self::Direct(err) => write!(f, "direct data-plane error: {err}"),
        }
    }
}

#[cfg(feature = "direct")]
impl std::error::Error for DirectAttemptError {}

#[cfg(feature = "direct")]
impl From<Status> for DirectAttemptError {
    fn from(status: Status) -> Self {
        Self::Rpc(status)
    }
}

#[cfg(feature = "direct")]
impl From<crate::direct::DirectError> for DirectAttemptError {
    fn from(err: crate::direct::DirectError) -> Self {
        Self::Direct(err)
    }
}

#[cfg(feature = "direct")]
impl DirectAttemptError {
    pub fn into_status(self) -> Status {
        match self {
            Self::Rpc(status) => status,
            Self::Direct(err) => err.into_status(),
        }
    }
}

/// An attempt opened via [`Attempt::open_with_direct`] or
/// [`crate::execution::DirectWorkerSession::open_attempt`].
///
/// Guarantees that every `anyserve+iroh://` input has been fetched and SHA-256
/// verified into inline bytes **before** handler execution begins, and pairs
/// completion with automatic capability-negotiated output staging.
#[cfg(feature = "direct")]
pub struct DirectAttempt {
    attempt: Attempt,
    direct: std::sync::Arc<crate::direct::DirectEndpoint>,
    input_reports: Vec<crate::direct::DirectTransferReport>,
}

#[cfg(feature = "direct")]
impl DirectAttempt {
    /// Resolved input objects (guaranteed to contain zero unresolved `anyserve+iroh://` URIs).
    pub fn inputs(&self) -> &[v2::Object] {
        &self.attempt.inputs
    }

    /// Job parameters.
    pub fn params(&self) -> &Bytes {
        &self.attempt.params
    }

    /// Assignment metadata copied from `Assign.metadata`.
    pub fn metadata(&self) -> &HashMap<String, String> {
        &self.attempt.metadata
    }

    /// Whether this lease was reopened solely to validate a repeated terminal receipt.
    pub fn terminal_replay(&self) -> bool {
        self.attempt.terminal_replay
    }

    /// Returns `true` when the caller advertised `anyserve.direct = "1"` in `Assign.metadata`.
    pub fn client_supports_direct(&self) -> bool {
        self.attempt.client_supports_direct()
    }

    /// Telemetry reports for every direct input fetched during `open_with_direct`.
    pub fn input_reports(&self) -> &[crate::direct::DirectTransferReport] {
        &self.input_reports
    }

    /// Records monotonic handler execution time in milliseconds.
    pub fn set_handler_duration_ms(&mut self, duration_ms: u64) {
        self.attempt.set_handler_duration_ms(duration_ms);
    }

    /// Emits a streamed inline output/progress frame (never a direct URI).
    pub async fn frame(
        &mut self,
        data: Bytes,
        metadata: HashMap<String, String>,
        progress: bool,
    ) -> Result<(), Status> {
        self.attempt.frame(data, metadata, progress).await
    }

    /// Finishes the attempt with `Succeeded`, automatically staging each output
    /// into an `anyserve+iroh://` URI (in the worker's bounded post-finish LRU)
    /// when `client_supports_direct()` is true and `data.len() >= threshold_bytes`,
    /// or returning standard inline objects for small payloads and legacy callers.
    pub async fn finish_succeeded(
        &mut self,
        outputs: Vec<(Bytes, HashMap<String, String>)>,
    ) -> Result<(), DirectAttemptError> {
        let objects = self.stage_outputs(outputs)?;
        self.attempt
            .finish(&objects, v2::finish::Outcome::Succeeded(v2::Succeeded {}))
            .await?;
        Ok(())
    }

    /// Reconnect-safe variant of [`DirectAttempt::finish_succeeded`] using [`Attempt::commit`].
    pub async fn commit_succeeded(
        &mut self,
        data: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        outputs: Vec<(Bytes, HashMap<String, String>)>,
    ) -> Result<(), DirectAttemptError> {
        let objects = self.stage_outputs(outputs)?;
        self.attempt
            .commit(
                data,
                assignment,
                limits,
                &objects,
                v2::finish::Outcome::Succeeded(v2::Succeeded {}),
            )
            .await?;
        Ok(())
    }

    /// Reconnect-safe variant accepting full [`v2::Object`] outputs: inline
    /// payloads above threshold are staged over `iroh` while existing URI
    /// references are preserved verbatim.
    pub async fn commit_succeeded_objects(
        &mut self,
        data: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        outputs: Vec<v2::Object>,
    ) -> Result<(), DirectAttemptError> {
        let objects = self.stage_objects(outputs)?;
        self.attempt
            .commit(
                data,
                assignment,
                limits,
                &objects,
                v2::finish::Outcome::Succeeded(v2::Succeeded {}),
            )
            .await?;
        Ok(())
    }

    /// Observed transport path from any direct input fetched for this attempt.
    pub fn direct_path(&self) -> Option<crate::direct::DirectPath> {
        self.input_reports.first().map(|r| r.path)
    }

    /// Finishes the attempt with a structured failure outcome.
    pub async fn finish_failed(&mut self, info: v2::ErrorInfo) -> Result<(), Status> {
        self.attempt
            .finish(&[], v2::finish::Outcome::Failed(info))
            .await
    }

    /// Reconnect-safe variant of [`DirectAttempt::finish_failed`] using [`Attempt::commit`].
    pub async fn commit_failed(
        &mut self,
        data: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        info: v2::ErrorInfo,
    ) -> Result<(), Status> {
        self.attempt
            .commit(
                data,
                assignment,
                limits,
                &[],
                v2::finish::Outcome::Failed(info),
            )
            .await
    }

    fn stage_outputs(
        &self,
        outputs: Vec<(Bytes, HashMap<String, String>)>,
    ) -> Result<Vec<v2::Object>, crate::direct::DirectError> {
        outputs
            .into_iter()
            .map(|(data, metadata)| {
                self.attempt.stage_direct_output_inner(
                    data,
                    metadata,
                    &self.direct,
                    &self.input_reports,
                )
            })
            .collect()
    }

    fn stage_objects(
        &self,
        outputs: Vec<v2::Object>,
    ) -> Result<Vec<v2::Object>, crate::direct::DirectError> {
        outputs
            .into_iter()
            .map(|obj| match obj.body {
                Some(v2::object::Body::Inline(data)) => self.attempt.stage_direct_output_inner(
                    data,
                    obj.metadata,
                    &self.direct,
                    &self.input_reports,
                ),
                _ => Ok(obj),
            })
            .collect()
    }
}

/// An attempt opened via [`Attempt::open_stream_with_direct`] or
/// [`crate::execution::DirectWorkerSession::open_stream_attempt`].
///
/// When the invoking client provided `metadata["anyserve.direct_stream_uri"]`
/// (`anyserve+iroh://`), all streaming input chunks and output/progress frames
/// flow directly peer-to-peer over `iroh` QUIC (`anyserve/p2p-stream/1`) with
/// zero payload bytes relayed through the control plane. When a legacy
/// non-direct client invokes the same streaming worker, this transparently
/// operates over the standard control-plane stream.
#[cfg(feature = "direct")]
pub struct DirectStreamAttempt {
    attempt: Attempt,
    direct: std::sync::Arc<crate::direct::DirectEndpoint>,
    p2p: Option<crate::direct::P2pWorkerStream>,
    cancel: crate::direct::DirectCancel,
    p2p_seq: u64,
    has_exposed_output: bool,
}

#[cfg(feature = "direct")]
impl DirectStreamAttempt {
    /// Returns `true` when this attempt is streaming directly peer-to-peer over `iroh` QUIC.
    pub fn is_p2p(&self) -> bool {
        self.p2p.is_some()
    }

    /// Observed P2P transport path (`direct` or `relay`), if running in P2P streaming mode.
    pub fn direct_path(&self) -> Option<crate::direct::DirectPath> {
        self.p2p.as_ref().map(crate::direct::P2pWorkerStream::path)
    }

    /// Cumulative input bytes received directly over the QUIC P2P stream.
    pub fn p2p_bytes_in(&self) -> u64 {
        self.p2p
            .as_ref()
            .map_or(0, crate::direct::P2pWorkerStream::bytes_in)
    }

    /// Cumulative output bytes sent directly over the QUIC P2P stream.
    pub fn p2p_bytes_out(&self) -> u64 {
        self.p2p
            .as_ref()
            .map_or(0, crate::direct::P2pWorkerStream::bytes_out)
    }

    /// Resolved initial inline/URI inputs from `Assign.inline_inputs`.
    pub fn inputs(&self) -> &[v2::Object] {
        &self.attempt.inputs
    }

    /// Job parameters.
    pub fn params(&self) -> &Bytes {
        &self.attempt.params
    }

    /// Assignment metadata copied from `Assign.metadata`.
    pub fn metadata(&self) -> &HashMap<String, String> {
        &self.attempt.metadata
    }

    /// Whether this lease was reopened solely to validate a repeated terminal receipt.
    pub fn terminal_replay(&self) -> bool {
        self.attempt.terminal_replay
    }

    /// Returns `true` when the caller advertised `anyserve.direct = "1"`.
    pub fn client_supports_direct(&self) -> bool {
        self.attempt.client_supports_direct()
    }

    /// Records monotonic handler execution time in milliseconds.
    pub fn set_handler_duration_ms(&mut self, duration_ms: u64) {
        self.attempt.set_handler_duration_ms(duration_ms);
    }

    /// Reads the next input chunk either directly from the `iroh` QUIC stream
    /// or from the control-plane attempt stream (for legacy callers).
    pub async fn input_chunk(&mut self) -> Result<Option<v2::InputData>, Status> {
        if let Some(p2p) = self.p2p.as_mut() {
            return match p2p.recv_input(&self.cancel).await {
                Ok(Some(crate::direct::DirectStreamInput::Chunk { data, metadata })) => {
                    self.p2p_seq = self.p2p_seq.saturating_add(1);
                    Ok(Some(v2::InputData {
                        sequence: self.p2p_seq,
                        data,
                        last: false,
                        metadata,
                        object_index: Some(0),
                        uri: String::new(),
                        parameter_chunk: false,
                        object_end: true,
                    }))
                }
                Ok(Some(crate::direct::DirectStreamInput::End)) | Ok(None) => Ok(None),
                Ok(Some(crate::direct::DirectStreamInput::Cancel { reason })) => {
                    self.cancel.cancel();
                    Err(Status::cancelled(if reason.is_empty() {
                        "cancelled by peer".to_owned()
                    } else {
                        reason
                    }))
                }
                Err(err) => Err(err.into_status()),
            };
        }
        self.attempt.input_chunk().await
    }

    /// Emits one output or progress frame directly over the `iroh` QUIC stream
    /// when in P2P mode, or over the control-plane stream for legacy callers.
    pub async fn frame(
        &mut self,
        data: Bytes,
        metadata: HashMap<String, String>,
        progress: bool,
    ) -> Result<(), Status> {
        if let Some(p2p) = self.p2p.as_mut() {
            if !progress {
                self.has_exposed_output = true;
            }
            return p2p
                .send_output(data, &metadata, progress, &self.cancel)
                .await
                .map_err(crate::direct::DirectError::into_status);
        }
        if !progress {
            self.has_exposed_output = true;
        }
        self.attempt.frame(data, metadata, progress).await
    }

    /// Completes the P2P stream (sending `StreamDone` and waiting for client `AckDone`)
    /// and commits `Succeeded` on the control plane with SDK-reported P2P telemetry.
    pub async fn finish_succeeded(
        &mut self,
        outputs: Vec<(Bytes, HashMap<String, String>)>,
    ) -> Result<(), DirectAttemptError> {
        let objects = self.finalize_p2p_outputs(outputs).await?;
        self.attempt
            .finish(&objects, v2::finish::Outcome::Succeeded(v2::Succeeded {}))
            .await?;
        Ok(())
    }

    /// Reconnect-safe variant of [`DirectStreamAttempt::finish_succeeded`].
    pub async fn commit_succeeded(
        &mut self,
        data: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        outputs: Vec<(Bytes, HashMap<String, String>)>,
    ) -> Result<(), DirectAttemptError> {
        let objects = self.finalize_p2p_outputs(outputs).await?;
        self.attempt
            .commit(
                data,
                assignment,
                limits,
                &objects,
                v2::finish::Outcome::Succeeded(v2::Succeeded {}),
            )
            .await?;
        Ok(())
    }

    /// Reconnect-safe variant accepting full [`v2::Object`] outputs.
    pub async fn commit_succeeded_objects(
        &mut self,
        data: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        outputs: Vec<v2::Object>,
    ) -> Result<(), DirectAttemptError> {
        let objects = self.finalize_p2p_object_outputs(outputs).await?;
        self.attempt
            .commit(
                data,
                assignment,
                limits,
                &objects,
                v2::finish::Outcome::Succeeded(v2::Succeeded {}),
            )
            .await?;
        Ok(())
    }

    /// Finishes the attempt with a structured failure outcome, notifying the
    /// P2P peer first and preventing retries if output was already exposed.
    pub async fn finish_failed(&mut self, mut info: v2::ErrorInfo) -> Result<(), Status> {
        if self.has_exposed_output {
            info.retryable = false;
        }
        if let Some(p2p) = self.p2p.as_mut() {
            p2p.send_error(&info.code, &info.message, info.retryable)
                .await;
        }
        self.attempt
            .finish(&[], v2::finish::Outcome::Failed(info))
            .await
    }

    /// Reconnect-safe variant of [`DirectStreamAttempt::finish_failed`].
    pub async fn commit_failed(
        &mut self,
        data: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        mut info: v2::ErrorInfo,
    ) -> Result<(), Status> {
        if self.has_exposed_output {
            info.retryable = false;
        }
        if let Some(p2p) = self.p2p.as_mut() {
            p2p.send_error(&info.code, &info.message, info.retryable)
                .await;
        }
        self.attempt
            .commit(
                data,
                assignment,
                limits,
                &[],
                v2::finish::Outcome::Failed(info),
            )
            .await
    }

    async fn finalize_p2p_outputs(
        &mut self,
        outputs: Vec<(Bytes, HashMap<String, String>)>,
    ) -> Result<Vec<v2::Object>, crate::direct::DirectError> {
        let objects = outputs
            .into_iter()
            .map(|(data, metadata)| v2::Object {
                body: Some(v2::object::Body::Inline(data)),
                metadata,
            })
            .collect();
        self.finalize_p2p_object_outputs(objects).await
    }

    async fn finalize_p2p_object_outputs(
        &mut self,
        outputs: Vec<v2::Object>,
    ) -> Result<Vec<v2::Object>, crate::direct::DirectError> {
        if let Some(p2p) = self.p2p.as_mut() {
            p2p.finish_and_wait_ack(&self.cancel).await?;
            let path = p2p.path();
            let total_p2p_bytes = p2p.bytes_in().saturating_add(p2p.bytes_out());
            if outputs.is_empty() {
                let mut meta = HashMap::new();
                meta.insert(
                    crate::DIRECT_PATH_METADATA_KEY.to_owned(),
                    path.as_str().to_owned(),
                );
                meta.insert(
                    crate::DIRECT_BYTES_METADATA_KEY.to_owned(),
                    total_p2p_bytes.to_string(),
                );
                meta.insert(
                    crate::DIRECT_STREAM_CAPABILITY_KEY.to_owned(),
                    crate::DIRECT_CAPABILITY_VALUE.to_owned(),
                );
                meta.insert(
                    crate::DIRECT_STREAM_RECEIPT_METADATA_KEY.to_owned(),
                    crate::DIRECT_CAPABILITY_VALUE.to_owned(),
                );
                return Ok(vec![v2::Object {
                    body: Some(v2::object::Body::Inline(Bytes::new())),
                    metadata: meta,
                }]);
            }
            let mut objects = Vec::with_capacity(outputs.len());
            for (idx, mut obj) in outputs.into_iter().enumerate() {
                let inline_len = match &obj.body {
                    Some(v2::object::Body::Inline(data)) => data.len() as u64,
                    _ => 0,
                };
                if idx == 0 {
                    obj.metadata.insert(
                        crate::DIRECT_PATH_METADATA_KEY.to_owned(),
                        path.as_str().to_owned(),
                    );
                    obj.metadata.insert(
                        crate::DIRECT_BYTES_METADATA_KEY.to_owned(),
                        total_p2p_bytes.saturating_add(inline_len).to_string(),
                    );
                    obj.metadata.insert(
                        crate::DIRECT_STREAM_CAPABILITY_KEY.to_owned(),
                        crate::DIRECT_CAPABILITY_VALUE.to_owned(),
                    );
                }
                match obj.body {
                    Some(v2::object::Body::Inline(data)) => {
                        objects.push(self.attempt.stage_direct_output_inner(
                            data,
                            obj.metadata,
                            &self.direct,
                            &[],
                        )?);
                    }
                    _ => objects.push(obj),
                }
            }
            return Ok(objects);
        }
        outputs
            .into_iter()
            .map(|obj| match obj.body {
                Some(v2::object::Body::Inline(data)) => {
                    self.attempt
                        .stage_direct_output_inner(data, obj.metadata, &self.direct, &[])
                }
                _ => Ok(obj),
            })
            .collect()
    }
}

impl Attempt {
    /// Opens an attempt for a standard (non-direct) worker.
    ///
    /// Defense-in-depth: if any input carries an `anyserve+iroh://` URI or
    /// `metadata["anyserve.direct_stream_uri"]` is present (and this is not a
    /// `terminal_replay`), this method immediately finishes the attempt on the
    /// control plane with non-retryable `direct_unsupported` (`retryable: false`)
    /// and returns `Err(Status::failed_precondition(...))`, so a non-direct worker
    /// (or a direct worker that mistakenly calls `Attempt::open`) can never silently
    /// hand an unresolved direct URI to its user handler.
    ///
    /// Direct-capable workers MUST open assignments through [`Attempt::open_with_direct`],
    /// [`Attempt::open_stream_with_direct`], or [`crate::execution::DirectWorkerSession`].
    pub async fn open(
        client: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        heartbeat_timeout: Duration,
    ) -> Result<Self, Status> {
        Self::open_non_direct(
            client,
            assignment,
            limits,
            heartbeat_timeout,
            true,
            "worker cannot resolve anyserve+iroh:// input without direct data-plane support (direct_unsupported)",
        )
        .await
    }

    async fn open_non_direct(
        client: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        heartbeat_timeout: Duration,
        buffered: bool,
        reject_msg: &'static str,
    ) -> Result<Self, Status> {
        let mut attempt =
            Self::open_mode(client, assignment, limits, heartbeat_timeout, buffered).await?;
        if !attempt.terminal_replay
            && (attempt.has_direct_inputs() || attempt.has_direct_stream_uri())
        {
            let _ = attempt
                .commit(
                    client,
                    assignment,
                    limits,
                    &[],
                    Self::direct_unsupported_outcome(),
                )
                .await;
            return Err(Status::failed_precondition(reject_msg));
        }
        Ok(attempt)
    }

    /// Safe entry point for direct-capable workers: opens the attempt, resolves
    /// and SHA-256 verifies all `anyserve+iroh://` inputs **before** returning a
    /// [`DirectAttempt`], and on any direct fetch error (including
    /// `PublicRelayThrottled`) immediately commits
    /// [`crate::direct::DirectError::to_attempt_failure_outcome`] on the control
    /// plane before returning `Err`.
    ///
    /// Because no [`DirectAttempt`] is returned on error, the user handler cannot
    /// execute with unresolved direct URIs or trigger side effects when an input
    /// fetch fails. Pair with [`crate::execution::DirectWorkerSession::connect`]
    /// (which automatically advertises `anyserve.direct = "1"` on `Hello.attributes`).
    #[cfg(feature = "direct")]
    pub async fn open_with_direct(
        client: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        heartbeat_timeout: Duration,
        direct: std::sync::Arc<crate::direct::DirectEndpoint>,
        cancel: &crate::direct::DirectCancel,
    ) -> Result<DirectAttempt, DirectAttemptError> {
        let mut attempt =
            Self::open_mode(client, assignment, limits, heartbeat_timeout, true).await?;
        if attempt.terminal_replay {
            return Ok(DirectAttempt {
                attempt,
                direct,
                input_reports: Vec::new(),
            });
        }
        match attempt.resolve_direct_inputs_inner(&direct, cancel).await {
            Ok(input_reports) => Ok(DirectAttempt {
                attempt,
                direct,
                input_reports,
            }),
            Err(err) => {
                let _ = attempt
                    .commit(
                        client,
                        assignment,
                        limits,
                        &[],
                        err.to_attempt_failure_outcome(),
                    )
                    .await;
                Err(DirectAttemptError::Direct(err))
            }
        }
    }

    /// Safe entry point for direct-capable **streaming** workers: opens the
    /// streaming attempt, dials `metadata["anyserve.direct_stream_uri"]` over
    /// `iroh` QUIC (`anyserve/p2p-stream/1`) when present, and commits
    /// [`crate::direct::DirectError::to_attempt_failure_outcome`] pre-handler on
    /// any dial/path/handshake error so the handler never runs.
    ///
    /// When a legacy non-direct caller invokes the same worker (no
    /// `anyserve.direct_stream_uri`), transparently returns a [`DirectStreamAttempt`]
    /// backed by the control-plane stream.
    #[cfg(feature = "direct")]
    pub async fn open_stream_with_direct(
        client: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        heartbeat_timeout: Duration,
        direct: std::sync::Arc<crate::direct::DirectEndpoint>,
        cancel: &crate::direct::DirectCancel,
    ) -> Result<DirectStreamAttempt, DirectAttemptError> {
        let mut attempt =
            Self::open_mode(client, assignment, limits, heartbeat_timeout, false).await?;
        if attempt.terminal_replay {
            return Ok(DirectStreamAttempt {
                attempt,
                direct,
                p2p: None,
                cancel: cancel.clone(),
                p2p_seq: 0,
                has_exposed_output: false,
            });
        }
        if let Some(uri) = attempt
            .metadata
            .get(crate::DIRECT_STREAM_URI_METADATA_KEY)
            .filter(|u| crate::is_direct_uri(u))
            .cloned()
        {
            match direct
                .dial_stream(&uri, &assignment.attempt_id, cancel)
                .await
            {
                Ok(p2p) => {
                    return Ok(DirectStreamAttempt {
                        attempt,
                        direct,
                        p2p: Some(p2p),
                        cancel: cancel.clone(),
                        p2p_seq: 0,
                        has_exposed_output: false,
                    });
                }
                Err(err) => {
                    let _ = attempt
                        .commit(
                            client,
                            assignment,
                            limits,
                            &[],
                            err.to_attempt_failure_outcome(),
                        )
                        .await;
                    return Err(DirectAttemptError::Direct(err));
                }
            }
        }
        if attempt.has_direct_inputs()
            && let Err(err) = attempt.resolve_direct_inputs_inner(&direct, cancel).await
        {
            let _ = attempt
                .commit(
                    client,
                    assignment,
                    limits,
                    &[],
                    err.to_attempt_failure_outcome(),
                )
                .await;
            return Err(DirectAttemptError::Direct(err));
        }
        Ok(DirectStreamAttempt {
            attempt,
            direct,
            p2p: None,
            cancel: cancel.clone(),
            p2p_seq: 0,
            has_exposed_output: false,
        })
    }

    /// Open without waiting for InputEnd, for duplex handlers such as video.
    ///
    /// Non-direct workers do not resolve `anyserve+iroh://` inputs or stream
    /// rendezvous URIs: if present (and this is not a `terminal_replay`), this
    /// method immediately commits non-retryable `direct_unsupported` and returns
    /// `Err`. Direct-capable streaming workers should call
    /// [`Attempt::open_stream_with_direct`] instead.
    pub async fn open_stream(
        client: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        heartbeat_timeout: Duration,
    ) -> Result<Self, Status> {
        Self::open_non_direct(
            client,
            assignment,
            limits,
            heartbeat_timeout,
            false,
            "streaming-input worker cannot handle anyserve+iroh:// without direct data-plane support (direct_unsupported)",
        )
        .await
    }

    async fn open_mode(
        client: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        heartbeat_timeout: Duration,
        buffered: bool,
    ) -> Result<Self, Status> {
        let deadline = retry_deadline(heartbeat_timeout)?;
        let mut backoff = JitteredBackoff::new(100, 5_000);
        loop {
            let result = tokio::time::timeout_at(
                deadline,
                Self::open_once(client, assignment, limits, buffered, heartbeat_timeout),
            )
            .await
            .map_err(|_| retry_expired())?;
            match result {
                Err(error) if retry_transport(&error) => backoff.wait(deadline).await?,
                result => return result,
            }
        }
    }

    async fn open_once(
        client: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        buffered: bool,
        heartbeat_timeout: Duration,
    ) -> Result<Self, Status> {
        if limits.max_chunk_bytes == 0 || limits.attempt_window_bytes < limits.max_chunk_bytes {
            return Err(Status::invalid_argument("invalid attempt byte window"));
        }
        let AttemptLink { send, events } = client
            .open(assignment.lease_id.clone(), assignment.generation, 0)
            .await?;
        let via_attempt = assignment.inputs_via_attempt;
        let mut attempt = Self {
            send: Some(send),
            events,
            heartbeat_timeout,
            chunk_bytes: limits.max_chunk_bytes as usize,
            window_bytes: limits.attempt_window_bytes as usize,
            next_sequence: 1,
            unacked: VecDeque::new(),
            frame_bytes: 0,
            result_sent: 0,
            result_acked: 0,
            input_done: !via_attempt && !assignment.streaming_input,
            discard_input: false,
            pending_input: VecDeque::new(),
            pending_input_bytes: 0,
            opened_at: Instant::now(),
            handler_duration_ms: None,
            terminal_replay: false,
            inputs: if via_attempt {
                Vec::new()
            } else {
                assignment.inline_inputs.clone()
            },
            params: if via_attempt {
                Bytes::new()
            } else {
                assignment.params.clone()
            },
            metadata: assignment.metadata.clone(),
        };
        let mut inputs: BTreeMap<u32, ReceivedObject> = BTreeMap::new();
        let mut parameters = ReceivedBody::Empty;
        let mut opened = false;
        loop {
            match attempt.receive().await? {
                v2::attempt_down::Msg::Opened(message) => {
                    attempt.next_sequence = message
                        .resume_from_sequence
                        .checked_add(1)
                        .ok_or_else(|| Status::out_of_range("frame sequence exhausted"))?;
                    opened = true;
                    attempt.terminal_replay = message.terminal_replay;
                    if message.terminal_replay {
                        attempt.input_done = true;
                    }
                    if message.terminal_replay || !buffered || attempt.input_done {
                        break;
                    }
                }
                v2::attempt_down::Msg::Input(mut input) => {
                    if input.last {
                        attempt.input_done = true;
                        if via_attempt || assignment.streaming_input {
                            attempt.inputs = inputs
                                .into_values()
                                .map(|object| v2::Object {
                                    body: Some(match object.uri {
                                        Some(uri) => v2::object::Body::Uri(uri),
                                        None => v2::object::Body::Inline(object.data.into_bytes()),
                                    }),
                                    metadata: object.metadata,
                                })
                                .collect();
                            if via_attempt {
                                attempt.params = parameters.into_bytes();
                            }
                        }
                        break;
                    }
                    if input.parameter_chunk {
                        parameters.push(std::mem::take(&mut input.data));
                        continue;
                    }
                    if let Some(index) = input.object_index {
                        let data = std::mem::take(&mut input.data);
                        let object = inputs.entry(index).or_insert_with(|| ReceivedObject {
                            data: ReceivedBody::Empty,
                            uri: (!input.uri.is_empty()).then(|| std::mem::take(&mut input.uri)),
                            metadata: std::mem::take(&mut input.metadata),
                        });
                        object.data.push(data);
                    }
                }
                v2::attempt_down::Msg::Ack(_) => {}
                v2::attempt_down::Msg::Finished(message) => return Err(finish_status(message)),
            }
        }
        if !opened {
            return Err(Status::failed_precondition(
                "attempt input arrived before Opened",
            ));
        }
        attempt.opened_at = Instant::now();
        Ok(attempt)
    }

    pub async fn frame(
        &mut self,
        data: Bytes,
        mut metadata: HashMap<String, String>,
        progress: bool,
    ) -> Result<(), Status> {
        if self.terminal_replay {
            return Err(Status::failed_precondition(
                "terminal replay only accepts a repeated result",
            ));
        }
        let overhead = 64
            + if metadata.is_empty() {
                0
            } else {
                metadata
                    .iter()
                    .map(|(key, value)| key.len() + value.len())
                    .sum::<usize>()
            };
        let payload = self
            .window_bytes
            .checked_sub(overhead)
            .filter(|size| *size > 0)
            .ok_or_else(|| Status::resource_exhausted("frame metadata exceeds the attempt window"))?
            .min(self.chunk_bytes);
        if self.unacked.capacity() == 0 {
            self.unacked.reserve(32);
        }
        if data.len() <= payload {
            let charged = data.len() + overhead;
            self.reserve(charged).await?;
            let sequence = self.next_sequence;
            self.send(v2::attempt_up::Msg::Frame(v2::Frame {
                sequence,
                data,
                metadata,
                progress,
            }))
            .await?;
            self.unacked.push_back((sequence, charged));
            self.frame_bytes += charged;
            self.next_sequence += 1;
            return Ok(());
        }
        let chunks = data.len().div_ceil(payload).max(1);
        for index in 0..chunks {
            let start = index * payload;
            let chunk = data.slice(start..(start + payload).min(data.len()));
            let charged = chunk.len() + overhead;
            self.reserve(charged).await?;
            let sequence = self.next_sequence;
            let frame_meta = if index + 1 == chunks {
                std::mem::take(&mut metadata)
            } else {
                metadata.clone()
            };
            self.send(v2::attempt_up::Msg::Frame(v2::Frame {
                sequence,
                data: chunk,
                metadata: frame_meta,
                progress,
            }))
            .await?;
            self.unacked.push_back((sequence, charged));
            self.frame_bytes += charged;
            self.next_sequence += 1;
        }
        Ok(())
    }

    /// Read one input fragment. `object_end` preserves logical input boundaries.
    pub async fn input_chunk(&mut self) -> Result<Option<v2::InputData>, Status> {
        loop {
            let message = if let Some(input) = self.pending_input.pop_front() {
                self.pending_input_bytes -= input_size(&input);
                v2::attempt_down::Msg::Input(input)
            } else {
                if self.input_done {
                    return Ok(None);
                }
                self.receive().await?
            };
            match message {
                v2::attempt_down::Msg::Input(input) => {
                    if input.last {
                        self.input_done = true;
                        return Ok(None);
                    }
                    if crate::is_direct_uri(&input.uri) {
                        self.discard_input = true;
                        let _ = self.finish(&[], Self::direct_unsupported_outcome()).await;
                        return Err(Status::failed_precondition(
                            "streaming-input handlers do not support anyserve+iroh:// inputs in v1 (direct_unsupported)",
                        ));
                    }
                    return Ok(Some(input));
                }
                message => self.ack(message)?,
            }
        }
    }

    /// Records the worker-measured monotonic execution duration (in ms) of the
    /// user handler so the control plane can separate handler time from relay overhead.
    pub fn set_handler_duration_ms(&mut self, duration_ms: u64) {
        self.handler_duration_ms = Some(duration_ms);
    }

    /// Returns `true` when the caller advertised `anyserve.direct = "1"` in job
    /// metadata, indicating it can resolve `anyserve+iroh://` direct outputs.
    pub fn client_supports_direct(&self) -> bool {
        self.metadata
            .get(crate::DIRECT_CAPABILITY_KEY)
            .is_some_and(|v| v == crate::DIRECT_CAPABILITY_VALUE)
    }

    /// Returns `true` when any input object carries an `anyserve+iroh://` URI.
    pub fn has_direct_inputs(&self) -> bool {
        self.inputs.iter().any(|obj| {
            matches!(
                &obj.body,
                Some(v2::object::Body::Uri(uri)) if crate::is_direct_uri(uri)
            )
        })
    }

    /// Returns `true` when `metadata["anyserve.direct_stream_uri"]` carries an
    /// `anyserve+iroh://` full-duplex streaming rendezvous URI.
    pub fn has_direct_stream_uri(&self) -> bool {
        self.metadata
            .get(crate::DIRECT_STREAM_URI_METADATA_KEY)
            .is_some_and(|uri| crate::is_direct_uri(uri))
    }

    /// Non-retryable pre-handler failure outcome for workers built without
    /// direct data-plane support that unexpectedly receive an `anyserve+iroh://` input.
    pub fn direct_unsupported_outcome() -> v2::finish::Outcome {
        v2::finish::Outcome::Failed(v2::ErrorInfo {
            code: crate::ERROR_CODE_DIRECT_UNSUPPORTED.to_owned(),
            message:
                "worker cannot resolve anyserve+iroh:// input without direct data-plane support"
                    .to_owned(),
            retryable: false,
        })
    }

    #[cfg(feature = "direct")]
    async fn resolve_direct_inputs_inner(
        &mut self,
        direct: &crate::direct::DirectEndpoint,
        cancel: &crate::direct::DirectCancel,
    ) -> Result<Vec<crate::direct::DirectTransferReport>, crate::direct::DirectError> {
        let mut reports = Vec::new();
        for obj in &mut self.inputs {
            let uri = match &obj.body {
                Some(v2::object::Body::Uri(u)) if crate::is_direct_uri(u) => u.clone(),
                _ => continue,
            };
            let (bytes, report) = direct.fetch_object(&uri, &obj.metadata, cancel).await?;
            obj.body = Some(v2::object::Body::Inline(bytes));
            reports.push(report);
        }
        Ok(reports)
    }

    #[cfg(feature = "direct")]
    fn stage_direct_output_inner(
        &self,
        data: Bytes,
        mut metadata: HashMap<String, String>,
        direct: &crate::direct::DirectEndpoint,
        input_reports: &[crate::direct::DirectTransferReport],
    ) -> Result<v2::Object, crate::direct::DirectError> {
        if self.client_supports_direct() && data.len() >= direct.config().threshold_bytes {
            let (uri, sha256, size_bytes) = direct.stage_output(data)?;
            metadata.insert(crate::OBJECT_SHA256_METADATA_KEY.to_owned(), sha256);
            metadata.insert(
                crate::OBJECT_SIZE_METADATA_KEY.to_owned(),
                size_bytes.to_string(),
            );
            let path = input_reports
                .first()
                .map(|r| r.path)
                .unwrap_or(crate::direct::DirectPath::Direct);
            metadata.insert(
                crate::DIRECT_PATH_METADATA_KEY.to_owned(),
                path.as_str().to_owned(),
            );
            let total_direct_bytes =
                size_bytes.saturating_add(input_reports.iter().map(|r| r.bytes).sum::<u64>());
            metadata.insert(
                crate::DIRECT_BYTES_METADATA_KEY.to_owned(),
                total_direct_bytes.to_string(),
            );
            return Ok(v2::Object {
                body: Some(v2::object::Body::Uri(uri)),
                metadata,
            });
        }

        if let Some(first) = input_reports.first() {
            let total_input_bytes: u64 = input_reports.iter().map(|r| r.bytes).sum();
            metadata
                .entry(crate::DIRECT_PATH_METADATA_KEY.to_owned())
                .or_insert_with(|| first.path.as_str().to_owned());
            metadata
                .entry(crate::DIRECT_BYTES_METADATA_KEY.to_owned())
                .or_insert_with(|| total_input_bytes.to_string());
        }
        Ok(v2::Object {
            body: Some(v2::object::Body::Inline(data)),
            metadata,
        })
    }

    fn effective_handler_duration_ms(&mut self) -> u64 {
        *self.handler_duration_ms.get_or_insert_with(|| {
            self.opened_at.elapsed().as_millis().min(u64::MAX as u128) as u64
        })
    }

    pub async fn finish(
        &mut self,
        outputs: &[v2::Object],
        outcome: v2::finish::Outcome,
    ) -> Result<(), Status> {
        // ResultChunk uses an empty URI field for inline data.
        if outputs.iter().any(
            |object| matches!(&object.body, Some(v2::object::Body::Uri(uri)) if uri.is_empty()),
        ) {
            return Err(Status::invalid_argument("object URI must not be empty"));
        }
        for (index, object) in outputs.iter().enumerate() {
            let (data, uri) = match &object.body {
                Some(v2::object::Body::Inline(data)) => (data.clone(), String::new()),
                Some(v2::object::Body::Uri(uri)) => (Bytes::new(), uri.clone()),
                None => return Err(Status::invalid_argument("result object has no body")),
            };
            if data.is_empty() {
                self.send(v2::attempt_up::Msg::Result(v2::ResultChunk {
                    index: index as u32,
                    data,
                    last: true,
                    metadata: object.metadata.clone(),
                    uri,
                }))
                .await?;
            } else if data.len() <= self.chunk_bytes {
                let len = data.len();
                self.reserve(len).await?;
                self.send(v2::attempt_up::Msg::Result(v2::ResultChunk {
                    index: index as u32,
                    data,
                    last: true,
                    metadata: object.metadata.clone(),
                    uri: String::new(),
                }))
                .await?;
                self.result_sent += len as u64;
            } else {
                let mut offset = 0;
                while offset < data.len() {
                    let end = (offset + self.chunk_bytes).min(data.len());
                    let slice = data.slice(offset..end);
                    let len = slice.len();
                    self.reserve(len).await?;
                    self.send(v2::attempt_up::Msg::Result(v2::ResultChunk {
                        index: index as u32,
                        data: slice,
                        last: end == data.len(),
                        metadata: if offset == 0 {
                            object.metadata.clone()
                        } else {
                            HashMap::new()
                        },
                        uri: String::new(),
                    }))
                    .await?;
                    self.result_sent += len as u64;
                    offset = end;
                }
            }
        }
        let handler_duration_ms = Some(self.effective_handler_duration_ms());
        self.send(v2::attempt_up::Msg::Finish(v2::Finish {
            outcome: Some(outcome),
            handler_duration_ms,
        }))
        .await?;
        self.send.take();
        loop {
            match self.receive().await? {
                v2::attempt_down::Msg::Finished(message) => {
                    if matches!(self.events, RpcStream::Grpc(_)) {
                        let _ = self.events.message().await;
                    }
                    return match v2::attempt_finished::Status::try_from(message.status) {
                        Ok(v2::attempt_finished::Status::Committed) => Ok(()),
                        _ => Err(finish_status(message)),
                    };
                }
                message => self.ack(message)?,
            }
        }
    }

    /// Re-deliver a terminal result after an interrupted acknowledgement.
    /// This method never invokes the engine; dropping it cancels the retry loop.
    pub async fn commit(
        &mut self,
        data: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        outputs: &[v2::Object],
        outcome: v2::finish::Outcome,
    ) -> Result<(), Status> {
        let deadline = retry_deadline(self.heartbeat_timeout)?;
        let saved_handler_duration_ms = self.effective_handler_duration_ms();
        let last_frame = self.next_sequence - 1;
        let mut outputs = outputs;
        let mut outcome = outcome;
        self.discard_input = true;
        self.pending_input.clear();
        self.pending_input_bytes = 0;
        let mut backoff = JitteredBackoff::new(100, 5_000);
        loop {
            let result = tokio::time::timeout_at(deadline, self.finish(outputs, outcome.clone()))
                .await
                .map_err(|_| retry_expired())?;
            match result {
                Ok(()) => return Ok(()),
                Err(error) if retry_transport(&error) => loop {
                    backoff.wait(deadline).await?;
                    let result = tokio::time::timeout_at(
                        deadline,
                        Self::open_once(data, assignment, limits, false, self.heartbeat_timeout),
                    )
                    .await
                    .map_err(|_| retry_expired())?;
                    match result {
                        Ok(mut reopened) => {
                            let resume_from = reopened.next_sequence - 1;
                            // Frames are not buffered for replay. A live lease
                            // missing a sent frame must not commit a truncated
                            // success. A terminal replay already has a receipt
                            // and must repeat the original outcome for its digest.
                            if !reopened.terminal_replay
                                && resume_from < last_frame
                                && matches!(outcome, v2::finish::Outcome::Succeeded(_))
                            {
                                outcome = v2::finish::Outcome::Failed(v2::ErrorInfo {
                                    code: "output_interrupted".into(),
                                    message: format!(
                                        "attempt reopened after frame {resume_from}, but sent through {last_frame}"
                                    ),
                                    retryable: true,
                                });
                                outputs = &[];
                            }
                            reopened.discard_input = true;
                            reopened.handler_duration_ms = Some(saved_handler_duration_ms);
                            *self = reopened;
                            break;
                        }
                        Err(error) if retry_transport(&error) => continue,
                        Err(error) => return Err(error),
                    }
                },
                Err(error) => return Err(error),
            }
        }
    }

    async fn reserve(&mut self, bytes: usize) -> Result<(), Status> {
        while self.frame_bytes
            + (self.result_sent.saturating_sub(self.result_acked) as usize)
            + bytes
            > self.window_bytes
        {
            let message = self.receive().await?;
            self.ack(message)?;
        }
        Ok(())
    }

    fn ack(&mut self, message: v2::attempt_down::Msg) -> Result<(), Status> {
        match message {
            v2::attempt_down::Msg::Ack(ack) => {
                while self
                    .unacked
                    .front()
                    .is_some_and(|(sequence, _)| *sequence <= ack.up_to_sequence)
                {
                    let (_, bytes) = self.unacked.pop_front().unwrap();
                    self.frame_bytes -= bytes;
                }
                self.result_acked = self
                    .result_acked
                    .max(ack.result_bytes.min(self.result_sent));
                Ok(())
            }
            v2::attempt_down::Msg::Finished(message) => Err(finish_status(message)),
            v2::attempt_down::Msg::Input(_) if self.discard_input => Ok(()),
            v2::attempt_down::Msg::Input(input) if !self.input_done => {
                let size = input_size(&input);
                if self.pending_input_bytes.saturating_add(size) > anyserve_proto::MAX_MESSAGE_SIZE
                {
                    return Err(Status::resource_exhausted(
                        "pending input exceeds the receive budget",
                    ));
                }
                self.pending_input_bytes += size;
                self.pending_input.push_back(input);
                Ok(())
            }
            v2::attempt_down::Msg::Input(input) if input.last => Ok(()),
            _ => Err(Status::failed_precondition(
                "unexpected attempt input after execution began",
            )),
        }
    }

    async fn send(&mut self, message: v2::attempt_up::Msg) -> Result<(), Status> {
        let Some(send) = self.send.as_ref() else {
            return Err(Status::unavailable("attempt upload closed"));
        };
        send.send(v2::AttemptUp { msg: Some(message) })
            .await
            .map_err(|_| Status::unavailable("attempt upload closed"))
    }

    async fn receive(&mut self) -> Result<v2::attempt_down::Msg, Status> {
        self.events
            .message()
            .await?
            .and_then(|message| message.msg)
            .ok_or_else(|| Status::unavailable("attempt ended without a terminal acknowledgement"))
    }
}

#[cfg(test)]
mod recovery_tests;

fn finish_status(message: v2::AttemptFinished) -> Status {
    match v2::attempt_finished::Status::try_from(message.status) {
        Ok(v2::attempt_finished::Status::Fenced) => Status::failed_precondition(message.reason),
        Ok(v2::attempt_finished::Status::Committed) => {
            Status::already_exists("attempt already committed")
        }
        _ => Status::aborted(message.reason),
    }
}

fn retry_transport(error: &Status) -> bool {
    matches!(
        error.code(),
        tonic::Code::Unavailable
            | tonic::Code::Unknown
            | tonic::Code::Cancelled
            | tonic::Code::DeadlineExceeded
            | tonic::Code::Internal
            | tonic::Code::ResourceExhausted
    )
}

fn input_size(input: &v2::InputData) -> usize {
    128 + input.data.len()
        + input.uri.len()
        + input
            .metadata
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum::<usize>()
}

fn retry_expired() -> Status {
    Status::deadline_exceeded("attempt delivery deadline elapsed")
}

fn retry_deadline(heartbeat_timeout: Duration) -> Result<Instant, Status> {
    // Job deadlines belong to the server. A monotonic local window avoids
    // treating clock skew as an already-expired assignment.
    Instant::now()
        .checked_add(heartbeat_timeout.saturating_mul(4))
        .ok_or_else(|| Status::invalid_argument("attempt retry window is out of range"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_window_uses_only_the_negotiated_heartbeat() {
        let remaining = retry_deadline(Duration::from_secs(1)).unwrap() - Instant::now();
        assert!(remaining <= Duration::from_secs(4) && remaining > Duration::from_secs(3));
        assert!(retry_transport(&Status::unknown("hyper reset")));
        assert!(retry_transport(&Status::cancelled("h2 CANCEL")));
        assert!(!retry_transport(&Status::failed_precondition("fenced")));
    }

    #[tokio::test]
    async fn retry_wait_stops_at_deadline() {
        let mut backoff = JitteredBackoff::new(100, 5_000);
        let error = backoff.wait(Instant::now()).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    }

    #[test]
    fn exponential_backoff_is_jittered_and_capped() {
        let mut backoff = JitteredBackoff::new(100, 5_000);
        for base in [100, 200, 400, 800, 1600, 3200, 5000, 5000, 5000] {
            let delay = backoff.delay();
            assert!(delay >= Duration::from_millis(base / 2));
            assert!(delay <= Duration::from_millis(base));
        }
    }
    struct ExhaustedWorker {
        calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        allow_first_open: bool,
        replay_inputs: bool,
    }

    #[tonic::async_trait]
    impl v2::worker_server::Worker for ExhaustedWorker {
        type SessionStream =
            tokio_stream::wrappers::ReceiverStream<Result<v2::ServerMessage, Status>>;
        type AttemptStream =
            tokio_stream::wrappers::ReceiverStream<Result<v2::AttemptDown, Status>>;

        async fn session(
            &self,
            _: tonic::Request<tonic::Streaming<v2::WorkerMessage>>,
        ) -> Result<tonic::Response<Self::SessionStream>, Status> {
            Err(Status::unimplemented("unused test session"))
        }
        async fn attempt(
            &self,
            request: tonic::Request<tonic::Streaming<v2::AttemptUp>>,
        ) -> Result<tonic::Response<Self::AttemptStream>, Status> {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if !self.allow_first_open || (call > 0 && !self.replay_inputs) {
                return Err(Status::resource_exhausted("result budget full"));
            }
            let replay_inputs = self.replay_inputs;
            let mut requests = request.into_inner();
            let (send, receive) = tokio::sync::mpsc::channel(2);
            tokio::spawn(async move {
                let _ = send
                    .send(Ok(v2::AttemptDown {
                        msg: Some(v2::attempt_down::Msg::Opened(v2::AttemptOpened {
                            resume_from_sequence: 0,
                            terminal_replay: false,
                        })),
                    }))
                    .await;
                if replay_inputs {
                    let _ = send
                        .send(Ok(v2::AttemptDown {
                            msg: Some(v2::attempt_down::Msg::Input(v2::InputData {
                                data: vec![0; 1024].into(),
                                object_index: Some(0),
                                ..Default::default()
                            })),
                        }))
                        .await;
                }
                while let Ok(Some(message)) = requests.message().await {
                    if matches!(message.msg, Some(v2::attempt_up::Msg::Finish(_))) {
                        let response = if replay_inputs && call >= 2 {
                            Ok(v2::AttemptDown {
                                msg: Some(v2::attempt_down::Msg::Finished(v2::AttemptFinished {
                                    status: v2::attempt_finished::Status::Committed as i32,
                                    reason: String::new(),
                                })),
                            })
                        } else if replay_inputs && call == 0 {
                            Err(Status::unknown("connection reset before acknowledgement"))
                        } else if replay_inputs {
                            Err(Status::cancelled("h2 CANCEL before acknowledgement"))
                        } else {
                            Err(Status::resource_exhausted("result budget full"))
                        };
                        let _ = send.send(response).await;
                        break;
                    }
                }
            });
            Ok(tonic::Response::new(
                tokio_stream::wrappers::ReceiverStream::new(receive),
            ))
        }
    }

    #[tokio::test]
    async fn open_and_commit_stop_retrying_when_a_server_stays_exhausted() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use tokio_stream::wrappers::TcpListenerStream;
        for allow_first_open in [false, true] {
            let calls = Arc::new(AtomicUsize::new(0));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let service = ExhaustedWorker {
                calls: calls.clone(),
                allow_first_open,
                replay_inputs: false,
            };
            let task = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(v2::worker_server::WorkerServer::new(service))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
            let mut client = AttemptClient::connect(&endpoint, None).await.unwrap();
            let assignment = v2::Assign {
                total_deadline_ms: 1,
                execution_deadline_ms: 1,
                ..Default::default()
            };
            let limits = v2::Limits {
                max_chunk_bytes: 1024,
                attempt_window_bytes: 4096,
                ..Default::default()
            };
            let timeout = Duration::from_millis(40);
            let result = tokio::time::timeout(Duration::from_secs(2), async {
                match Attempt::open(&mut client, &assignment, &limits, timeout).await {
                    Ok(mut attempt) => {
                        attempt
                            .commit(
                                &mut client,
                                &assignment,
                                &limits,
                                &[],
                                v2::finish::Outcome::Succeeded(v2::Succeeded {}),
                            )
                            .await
                    }
                    Err(error) => Err(error),
                }
            })
            .await;
            task.abort();
            assert_eq!(
                result
                    .expect("retry loop exceeded its deadline")
                    .unwrap_err()
                    .code(),
                tonic::Code::DeadlineExceeded
            );
            let total = calls.load(Ordering::SeqCst);
            assert!(total > 0 && total <= 5, "unexpected retry load: {total}");
        }
    }
    #[tokio::test]
    async fn result_retry_does_not_wait_for_or_buffer_unfinished_input() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use tokio_stream::wrappers::TcpListenerStream;
        let calls = Arc::new(AtomicUsize::new(0));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let service = ExhaustedWorker {
            calls: calls.clone(),
            allow_first_open: true,
            replay_inputs: true,
        };
        let task = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(v2::worker_server::WorkerServer::new(service))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        let mut client = AttemptClient::connect(&endpoint, None).await.unwrap();
        let assignment = v2::Assign {
            inputs_via_attempt: true,
            streaming_input: true,
            total_deadline_ms: 1,
            ..Default::default()
        };
        let limits = v2::Limits {
            max_chunk_bytes: 1024,
            attempt_window_bytes: 4096,
            ..Default::default()
        };
        let mut attempt =
            Attempt::open_stream(&mut client, &assignment, &limits, Duration::from_secs(1))
                .await
                .unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            attempt.commit(
                &mut client,
                &assignment,
                &limits,
                &[],
                v2::finish::Outcome::Succeeded(v2::Succeeded {}),
            ),
        )
        .await;
        task.abort();
        result.expect("commit waited for InputEnd").unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(attempt.pending_input.is_empty());
        assert_eq!(attempt.pending_input_bytes, 0);
    }

    #[tokio::test]
    async fn finish_half_closes_upload_and_drains_grpc_trailer() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};

        struct HalfCloseWorker {
            saw_half_close: Arc<AtomicBool>,
            trailer_sent: Arc<AtomicBool>,
        }

        #[tonic::async_trait]
        impl v2::worker_server::Worker for HalfCloseWorker {
            type SessionStream = ReceiverStream<Result<v2::ServerMessage, Status>>;
            type AttemptStream = ReceiverStream<Result<v2::AttemptDown, Status>>;

            async fn session(
                &self,
                _: tonic::Request<tonic::Streaming<v2::WorkerMessage>>,
            ) -> Result<tonic::Response<Self::SessionStream>, Status> {
                Err(Status::unimplemented("unused"))
            }

            async fn attempt(
                &self,
                request: tonic::Request<tonic::Streaming<v2::AttemptUp>>,
            ) -> Result<tonic::Response<Self::AttemptStream>, Status> {
                let mut inbound = request.into_inner();
                let saw_half_close = Arc::clone(&self.saw_half_close);
                let trailer_sent = Arc::clone(&self.trailer_sent);
                let (tx, rx) = mpsc::channel(4);
                tokio::spawn(async move {
                    let _ = inbound.message().await;
                    let _ = tx
                        .send(Ok(v2::AttemptDown {
                            msg: Some(v2::attempt_down::Msg::Opened(v2::AttemptOpened {
                                resume_from_sequence: 0,
                                terminal_replay: false,
                            })),
                        }))
                        .await;
                    while let Ok(Some(msg)) = inbound.message().await {
                        if matches!(msg.msg, Some(v2::attempt_up::Msg::Finish(_))) {
                            let eof =
                                tokio::time::timeout(Duration::from_secs(1), inbound.message())
                                    .await
                                    .expect("upload should half-close immediately after Finish")
                                    .unwrap();
                            if eof.is_none() {
                                saw_half_close.store(true, Ordering::SeqCst);
                            }
                            let _ = tx
                                .send(Ok(v2::AttemptDown {
                                    msg: Some(v2::attempt_down::Msg::Finished(
                                        v2::AttemptFinished {
                                            status: v2::attempt_finished::Status::Committed as i32,
                                            reason: String::new(),
                                        },
                                    )),
                                }))
                                .await;
                            tokio::time::sleep(Duration::from_millis(30)).await;
                            trailer_sent.store(true, Ordering::SeqCst);
                            drop(tx);
                            break;
                        }
                    }
                });
                Ok(tonic::Response::new(ReceiverStream::new(rx)))
            }
        }

        let saw_half_close = Arc::new(AtomicBool::new(false));
        let trailer_sent = Arc::new(AtomicBool::new(false));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let service = HalfCloseWorker {
            saw_half_close: Arc::clone(&saw_half_close),
            trailer_sent: Arc::clone(&trailer_sent),
        };
        let task = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(v2::worker_server::WorkerServer::new(service))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        let mut client = AttemptClient::connect(&endpoint, None).await.unwrap();
        let assignment = v2::Assign::default();
        let limits = v2::Limits {
            max_chunk_bytes: 1024,
            attempt_window_bytes: 4096,
            ..Default::default()
        };
        let mut attempt = Attempt::open(&mut client, &assignment, &limits, Duration::from_secs(1))
            .await
            .unwrap();
        attempt
            .finish(&[], v2::finish::Outcome::Succeeded(v2::Succeeded {}))
            .await
            .unwrap();
        assert!(
            saw_half_close.load(Ordering::SeqCst),
            "server did not observe upload EOF immediately after Finish"
        );
        assert!(
            trailer_sent.load(Ordering::SeqCst),
            "Attempt::finish returned before gRPC response trailer EOF"
        );
        task.abort();
    }
}
