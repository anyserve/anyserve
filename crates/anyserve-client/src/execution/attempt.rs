use std::collections::{BTreeMap, HashMap, VecDeque};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tonic::Status;

use super::{AttemptClient, AttemptLink, JitteredBackoff, RpcStream, v2};

/// One attempt's ordered data path with a byte window shared by frames and results.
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
    pub terminal_replay: bool,
    pub inputs: Vec<v2::Object>,
    pub params: Bytes,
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
            Self::Single(b) => b,
            Self::Multi(b) => b.into(),
        }
    }
}

struct ReceivedObject {
    data: ReceivedBody,
    uri: Option<String>,
    metadata: HashMap<String, String>,
}

#[cfg(feature = "direct")]
#[derive(Debug)]
pub enum DirectAttemptError {
    Rpc(Status),
    Direct(crate::direct::DirectError),
}

#[cfg(feature = "direct")]
impl std::fmt::Display for DirectAttemptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rpc(s) => write!(f, "control-plane RPC error: {s}"),
            Self::Direct(e) => write!(f, "direct data-plane error: {e}"),
        }
    }
}

#[cfg(feature = "direct")]
impl std::error::Error for DirectAttemptError {}

#[cfg(feature = "direct")]
impl From<Status> for DirectAttemptError {
    fn from(s: Status) -> Self {
        Self::Rpc(s)
    }
}

#[cfg(feature = "direct")]
impl From<crate::direct::DirectError> for DirectAttemptError {
    fn from(e: crate::direct::DirectError) -> Self {
        Self::Direct(e)
    }
}

#[cfg(feature = "direct")]
impl DirectAttemptError {
    pub fn into_status(self) -> Status {
        match self {
            Self::Rpc(s) => s,
            Self::Direct(e) => e.into_status(),
        }
    }
}

#[cfg(feature = "direct")]
macro_rules! forward_attempt_accessors {
    ($ty:ty) => {
        #[cfg(feature = "direct")]
        impl $ty {
            pub fn inputs(&self) -> &[v2::Object] {
                &self.attempt.inputs
            }
            pub fn params(&self) -> &Bytes {
                &self.attempt.params
            }
            pub fn metadata(&self) -> &HashMap<String, String> {
                &self.attempt.metadata
            }
            pub fn terminal_replay(&self) -> bool {
                self.attempt.terminal_replay
            }
            pub fn client_supports_direct(&self) -> bool {
                self.attempt.client_supports_direct()
            }
            pub fn set_handler_duration_ms(&mut self, duration_ms: u64) {
                self.attempt.set_handler_duration_ms(duration_ms);
            }
        }
    };
}

/// Direct-capable attempt with pre-handler input resolution and output staging.
#[cfg(feature = "direct")]
pub struct DirectAttempt {
    attempt: Attempt,
    direct: std::sync::Arc<crate::direct::DirectEndpoint>,
    input_reports: Vec<crate::direct::DirectTransferReport>,
}

#[cfg(feature = "direct")]
forward_attempt_accessors!(DirectAttempt);

#[cfg(feature = "direct")]
impl DirectAttempt {
    pub fn input_reports(&self) -> &[crate::direct::DirectTransferReport] {
        &self.input_reports
    }

    pub fn direct_path(&self) -> Option<crate::direct::DirectPath> {
        self.input_reports.first().map(|r| r.path)
    }

    pub async fn frame(
        &mut self,
        data: Bytes,
        metadata: HashMap<String, String>,
        progress: bool,
    ) -> Result<(), Status> {
        self.attempt.frame(data, metadata, progress).await
    }

    pub async fn finish_succeeded(
        &mut self,
        outputs: Vec<(Bytes, HashMap<String, String>)>,
    ) -> Result<(), DirectAttemptError> {
        let objects = self.stage_objects(inline_objects(outputs))?;
        self.attempt
            .finish(&objects, v2::finish::Outcome::Succeeded(v2::Succeeded {}))
            .await?;
        Ok(())
    }

    pub async fn commit_succeeded(
        &mut self,
        data: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        outputs: Vec<(Bytes, HashMap<String, String>)>,
    ) -> Result<(), DirectAttemptError> {
        self.commit_succeeded_objects(data, assignment, limits, inline_objects(outputs))
            .await
    }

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

    pub async fn finish_failed(&mut self, info: v2::ErrorInfo) -> Result<(), Status> {
        self.attempt
            .finish(&[], v2::finish::Outcome::Failed(info))
            .await
    }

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

/// Direct-capable streaming attempt (`anyserve/p2p-stream/1` or control-plane fallback).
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
forward_attempt_accessors!(DirectStreamAttempt);

#[cfg(feature = "direct")]
impl DirectStreamAttempt {
    pub fn is_p2p(&self) -> bool {
        self.p2p.is_some()
    }
    pub fn direct_path(&self) -> Option<crate::direct::DirectPath> {
        self.p2p.as_ref().map(crate::direct::P2pWorkerStream::path)
    }
    pub fn p2p_bytes_in(&self) -> u64 {
        self.p2p
            .as_ref()
            .map_or(0, crate::direct::P2pWorkerStream::bytes_in)
    }
    pub fn p2p_bytes_out(&self) -> u64 {
        self.p2p
            .as_ref()
            .map_or(0, crate::direct::P2pWorkerStream::bytes_out)
    }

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

    pub async fn frame(
        &mut self,
        data: Bytes,
        metadata: HashMap<String, String>,
        progress: bool,
    ) -> Result<(), Status> {
        if !progress {
            self.has_exposed_output = true;
        }
        if let Some(p2p) = self.p2p.as_mut() {
            return p2p
                .send_output(data, &metadata, progress, &self.cancel)
                .await
                .map_err(crate::direct::DirectError::into_status);
        }
        self.attempt.frame(data, metadata, progress).await
    }

    pub async fn finish_succeeded(
        &mut self,
        outputs: Vec<(Bytes, HashMap<String, String>)>,
    ) -> Result<(), DirectAttemptError> {
        let objects = self.finalize_p2p_objects(inline_objects(outputs)).await?;
        self.attempt
            .finish(&objects, v2::finish::Outcome::Succeeded(v2::Succeeded {}))
            .await?;
        Ok(())
    }

    pub async fn commit_succeeded(
        &mut self,
        data: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        outputs: Vec<(Bytes, HashMap<String, String>)>,
    ) -> Result<(), DirectAttemptError> {
        self.commit_succeeded_objects(data, assignment, limits, inline_objects(outputs))
            .await
    }

    pub async fn commit_succeeded_objects(
        &mut self,
        data: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        outputs: Vec<v2::Object>,
    ) -> Result<(), DirectAttemptError> {
        let objects = self.finalize_p2p_objects(outputs).await?;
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

    async fn notify_p2p_failure(&mut self, info: &mut v2::ErrorInfo) {
        if self.has_exposed_output {
            info.retryable = false;
        }
        if let Some(p2p) = self.p2p.as_mut() {
            p2p.send_error(&info.code, &info.message, info.retryable)
                .await;
        }
    }

    pub async fn finish_failed(&mut self, mut info: v2::ErrorInfo) -> Result<(), Status> {
        self.notify_p2p_failure(&mut info).await;
        self.attempt
            .finish(&[], v2::finish::Outcome::Failed(info))
            .await
    }

    pub async fn commit_failed(
        &mut self,
        data: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        mut info: v2::ErrorInfo,
    ) -> Result<(), Status> {
        self.notify_p2p_failure(&mut info).await;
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

    async fn finalize_p2p_objects(
        &mut self,
        outputs: Vec<v2::Object>,
    ) -> Result<Vec<v2::Object>, crate::direct::DirectError> {
        let p2p_meta = if let Some(p2p) = self.p2p.as_mut() {
            p2p.finish_and_wait_ack(&self.cancel).await?;
            Some((p2p.path(), p2p.bytes_in().saturating_add(p2p.bytes_out())))
        } else {
            None
        };
        if let Some((path, total_bytes)) = p2p_meta
            && outputs.is_empty()
        {
            return Ok(vec![v2::Object {
                body: Some(v2::object::Body::Inline(Bytes::new())),
                metadata: HashMap::from([
                    (
                        crate::DIRECT_PATH_METADATA_KEY.to_owned(),
                        path.as_str().to_owned(),
                    ),
                    (
                        crate::DIRECT_BYTES_METADATA_KEY.to_owned(),
                        total_bytes.to_string(),
                    ),
                    (
                        crate::DIRECT_STREAM_CAPABILITY_KEY.to_owned(),
                        crate::DIRECT_CAPABILITY_VALUE.to_owned(),
                    ),
                    (
                        crate::DIRECT_STREAM_RECEIPT_METADATA_KEY.to_owned(),
                        crate::DIRECT_CAPABILITY_VALUE.to_owned(),
                    ),
                ]),
            }]);
        }
        let mut out = Vec::with_capacity(outputs.len());
        for (idx, mut obj) in outputs.into_iter().enumerate() {
            if idx == 0
                && let Some((path, total_bytes)) = p2p_meta
            {
                let inline_len = match &obj.body {
                    Some(v2::object::Body::Inline(d)) => d.len() as u64,
                    _ => 0,
                };
                obj.metadata.insert(
                    crate::DIRECT_PATH_METADATA_KEY.to_owned(),
                    path.as_str().to_owned(),
                );
                obj.metadata.insert(
                    crate::DIRECT_BYTES_METADATA_KEY.to_owned(),
                    total_bytes.saturating_add(inline_len).to_string(),
                );
                obj.metadata.insert(
                    crate::DIRECT_STREAM_CAPABILITY_KEY.to_owned(),
                    crate::DIRECT_CAPABILITY_VALUE.to_owned(),
                );
            }
            out.push(match obj.body {
                Some(v2::object::Body::Inline(data)) => {
                    self.attempt
                        .stage_direct_output_inner(data, obj.metadata, &self.direct, &[])?
                }
                _ => obj,
            });
        }
        Ok(out)
    }
}

#[cfg(feature = "direct")]
fn inline_objects(outputs: Vec<(Bytes, HashMap<String, String>)>) -> Vec<v2::Object> {
    outputs
        .into_iter()
        .map(|(data, metadata)| v2::Object {
            body: Some(v2::object::Body::Inline(data)),
            metadata,
        })
        .collect()
}

impl Attempt {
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

    #[cfg(feature = "direct")]
    async fn commit_direct_err(
        &mut self,
        client: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        err: crate::direct::DirectError,
    ) -> DirectAttemptError {
        let _ = self
            .commit(
                client,
                assignment,
                limits,
                &[],
                err.to_attempt_failure_outcome(),
            )
            .await;
        DirectAttemptError::Direct(err)
    }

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
        let input_reports = if attempt.terminal_replay {
            Vec::new()
        } else {
            match attempt.resolve_direct_inputs_inner(&direct, cancel).await {
                Ok(r) => r,
                Err(e) => {
                    return Err(attempt
                        .commit_direct_err(client, assignment, limits, e)
                        .await);
                }
            }
        };
        Ok(DirectAttempt {
            attempt,
            direct,
            input_reports,
        })
    }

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
        let mut p2p = None;
        if !attempt.terminal_replay {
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
                    Ok(stream) => p2p = Some(stream),
                    Err(e) => {
                        return Err(attempt
                            .commit_direct_err(client, assignment, limits, e)
                            .await);
                    }
                }
            } else if attempt.has_direct_inputs()
                && let Err(e) = attempt.resolve_direct_inputs_inner(&direct, cancel).await
            {
                return Err(attempt
                    .commit_direct_err(client, assignment, limits, e)
                    .await);
            }
        }
        Ok(DirectStreamAttempt {
            attempt,
            direct,
            p2p,
            cancel: cancel.clone(),
            p2p_seq: 0,
            has_exposed_output: false,
        })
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
                Err(err) if retry_transport(&err) => backoff.wait(deadline).await?,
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
                v2::attempt_down::Msg::Opened(msg) => {
                    attempt.next_sequence = msg
                        .resume_from_sequence
                        .checked_add(1)
                        .ok_or_else(|| Status::out_of_range("frame sequence exhausted"))?;
                    opened = true;
                    attempt.terminal_replay = msg.terminal_replay;
                    if msg.terminal_replay {
                        attempt.input_done = true;
                    }
                    if msg.terminal_replay || !buffered || attempt.input_done {
                        break;
                    }
                }
                v2::attempt_down::Msg::Input(mut input) => {
                    if input.last {
                        attempt.input_done = true;
                        if via_attempt || assignment.streaming_input {
                            attempt.inputs = inputs
                                .into_values()
                                .map(|o| v2::Object {
                                    body: Some(match o.uri {
                                        Some(uri) => v2::object::Body::Uri(uri),
                                        None => v2::object::Body::Inline(o.data.into_bytes()),
                                    }),
                                    metadata: o.metadata,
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
                    } else if let Some(index) = input.object_index {
                        let data = std::mem::take(&mut input.data);
                        inputs
                            .entry(index)
                            .or_insert_with(|| ReceivedObject {
                                data: ReceivedBody::Empty,
                                uri: (!input.uri.is_empty())
                                    .then(|| std::mem::take(&mut input.uri)),
                                metadata: std::mem::take(&mut input.metadata),
                            })
                            .data
                            .push(data);
                    }
                }
                v2::attempt_down::Msg::Ack(_) => {}
                v2::attempt_down::Msg::Finished(msg) => return Err(finish_status(msg)),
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
            + metadata
                .iter()
                .map(|(k, v)| k.len() + v.len())
                .sum::<usize>();
        let payload = self
            .window_bytes
            .checked_sub(overhead)
            .filter(|&size| size > 0)
            .ok_or_else(|| Status::resource_exhausted("frame metadata exceeds the attempt window"))?
            .min(self.chunk_bytes);
        if self.unacked.capacity() == 0 {
            self.unacked.reserve(32);
        }
        let chunks = data.len().div_ceil(payload).max(1);
        for idx in 0..chunks {
            let chunk = if chunks == 1 {
                data.clone()
            } else {
                let start = idx * payload;
                data.slice(start..(start + payload).min(data.len()))
            };
            let charged = chunk.len() + overhead;
            self.reserve(charged).await?;
            let sequence = self.next_sequence;
            let frame_meta = if idx + 1 == chunks {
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

    pub fn set_handler_duration_ms(&mut self, duration_ms: u64) {
        self.handler_duration_ms = Some(duration_ms);
    }

    pub fn client_supports_direct(&self) -> bool {
        self.metadata
            .get(crate::DIRECT_CAPABILITY_KEY)
            .is_some_and(|v| v == crate::DIRECT_CAPABILITY_VALUE)
    }

    pub fn has_direct_inputs(&self) -> bool {
        self.inputs
            .iter()
            .any(|o| matches!(&o.body, Some(v2::object::Body::Uri(u)) if crate::is_direct_uri(u)))
    }

    pub fn has_direct_stream_uri(&self) -> bool {
        self.metadata
            .get(crate::DIRECT_STREAM_URI_METADATA_KEY)
            .is_some_and(|u| crate::is_direct_uri(u))
    }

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
        crate::direct::resolve_direct_outputs(direct, cancel, &mut self.inputs, Some(&mut reports))
            .await?;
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
        let input_bytes: u64 = input_reports.iter().map(|r| r.bytes).sum();
        if self.client_supports_direct() && data.len() >= direct.config().threshold_bytes {
            let (uri, sha256, size_bytes) = direct.stage_output(data)?;
            let path = input_reports
                .first()
                .map_or(crate::direct::DirectPath::Direct, |r| r.path);
            metadata.insert(crate::OBJECT_SHA256_METADATA_KEY.to_owned(), sha256);
            metadata.insert(
                crate::OBJECT_SIZE_METADATA_KEY.to_owned(),
                size_bytes.to_string(),
            );
            metadata.insert(
                crate::DIRECT_PATH_METADATA_KEY.to_owned(),
                path.as_str().to_owned(),
            );
            metadata.insert(
                crate::DIRECT_BYTES_METADATA_KEY.to_owned(),
                size_bytes.saturating_add(input_bytes).to_string(),
            );
            return Ok(v2::Object {
                body: Some(v2::object::Body::Uri(uri)),
                metadata,
            });
        }
        if let Some(first) = input_reports.first() {
            metadata
                .entry(crate::DIRECT_PATH_METADATA_KEY.to_owned())
                .or_insert_with(|| first.path.as_str().to_owned());
            metadata
                .entry(crate::DIRECT_BYTES_METADATA_KEY.to_owned())
                .or_insert_with(|| input_bytes.to_string());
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
        if outputs
            .iter()
            .any(|o| matches!(&o.body, Some(v2::object::Body::Uri(u)) if u.is_empty()))
        {
            return Err(Status::invalid_argument("object URI must not be empty"));
        }
        for (index, object) in outputs.iter().enumerate() {
            let (data, uri) = match &object.body {
                Some(v2::object::Body::Inline(d)) => (d.clone(), String::new()),
                Some(v2::object::Body::Uri(u)) => (Bytes::new(), u.clone()),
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
            } else {
                let mut offset = 0;
                while offset < data.len() {
                    let end = (offset + self.chunk_bytes).min(data.len());
                    let slice = if offset == 0 && end == data.len() {
                        data.clone()
                    } else {
                        data.slice(offset..end)
                    };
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
                v2::attempt_down::Msg::Finished(msg) => {
                    if matches!(self.events, RpcStream::Grpc(_)) {
                        let _ = self.events.message().await;
                    }
                    return match v2::attempt_finished::Status::try_from(msg.status) {
                        Ok(v2::attempt_finished::Status::Committed) => Ok(()),
                        _ => Err(finish_status(msg)),
                    };
                }
                msg => self.ack(msg)?,
            }
        }
    }

    pub async fn commit(
        &mut self,
        data: &mut AttemptClient,
        assignment: &v2::Assign,
        limits: &v2::Limits,
        mut outputs: &[v2::Object],
        mut outcome: v2::finish::Outcome,
    ) -> Result<(), Status> {
        let deadline = retry_deadline(self.heartbeat_timeout)?;
        let saved_duration = self.effective_handler_duration_ms();
        let last_frame = self.next_sequence - 1;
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
                Err(err) if retry_transport(&err) => loop {
                    backoff.wait(deadline).await?;
                    let reopened = tokio::time::timeout_at(
                        deadline,
                        Self::open_once(data, assignment, limits, false, self.heartbeat_timeout),
                    )
                    .await
                    .map_err(|_| retry_expired())?;
                    match reopened {
                        Ok(mut next) => {
                            let resume_from = next.next_sequence - 1;
                            if !next.terminal_replay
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
                            next.discard_input = true;
                            next.handler_duration_ms = Some(saved_duration);
                            *self = next;
                            break;
                        }
                        Err(e) if retry_transport(&e) => continue,
                        Err(e) => return Err(e),
                    }
                },
                Err(err) => return Err(err),
            }
        }
    }

    async fn reserve(&mut self, bytes: usize) -> Result<(), Status> {
        while self.frame_bytes
            + (self.result_sent.saturating_sub(self.result_acked) as usize)
            + bytes
            > self.window_bytes
        {
            let msg = self.receive().await?;
            self.ack(msg)?;
        }
        Ok(())
    }

    fn ack(&mut self, message: v2::attempt_down::Msg) -> Result<(), Status> {
        match message {
            v2::attempt_down::Msg::Ack(ack) => {
                while self
                    .unacked
                    .front()
                    .is_some_and(|(seq, _)| *seq <= ack.up_to_sequence)
                {
                    let (_, bytes) = self.unacked.pop_front().unwrap();
                    self.frame_bytes -= bytes;
                }
                self.result_acked = self
                    .result_acked
                    .max(ack.result_bytes.min(self.result_sent));
                Ok(())
            }
            v2::attempt_down::Msg::Finished(msg) => Err(finish_status(msg)),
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
        self.send
            .as_ref()
            .ok_or_else(|| Status::unavailable("attempt upload closed"))?
            .send(v2::AttemptUp { msg: Some(message) })
            .await
            .map_err(|_| Status::unavailable("attempt upload closed"))
    }

    async fn receive(&mut self) -> Result<v2::attempt_down::Msg, Status> {
        self.events
            .message()
            .await?
            .and_then(|m| m.msg)
            .ok_or_else(|| Status::unavailable("attempt ended without a terminal acknowledgement"))
    }
}

fn finish_status(msg: v2::AttemptFinished) -> Status {
    match v2::attempt_finished::Status::try_from(msg.status) {
        Ok(v2::attempt_finished::Status::Fenced) => Status::failed_precondition(msg.reason),
        Ok(v2::attempt_finished::Status::Committed) => {
            Status::already_exists("attempt already committed")
        }
        _ => Status::aborted(msg.reason),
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
            .map(|(k, v)| k.len() + v.len())
            .sum::<usize>()
}

fn retry_expired() -> Status {
    Status::deadline_exceeded("attempt delivery deadline elapsed")
}

fn retry_deadline(heartbeat_timeout: Duration) -> Result<Instant, Status> {
    Instant::now()
        .checked_add(heartbeat_timeout.saturating_mul(4))
        .ok_or_else(|| Status::invalid_argument("attempt retry window is out of range"))
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    use tokio::sync::Notify;
    use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
    use tonic::{Request, Response, Streaming};

    use super::*;

    struct MockWorker {
        calls: Arc<AtomicUsize>,
        resume_from: u64,
        terminal_replay: bool,
        always_exhausted: bool,
        fail_first_finish: bool,
        replay_inputs: bool,
        cut: Arc<Notify>,
        saw_half_close: Arc<AtomicBool>,
        finishes: mpsc::UnboundedSender<(v2::Finish, Vec<v2::ResultChunk>)>,
    }

    fn down(msg: v2::attempt_down::Msg) -> Result<v2::AttemptDown, Status> {
        Ok(v2::AttemptDown { msg: Some(msg) })
    }

    #[tonic::async_trait]
    impl v2::worker_server::Worker for MockWorker {
        type SessionStream = ReceiverStream<Result<v2::ServerMessage, Status>>;
        type AttemptStream = ReceiverStream<Result<v2::AttemptDown, Status>>;

        async fn session(
            &self,
            _: Request<Streaming<v2::WorkerMessage>>,
        ) -> Result<Response<Self::SessionStream>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn attempt(
            &self,
            req: Request<Streaming<v2::AttemptUp>>,
        ) -> Result<Response<Self::AttemptStream>, Status> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if self.always_exhausted {
                return Err(Status::resource_exhausted("budget full"));
            }
            let mut inbound = req.into_inner();
            let _ = inbound.message().await?;
            let (tx, rx) = mpsc::channel(4);
            let _ = tx
                .send(down(v2::attempt_down::Msg::Opened(v2::AttemptOpened {
                    resume_from_sequence: if call == 0 { 0 } else { self.resume_from },
                    terminal_replay: call > 0 && self.terminal_replay,
                })))
                .await;
            if self.replay_inputs {
                let _ = tx
                    .send(down(v2::attempt_down::Msg::Input(v2::InputData {
                        data: vec![0; 512].into(),
                        object_index: Some(0),
                        ..Default::default()
                    })))
                    .await;
            }
            let (cut, saw_hc, finishes, fail_first, replay_inputs) = (
                Arc::clone(&self.cut),
                Arc::clone(&self.saw_half_close),
                self.finishes.clone(),
                self.fail_first_finish,
                self.replay_inputs,
            );
            tokio::spawn(async move {
                let mut results = Vec::new();
                while let Ok(Some(msg)) = inbound.message().await {
                    match msg.msg {
                        Some(v2::attempt_up::Msg::Frame(f)) if call == 0 => {
                            if f.sequence == 2 {
                                cut.notified().await;
                                let _ = tx.send(Err(Status::unavailable("interrupted"))).await;
                                break;
                            }
                            let _ = tx
                                .send(down(v2::attempt_down::Msg::Ack(v2::Ack {
                                    up_to_sequence: f.sequence,
                                    result_bytes: 0,
                                })))
                                .await;
                        }
                        Some(v2::attempt_up::Msg::Result(r)) => results.push(r),
                        Some(v2::attempt_up::Msg::Finish(f)) => {
                            if matches!(
                                tokio::time::timeout(Duration::from_secs(1), inbound.message())
                                    .await,
                                Ok(Ok(None))
                            ) {
                                saw_hc.store(true, Ordering::SeqCst);
                            }
                            let _ = finishes.send((f, results));
                            let reply = if (fail_first && call <= 1) || (replay_inputs && call < 2)
                            {
                                Err(Status::unknown("ack lost"))
                            } else {
                                down(v2::attempt_down::Msg::Finished(v2::AttemptFinished {
                                    status: v2::attempt_finished::Status::Committed as i32,
                                    reason: String::new(),
                                }))
                            };
                            let _ = tx.send(reply).await;
                            break;
                        }
                        _ => {}
                    }
                }
                drop(tx);
                while let Ok(Some(_)) = inbound.message().await {}
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        }
    }

    async fn spawn(worker: MockWorker) -> (AttemptClient, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ep = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(v2::worker_server::WorkerServer::new(worker))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        (AttemptClient::connect(&ep, None).await.unwrap(), task)
    }

    fn limits() -> v2::Limits {
        v2::Limits {
            max_chunk_bytes: 1024,
            attempt_window_bytes: 4096,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn backoff_deadline_and_exhausted_retry_cap() {
        let mut backoff = JitteredBackoff::new(100, 500);
        for base in [100, 200, 400, 500, 500] {
            let d = backoff.delay();
            assert!(d >= Duration::from_millis(base / 2) && d <= Duration::from_millis(base));
        }
        assert_eq!(
            backoff.wait(Instant::now()).await.unwrap_err().code(),
            tonic::Code::DeadlineExceeded
        );
        let calls = Arc::new(AtomicUsize::new(0));
        let (tx, _rx) = mpsc::unbounded_channel();
        let (mut client, srv) = spawn(MockWorker {
            calls: Arc::clone(&calls),
            resume_from: 0,
            terminal_replay: false,
            always_exhausted: true,
            fail_first_finish: false,
            replay_inputs: false,
            cut: Arc::new(Notify::new()),
            saw_half_close: Arc::new(AtomicBool::new(false)),
            finishes: tx,
        })
        .await;
        let err = Attempt::open(
            &mut client,
            &v2::Assign::default(),
            &limits(),
            Duration::from_millis(30),
        )
        .await
        .err()
        .unwrap();
        srv.abort();
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
        assert!((1..=5).contains(&calls.load(Ordering::SeqCst)));
    }

    #[tokio::test]
    async fn finish_validates_empty_uri_half_closes_and_recovers_reopened_frames() {
        // 1. Empty URI rejected pre-send; valid URI + half-close succeeds.
        let (tx, mut observed) = mpsc::unbounded_channel();
        let saw_hc = Arc::new(AtomicBool::new(false));
        let (mut client, srv) = spawn(MockWorker {
            calls: Arc::new(AtomicUsize::new(0)),
            resume_from: 0,
            terminal_replay: false,
            always_exhausted: false,
            fail_first_finish: false,
            replay_inputs: false,
            cut: Arc::new(Notify::new()),
            saw_half_close: Arc::clone(&saw_hc),
            finishes: tx,
        })
        .await;
        let mut att = Attempt::open(
            &mut client,
            &v2::Assign::default(),
            &limits(),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        let bad = v2::Object {
            body: Some(v2::object::Body::Uri(String::new())),
            ..Default::default()
        };
        assert_eq!(
            att.finish(&[bad], v2::finish::Outcome::Succeeded(v2::Succeeded {}))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        let ok_uri = v2::Object {
            body: Some(v2::object::Body::Uri("rel/file.bin".into())),
            ..Default::default()
        };
        att.finish(&[ok_uri], v2::finish::Outcome::Succeeded(v2::Succeeded {}))
            .await
            .unwrap();
        assert!(saw_hc.load(Ordering::SeqCst));
        let (_, res) = observed.try_recv().unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].uri, "rel/file.bin");
        srv.abort();

        // 2. Live reopen with missing frames converts to output_interrupted (even across 2 retries);
        //    complete frame prefix & terminal_replay preserve original result.
        for (resume_from, terminal_replay, fail_first, expect_ok) in [
            (1, false, true, false),
            (2, false, false, true),
            (0, true, false, true),
        ] {
            let cut = Arc::new(Notify::new());
            let (tx, mut observed) = mpsc::unbounded_channel();
            let (mut client, srv) = spawn(MockWorker {
                calls: Arc::new(AtomicUsize::new(0)),
                resume_from,
                terminal_replay,
                always_exhausted: false,
                fail_first_finish: fail_first,
                replay_inputs: false,
                cut: Arc::clone(&cut),
                saw_half_close: Arc::new(AtomicBool::new(false)),
                finishes: tx,
            })
            .await;
            let assign = v2::Assign {
                lease_id: "l1".into(),
                ..Default::default()
            };
            let mut att = Attempt::open(&mut client, &assign, &limits(), Duration::from_secs(1))
                .await
                .unwrap();
            att.frame(Bytes::from_static(b"a"), HashMap::new(), false)
                .await
                .unwrap();
            att.frame(Bytes::from_static(b"b"), HashMap::new(), false)
                .await
                .unwrap();
            cut.notify_one();
            let out = [v2::Object {
                body: Some(v2::object::Body::Inline(Bytes::from_static(b"ok"))),
                ..Default::default()
            }];
            att.commit(
                &mut client,
                &assign,
                &limits(),
                &out,
                v2::finish::Outcome::Succeeded(v2::Succeeded {}),
            )
            .await
            .unwrap();
            let (fin, res) = observed.try_recv().unwrap();
            if expect_ok {
                assert!(matches!(
                    fin.outcome,
                    Some(v2::finish::Outcome::Succeeded(_))
                ));
                assert_eq!(res[0].data.as_ref(), b"ok");
            } else {
                let Some(v2::finish::Outcome::Failed(err)) = fin.outcome else {
                    panic!("expected output_interrupted failure");
                };
                assert_eq!(err.code, "output_interrupted");
                assert!(err.retryable && res.is_empty());
            }
            srv.abort();
        }

        // 3. Commit retry discards unfinished streaming input without waiting for InputEnd.
        let calls = Arc::new(AtomicUsize::new(0));
        let (tx, _obs) = mpsc::unbounded_channel();
        let (mut client, srv) = spawn(MockWorker {
            calls: Arc::clone(&calls),
            resume_from: 0,
            terminal_replay: false,
            always_exhausted: false,
            fail_first_finish: false,
            replay_inputs: true,
            cut: Arc::new(Notify::new()),
            saw_half_close: Arc::new(AtomicBool::new(false)),
            finishes: tx,
        })
        .await;
        let assign = v2::Assign {
            inputs_via_attempt: true,
            streaming_input: true,
            ..Default::default()
        };
        let mut att = Attempt::open_stream(&mut client, &assign, &limits(), Duration::from_secs(1))
            .await
            .unwrap();
        att.commit(
            &mut client,
            &assign,
            &limits(),
            &[],
            v2::finish::Outcome::Succeeded(v2::Succeeded {}),
        )
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(att.pending_input.is_empty() && att.pending_input_bytes == 0);
        srv.abort();
    }
}
