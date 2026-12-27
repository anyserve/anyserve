//! Cloudflare Durable Object SQLite + R2 journal backend.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use reqwest::StatusCode;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::oneshot;

use crate::error::RuntimeError;
use crate::journal::{
    ActiveTermSlot, BoxFuture, CommitOutcome, JournalBackend, JournalOp, JournalQueue, Leadership,
    Recovery, RenewOutcome, StoredJob, StoredJobPreview, StoredSpec, StoredSpecRef,
    decode_worker_records, isolate_failed_batch, reserve_loaded_results, scoped_scan_cursor,
    state_from_text, state_text,
};
use crate::runtime::api::{
    CloudflareJournalConfig, INSPECTION_PREVIEW_BYTES, JobSpec, JobState, JournalConfig,
    JournalStats, Metadata, Object, ObjectPreview,
};
use crate::runtime::events::ByteBudget;
use crate::runtime::identity::decode_scoped_id;

const PURGE_BATCH: usize = 500;
const DEFAULT_HTTP_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) struct CloudflareJournal {
    client: reqwest::Client,
    endpoint: String,
    config: CloudflareJournalConfig,
    holder_id: String,
    queue: JournalQueue,
    active_term: Arc<ActiveTermSlot>,
}

impl CloudflareJournal {
    pub(crate) async fn open(journal: &JournalConfig) -> Result<Arc<dyn JournalBackend>> {
        Ok(Self::open_concrete(journal).await?)
    }

    pub(crate) async fn open_concrete(journal: &JournalConfig) -> Result<Arc<Self>> {
        if journal.postgres.is_some() {
            bail!("cannot configure both Cloudflare and PostgreSQL journal backends");
        }
        let config = journal
            .cloudflare
            .as_ref()
            .context("Cloudflare journal config missing")?;
        let endpoint = normalize_endpoint(&config.endpoint)?;
        let lease_ms = u64::try_from(config.lease_duration.as_millis()).unwrap_or(u64::MAX);
        let poll_ms = u64::try_from(config.poll_interval.as_millis()).unwrap_or(u64::MAX);
        if !(50..=300_000).contains(&lease_ms)
            || poll_ms < 10
            || poll_ms > lease_ms / 2
            || journal.queue_capacity == 0
            || journal.max_batch == 0
            || !journal.full_sync
            || journal.max_bytes.is_some()
        {
            bail!(
                "invalid Cloudflare lease/poll/queue configuration; full_sync must be true and max_bytes is SQLite-only"
            );
        }

        let mut headers = HeaderMap::new();
        if let Some(token) = config
            .auth_token
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
        {
            let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
                .context("invalid Cloudflare journal auth_token")?;
            value.set_sensitive(true);
            headers.insert(AUTHORIZATION, value);
        }
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(DEFAULT_HTTP_TIMEOUT)
            .build()
            .context("build Cloudflare journal HTTP client")?;

        let holder_id = uuid::Uuid::new_v4().to_string();
        let active_term = Arc::new(ActiveTermSlot::new());
        let (qc, qe, qh, qt) = (
            client.clone(),
            endpoint.clone(),
            holder_id.clone(),
            Arc::clone(&active_term),
        );
        let queue = JournalQueue::spawn(
            "Cloudflare",
            journal.queue_capacity,
            journal.max_batch,
            move |term, ops| {
                let (c, e, h, t) = (qc.clone(), qe.clone(), qh.clone(), Arc::clone(&qt));
                Box::pin(async move { commit_batch_inner(&c, &e, &h, term, &ops, &t, true).await })
            },
        );
        Ok(Arc::new(Self {
            client,
            endpoint,
            config: config.clone(),
            holder_id,
            queue,
            active_term,
        }))
    }
}

impl JournalBackend for CloudflareJournal {
    fn try_acquire_leadership(&self) -> BoxFuture<'_, Result<Option<Leadership>>> {
        Box::pin(async move {
            let lease_ms =
                u64::try_from(self.config.lease_duration.as_millis()).unwrap_or(u64::MAX);
            let started = Instant::now();
            let acquire_timeout = self
                .config
                .lease_duration
                .clamp(Duration::from_millis(500), Duration::from_secs(15));
            let resp: AcquireResponse = post_json(
                &self.client,
                &self.endpoint,
                "acquire",
                &json!({ "holder_id": self.holder_id, "lease_duration_ms": lease_ms }),
                Some(acquire_timeout),
            )
            .await?;
            if !resp.acquired {
                return Ok(None);
            }
            let term = resp
                .term
                .context("missing term in /v1/acquire response when acquired=true")?;
            if started.elapsed() >= self.config.lease_duration {
                let _ = send_relinquish(&self.client, &self.endpoint, &self.holder_id, term).await;
                return Ok(None);
            }
            let active = resp
                .active
                .into_iter()
                .map(|j| j.into_stored_job(true, false))
                .collect::<Result<Vec<_>>>()?;
            let recovery = Recovery {
                generation: term,
                active,
                terminal: Vec::new(),
                workers: decode_worker_records(resp.workers),
                live_settings_json: None,
            };

            let (rc, re, rh) = (
                self.client.clone(),
                self.endpoint.clone(),
                self.holder_id.clone(),
            );
            let (qc, qe, qh) = (
                self.client.clone(),
                self.endpoint.clone(),
                self.holder_id.clone(),
            );
            let lease = self.active_term.spawn_lease_renewal(
                term,
                self.config.lease_duration,
                started,
                move |req_timeout| {
                    let (c, e, h) = (rc.clone(), re.clone(), rh.clone());
                    Box::pin(async move {
                        match post_json_detailed::<_, OkResponse>(
                            &c,
                            &e,
                            "renew",
                            &json!({ "holder_id": h, "term": term, "lease_duration_ms": lease_ms }),
                            Some(req_timeout),
                        )
                        .await
                        {
                            Ok(OkResponse { ok: true }) => RenewOutcome::Renewed,
                            Ok(OkResponse { ok: false }) => RenewOutcome::Lost,
                            Err(err) if err.is_auth() => RenewOutcome::Lost,
                            Err(err) => RenewOutcome::Retry(err.message),
                        }
                    })
                },
                move || {
                    let (c, e, h) = (qc.clone(), qe.clone(), qh.clone());
                    Box::pin(async move {
                        let _ = send_relinquish(&c, &e, &h, term).await;
                    })
                },
            );
            Ok(Some(Leadership {
                term,
                recovery,
                lease,
            }))
        })
    }

    fn standby_poll_interval(&self) -> Duration {
        self.config.poll_interval
    }

    fn enqueue(
        &self,
        term: u64,
        op: JournalOp,
    ) -> Result<oneshot::Receiver<CommitOutcome>, RuntimeError> {
        self.queue.enqueue(term, op)
    }

    fn spec_hash<'a>(&'a self, job_id: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        Box::pin(async move {
            let resp: SpecHashResponse = post_json(
                &self.client,
                &self.endpoint,
                "spec_hash",
                &json!({ "job_id": job_id }),
                None,
            )
            .await?;
            Ok(resp.spec_hash)
        })
    }

    fn receipt<'a>(&'a self, lease_id: &'a str) -> BoxFuture<'a, Result<Option<(String, String)>>> {
        Box::pin(async move {
            let resp: ReceiptResponse = post_json(
                &self.client,
                &self.endpoint,
                "receipt",
                &json!({ "lease_id": lease_id }),
                None,
            )
            .await?;
            Ok(resp.receipt.map(|r| (r.job_id, r.result_digest)))
        })
    }

    fn load_job<'a>(
        &'a self,
        job_id: &'a str,
        include_outputs: bool,
        result_budget: Arc<ByteBudget>,
    ) -> BoxFuture<'a, Result<Option<StoredJob>>> {
        Box::pin(async move {
            let resp: LoadJobResponse = post_json(
                &self.client,
                &self.endpoint,
                "load_job",
                &json!({
                    "job_id": job_id,
                    "include_inputs": false,
                    "include_outputs": include_outputs,
                    "max_output_bytes": null,
                }),
                None,
            )
            .await?;
            if resp.budget_exceeded {
                return Err(RuntimeError::exhausted(
                    "result budget is exhausted; retry the read later",
                )
                .into());
            }
            let Some(wire_job) = resp.job else {
                return Ok(None);
            };
            let mut job = wire_job.into_stored_job(false, include_outputs)?;
            if !include_outputs || job.state != JobState::Succeeded {
                job.outputs.clear();
                return Ok(Some(job));
            }
            reserve_loaded_results(&mut job.outputs, result_budget)?;
            Ok(Some(job))
        })
    }

    fn load_job_preview<'a>(
        &'a self,
        job_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<StoredJobPreview>>> {
        Box::pin(async move {
            let resp: LoadJobPreviewResponse = post_json(
                &self.client,
                &self.endpoint,
                "load_job_preview",
                &json!({ "job_id": job_id, "preview_bytes": INSPECTION_PREVIEW_BYTES }),
                None,
            )
            .await?;
            let Some(wire_job) = resp.job else {
                return Ok(None);
            };
            let job = wire_job.into_stored_job(false, false)?;
            let previews = if job.state == JobState::Succeeded {
                resp.output_previews
                    .into_iter()
                    .map(WireObjectPreview::into_preview)
                    .collect::<Result<Vec<_>>>()?
            } else {
                Vec::new()
            };
            Ok(Some((job, previews)))
        })
    }

    fn scan_jobs<'a>(
        &'a self,
        from_ms: u64,
        to_ms: u64,
        before: Option<(u64, String)>,
        namespace: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<StoredJob>>> {
        Box::pin(async move {
            let before = scoped_scan_cursor(before, namespace)
                .map(|(created_at_ms, job_id)| json!({ "created_at_ms": created_at_ms, "job_id": job_id }));
            let resp: ScanJobsResponse = post_json(
                &self.client,
                &self.endpoint,
                "scan_jobs",
                &json!({
                    "from_ms": from_ms,
                    "to_ms": to_ms,
                    "before": before,
                    "namespace": namespace,
                    "limit": limit.max(1),
                }),
                None,
            )
            .await?;
            resp.jobs
                .into_iter()
                .map(|j| j.into_stored_job(false, false))
                .collect()
        })
    }

    fn purge<'a>(&'a self, term: u64, before_ms: u64) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let mut total = 0usize;
            loop {
                let resp: PurgeResponse = post_json(
                    &self.client,
                    &self.endpoint,
                    "purge",
                    &json!({
                        "holder_id": self.holder_id,
                        "term": term,
                        "before_ms": before_ms,
                        "batch_limit": PURGE_BATCH,
                    }),
                    None,
                )
                .await?;
                if resp.fenced {
                    self.active_term.signal_lost(term);
                    bail!("Cloudflare scheduler lease lost during purge");
                }
                total += resp.deleted;
                if resp.deleted < PURGE_BATCH {
                    return Ok(total);
                }
            }
        })
    }

    fn stats(&self) -> JournalStats {
        self.queue.stats()
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.queue.close(None, Duration::from_secs(5)))
    }
}

fn normalize_endpoint(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        bail!("Cloudflare journal endpoint must not be empty");
    }
    let uri: http::Uri = trimmed
        .parse()
        .context("invalid Cloudflare journal endpoint URI")?;
    let scheme = uri
        .scheme_str()
        .ok_or_else(|| anyhow!("Cloudflare journal endpoint must include http:// or https://"))?;
    if !matches!(scheme, "http" | "https") || uri.authority().is_none() {
        bail!("Cloudflare journal endpoint must be an http:// or https:// URL with authority");
    }
    Ok(trimmed.to_string())
}

async fn send_relinquish(
    client: &reqwest::Client,
    endpoint: &str,
    holder_id: &str,
    term: u64,
) -> Result<bool> {
    let resp: OkResponse = post_json(
        client,
        endpoint,
        "relinquish",
        &json!({ "holder_id": holder_id, "term": term }),
        Some(Duration::from_secs(2)),
    )
    .await?;
    Ok(resp.ok)
}

struct HttpFailure {
    status: Option<StatusCode>,
    message: String,
}

impl HttpFailure {
    fn is_auth(&self) -> bool {
        self.status
            .is_some_and(|c| matches!(c, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN))
    }
}

async fn post_json<Req: Serialize + ?Sized, Resp: for<'de> Deserialize<'de>>(
    client: &reqwest::Client,
    endpoint: &str,
    op: &str,
    body: &Req,
    timeout: Option<Duration>,
) -> Result<Resp> {
    post_json_detailed(client, endpoint, op, body, timeout)
        .await
        .map_err(|err| anyhow!(err.message))
}

async fn post_json_detailed<Req: Serialize + ?Sized, Resp: for<'de> Deserialize<'de>>(
    client: &reqwest::Client,
    endpoint: &str,
    op: &str,
    body: &Req,
    timeout: Option<Duration>,
) -> std::result::Result<Resp, HttpFailure> {
    let mut req = client.post(format!("{endpoint}/v1/{op}")).json(body);
    if let Some(t) = timeout {
        req = req.timeout(t);
    }
    let response = req.send().await.map_err(|err| HttpFailure {
        status: err.status(),
        message: format!("POST /v1/{op} transport error: {err}"),
    })?;
    let status = response.status();
    if !status.is_success() {
        let text = response.text().await.unwrap_or_default();
        return Err(HttpFailure {
            status: Some(status),
            message: format!("POST /v1/{op} returned HTTP {status}: {text}"),
        });
    }
    response.json::<Resp>().await.map_err(|err| HttpFailure {
        status: Some(status),
        message: format!("decode /v1/{op} response JSON: {err}"),
    })
}

enum CommitHttpResult {
    Response(CommitBatchResponse),
    Rejected(String),
    Ambiguous(String),
}

async fn send_commit_batch(
    client: &reqwest::Client,
    endpoint: &str,
    holder_id: &str,
    term: u64,
    ops: &[JournalOp],
) -> CommitHttpResult {
    let wire_ops = match ops
        .iter()
        .map(WireCommitOp::try_from)
        .collect::<Result<Vec<_>>>()
    {
        Ok(v) => v,
        Err(err) => return CommitHttpResult::Rejected(format!("encode commit op: {err:#}")),
    };
    #[derive(Serialize)]
    struct CommitBatchRequest<'a> {
        holder_id: &'a str,
        term: u64,
        ops: Vec<WireCommitOp>,
    }
    let response = match client
        .post(format!("{endpoint}/v1/commit_batch"))
        .json(&CommitBatchRequest {
            holder_id,
            term,
            ops: wire_ops,
        })
        .send()
        .await
    {
        Ok(r) => r,
        Err(err) => {
            return CommitHttpResult::Ambiguous(format!(
                "POST /v1/commit_batch transport error: {err}"
            ));
        }
    };
    let status = response.status();
    if status.is_success() {
        return match response.json::<CommitBatchResponse>().await {
            Ok(parsed) => CommitHttpResult::Response(parsed),
            Err(err) => CommitHttpResult::Ambiguous(format!("decode /v1/commit_batch JSON: {err}")),
        };
    }
    let text = response.text().await.unwrap_or_default();
    let msg = format!("POST /v1/commit_batch HTTP {status}: {text}");
    if status.is_client_error() {
        CommitHttpResult::Rejected(msg)
    } else {
        CommitHttpResult::Ambiguous(msg)
    }
}

async fn fetch_wire_job_meta(
    client: &reqwest::Client,
    endpoint: &str,
    job_id: &str,
) -> Result<Option<WireStoredJob>> {
    let resp: LoadJobResponse = post_json(
        client,
        endpoint,
        "load_job",
        &json!({
            "job_id": job_id,
            "include_inputs": false,
            "include_outputs": false,
            "max_output_bytes": null,
        }),
        Some(Duration::from_secs(5)),
    )
    .await?;
    Ok(resp.job)
}

async fn verify_op(client: &reqwest::Client, endpoint: &str, op: &JournalOp) -> Result<bool> {
    match op {
        JournalOp::Accept(r) => {
            let resp: SpecHashResponse = post_json(
                client,
                endpoint,
                "spec_hash",
                &json!({ "job_id": r.job_id }),
                Some(Duration::from_secs(5)),
            )
            .await?;
            Ok(resp.spec_hash.is_some())
        }
        JournalOp::AttemptStart(r) => Ok(fetch_wire_job_meta(client, endpoint, &r.job_id)
            .await?
            .is_some_and(|j| j.attempt_count >= r.attempt_number)),
        JournalOp::Terminal(r) => Ok(fetch_wire_job_meta(client, endpoint, &r.job_id)
            .await?
            .is_some_and(|j| j.state == state_text(r.state))),
        JournalOp::Probe => {
            let _: SpecHashResponse = post_json(
                client,
                endpoint,
                "spec_hash",
                &json!({ "job_id": "__probe__" }),
                Some(Duration::from_secs(5)),
            )
            .await?;
            Ok(false)
        }
        JournalOp::WorkerUpsert(_) | JournalOp::WorkerForget { .. } => Ok(true),
    }
}

async fn commit_batch_inner(
    client: &reqwest::Client,
    endpoint: &str,
    holder_id: &str,
    term: u64,
    ops: &[JournalOp],
    active_term: &ActiveTermSlot,
    allow_split: bool,
) -> Option<Vec<CommitOutcome>> {
    let split_or_rollback = |reason: String| async move {
        Some(
            isolate_failed_batch(ops, allow_split, reason, |op| {
                Box::pin(commit_batch_inner(
                    client,
                    endpoint,
                    holder_id,
                    term,
                    std::slice::from_ref(op),
                    active_term,
                    false,
                ))
            })
            .await,
        )
    };
    match send_commit_batch(client, endpoint, holder_id, term, ops).await {
        CommitHttpResult::Response(resp) => match resp.outcome.as_str() {
            "committed" => None,
            "fenced" => {
                let reason = resp
                    .reason
                    .unwrap_or_else(|| "Cloudflare scheduler lease expired or superseded".into());
                active_term.signal_lost(term);
                Some(vec![CommitOutcome::Fenced(reason); ops.len()])
            }
            "rolled_back" => {
                let reason = resp
                    .reason
                    .unwrap_or_else(|| "Cloudflare journal commit rolled back".into());
                split_or_rollback(reason).await
            }
            other => {
                let reason = format!(
                    "unexpected /v1/commit_batch outcome '{other}': {}",
                    resp.reason.unwrap_or_default()
                );
                active_term.signal_lost(term);
                Some(vec![CommitOutcome::Unknown(reason); ops.len()])
            }
        },
        CommitHttpResult::Rejected(err) => split_or_rollback(err).await,
        CommitHttpResult::Ambiguous(err) => {
            let mut out = Vec::with_capacity(ops.len());
            let mut any_unknown = false;
            for op in ops {
                match verify_op(client, endpoint, op).await {
                    Ok(true) => out.push(CommitOutcome::Committed),
                    Ok(false) => out.push(CommitOutcome::RolledBack(err.clone())),
                    Err(verify_err) => {
                        any_unknown = true;
                        out.push(CommitOutcome::Unknown(format!(
                            "Cloudflare write failed ({err}) and could not be verified: {verify_err:#}"
                        )));
                    }
                }
            }
            if any_unknown {
                active_term.signal_lost(term);
            }
            Some(out)
        }
    }
}

fn decode_b64_bytes(raw: Option<&str>, label: &str) -> Result<Bytes> {
    match raw {
        Some(b64) if !b64.is_empty() => Ok(Bytes::from(
            BASE64
                .decode(b64)
                .with_context(|| format!("decode base64 {label}"))?,
        )),
        _ => Ok(Bytes::new()),
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct WireObject {
    uri: Option<String>,
    data_b64: Option<String>,
    #[serde(default)]
    metadata: Metadata,
}

impl From<&Object> for WireObject {
    fn from(obj: &Object) -> Self {
        match obj {
            Object::Inline { data, metadata } => Self {
                uri: None,
                data_b64: Some(BASE64.encode(data)),
                metadata: metadata.clone(),
            },
            Object::Uri { uri, metadata } => Self {
                uri: Some(uri.clone()),
                data_b64: None,
                metadata: metadata.clone(),
            },
        }
    }
}

impl WireObject {
    fn into_object(self) -> Result<Object> {
        match self.uri {
            Some(uri) => Ok(Object::Uri {
                uri,
                metadata: self.metadata,
            }),
            None => Ok(Object::Inline {
                data: decode_b64_bytes(self.data_b64.as_deref(), "object payload")?,
                metadata: self.metadata,
            }),
        }
    }
}

#[derive(Deserialize)]
struct WireObjectPreview {
    uri: Option<String>,
    head_b64: Option<String>,
    size_bytes: Option<usize>,
    #[serde(default)]
    metadata: Metadata,
}

impl WireObjectPreview {
    fn into_preview(self) -> Result<ObjectPreview> {
        match self.uri {
            Some(uri) => Ok(ObjectPreview {
                prefix: Object::Uri {
                    uri,
                    metadata: self.metadata,
                },
                size_bytes: None,
            }),
            None => {
                let data = decode_b64_bytes(self.head_b64.as_deref(), "preview head")?;
                let size_bytes = self.size_bytes.or(Some(data.len()));
                Ok(ObjectPreview {
                    prefix: Object::Inline {
                        data,
                        metadata: self.metadata,
                    },
                    size_bytes,
                })
            }
        }
    }
}

#[derive(Deserialize)]
struct WireStoredJob {
    job_id: String,
    state: String,
    spec_hash: String,
    spec_json: String,
    #[serde(default)]
    inputs: Vec<WireObject>,
    #[serde(default)]
    params_b64: String,
    attempt_count: u32,
    max_attempts: u32,
    created_at_ms: u64,
    updated_at_ms: u64,
    #[serde(default)]
    error_json: Option<String>,
    #[serde(default)]
    outputs: Vec<WireObject>,
    #[serde(default)]
    last_attempt_id: Option<String>,
    #[serde(default)]
    last_worker_id: Option<String>,
    #[serde(default)]
    failed_workers: Vec<String>,
}

impl WireStoredJob {
    fn into_stored_job(self, include_inputs: bool, include_outputs: bool) -> Result<StoredJob> {
        let state = state_from_text(&self.state)?;
        let stored_spec: StoredSpec =
            serde_json::from_str(&self.spec_json).context("decode Cloudflare journal spec")?;
        let inputs = if include_inputs {
            self.inputs
                .into_iter()
                .map(WireObject::into_object)
                .collect::<Result<Vec<_>>>()?
        } else {
            Vec::new()
        };
        let params = if include_inputs {
            decode_b64_bytes(Some(&self.params_b64), "params_b64")?
        } else {
            Bytes::new()
        };
        let outputs = if include_outputs {
            self.outputs
                .into_iter()
                .map(WireObject::into_object)
                .collect::<Result<Vec<_>>>()?
        } else {
            Vec::new()
        };
        let error = self
            .error_json
            .map(|json| serde_json::from_str(&json))
            .transpose()
            .context("decode Cloudflare journal error")?;
        Ok(StoredJob {
            job_id: self.job_id,
            state,
            spec: JobSpec {
                demand: stored_spec.demand,
                inputs,
                params,
                policy: stored_spec.policy,
                metadata: stored_spec.metadata,
            },
            spec_hash: self.spec_hash,
            attempt_count: self.attempt_count,
            max_attempts: self.max_attempts,
            created_at_ms: self.created_at_ms,
            updated_at_ms: self.updated_at_ms,
            error,
            outputs,
            last_attempt_id: self.last_attempt_id,
            last_worker_id: self.last_worker_id,
            failed_workers: self.failed_workers.into_iter().collect::<BTreeSet<_>>(),
        })
    }
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WireCommitOp {
    Accept {
        job_id: String,
        namespace: String,
        spec_hash: String,
        spec_json: String,
        inputs: Vec<WireObject>,
        params_b64: String,
        max_attempts: u32,
        created_at_ms: u64,
    },
    AttemptStart {
        job_id: String,
        attempt_number: u32,
        at_ms: u64,
        attempt_id: Option<String>,
        worker_id: Option<String>,
    },
    Terminal {
        job_id: String,
        state: String,
        outputs: Vec<WireObject>,
        error_json: Option<String>,
        attempt_id: Option<String>,
        worker_id: Option<String>,
        winning_lease_id: Option<String>,
        outcome_digest: Option<String>,
        at_ms: u64,
    },
    WorkerUpsert {
        namespace: String,
        worker_id: String,
        record_json: String,
        updated_at_ms: u64,
    },
    WorkerForget {
        namespace: String,
        worker_id: String,
    },
    Probe,
}

impl TryFrom<&JournalOp> for WireCommitOp {
    type Error = anyhow::Error;

    fn try_from(op: &JournalOp) -> Result<Self> {
        Ok(match op {
            JournalOp::Accept(r) => {
                let (ns, _) = decode_scoped_id(&r.job_id);
                let stored = StoredSpecRef {
                    demand: &r.spec.demand,
                    policy: &r.spec.policy,
                    metadata: &r.spec.metadata,
                };
                Self::Accept {
                    job_id: r.job_id.clone(),
                    namespace: ns.to_string(),
                    spec_hash: r.spec_hash.clone(),
                    spec_json: serde_json::to_string(&stored)?,
                    inputs: r.spec.inputs.iter().map(WireObject::from).collect(),
                    params_b64: if r.spec.params.is_empty() {
                        String::new()
                    } else {
                        BASE64.encode(&r.spec.params)
                    },
                    max_attempts: r.max_attempts,
                    created_at_ms: r.created_at_ms,
                }
            }
            JournalOp::AttemptStart(r) => Self::AttemptStart {
                job_id: r.job_id.clone(),
                attempt_number: r.attempt_number,
                at_ms: r.at_ms,
                attempt_id: r.attempt_id.clone(),
                worker_id: r.worker_id.clone(),
            },
            JournalOp::Terminal(r) => Self::Terminal {
                job_id: r.job_id.clone(),
                state: state_text(r.state).to_string(),
                outputs: r.outputs.iter().map(WireObject::from).collect(),
                error_json: r.error.as_ref().map(serde_json::to_string).transpose()?,
                attempt_id: r.attempt_id.clone(),
                worker_id: r.worker_id.clone(),
                winning_lease_id: r.winning_lease_id.clone(),
                outcome_digest: r.outcome_digest.clone(),
                at_ms: r.at_ms,
            },
            JournalOp::WorkerUpsert(r) => Self::WorkerUpsert {
                namespace: r.namespace.clone(),
                worker_id: r.worker_id.clone(),
                record_json: serde_json::to_string(r.as_ref())?,
                updated_at_ms: r.updated_at_ms(),
            },
            JournalOp::WorkerForget {
                namespace,
                worker_id,
            } => Self::WorkerForget {
                namespace: namespace.clone(),
                worker_id: worker_id.clone(),
            },
            JournalOp::Probe => Self::Probe,
        })
    }
}

#[derive(Deserialize)]
struct AcquireResponse {
    acquired: bool,
    term: Option<u64>,
    #[serde(default)]
    active: Vec<WireStoredJob>,
    #[serde(default)]
    workers: Vec<String>,
}

#[derive(Deserialize)]
struct OkResponse {
    ok: bool,
}

#[derive(Deserialize)]
struct CommitBatchResponse {
    outcome: String,
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Deserialize)]
struct SpecHashResponse {
    spec_hash: Option<String>,
}

#[derive(Deserialize)]
struct WireReceipt {
    job_id: String,
    result_digest: String,
}

#[derive(Deserialize)]
struct ReceiptResponse {
    receipt: Option<WireReceipt>,
}

#[derive(Deserialize)]
struct LoadJobResponse {
    job: Option<WireStoredJob>,
    #[serde(default)]
    budget_exceeded: bool,
}

#[derive(Deserialize)]
struct LoadJobPreviewResponse {
    job: Option<WireStoredJob>,
    #[serde(default)]
    output_previews: Vec<WireObjectPreview>,
}

#[derive(Deserialize)]
struct ScanJobsResponse {
    jobs: Vec<WireStoredJob>,
}

#[derive(Deserialize)]
struct PurgeResponse {
    fenced: bool,
    deleted: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::journal::AcceptRecord;
    use axum::http::StatusCode as AxumStatus;
    use axum::routing::post;
    use axum::{Json, Router};
    use parking_lot::Mutex;

    fn sample_wire_job(
        id: &str,
        state: &str,
        outputs: Vec<serde_json::Value>,
    ) -> serde_json::Value {
        let spec = JobSpec::default();
        let spec_json = serde_json::to_string(&StoredSpecRef {
            demand: &spec.demand,
            policy: &spec.policy,
            metadata: &spec.metadata,
        })
        .unwrap();
        json!({
            "job_id": id,
            "state": state,
            "spec_hash": "hash-1",
            "spec_json": spec_json,
            "attempt_count": 1,
            "max_attempts": 3,
            "created_at_ms": 100,
            "updated_at_ms": 200,
            "error_json": null,
            "winning_lease_id": "lease-1",
            "result_digest": "digest-1",
            "last_attempt_id": "att-1",
            "last_worker_id": "w-1",
            "inputs": [],
            "outputs": outputs,
            "params_b64": "",
            "failed_workers": [],
        })
    }

    #[tokio::test]
    async fn cloudflare_config_validation_endpoints_budget_recovery_and_fencing() {
        assert!(
            CloudflareJournal::open(&JournalConfig::cloudflare("ftp://bad"))
                .await
                .is_err()
        );
        assert!(
            CloudflareJournal::open(&JournalConfig::cloudflare("  "))
                .await
                .is_err()
        );
        let mut bad_sync = JournalConfig::cloudflare("http://127.0.0.1:9");
        bad_sync.full_sync = false;
        assert!(CloudflareJournal::open(&bad_sync).await.is_err());

        // (term, fenced, fail_next_503, verified_spec_hash)
        let state = Arc::new(Mutex::new((0u64, false, false, false)));
        let (s1, s2, s3, s4) = (
            Arc::clone(&state),
            Arc::clone(&state),
            Arc::clone(&state),
            Arc::clone(&state),
        );
        let app = Router::new()
            .route(
                "/v1/acquire",
                post(move || {
                    let s = Arc::clone(&s1);
                    async move {
                        let mut g = s.lock();
                        g.0 += 1;
                        Json(json!({ "acquired": true, "term": g.0, "active": [], "workers": [] }))
                    }
                }),
            )
            .route("/v1/renew", post(|| async { Json(json!({ "ok": true })) }))
            .route(
                "/v1/relinquish",
                post(|| async { Json(json!({ "ok": true })) }),
            )
            .route(
                "/v1/commit_batch",
                post(move || {
                    let s = Arc::clone(&s2);
                    async move {
                        let mut g = s.lock();
                        if g.2 {
                            g.2 = false;
                            g.3 = true;
                            return (AxumStatus::SERVICE_UNAVAILABLE, Json(json!({ "error": "transient" })));
                        }
                        let body = if g.1 {
                            json!({ "outcome": "fenced", "reason": "stale term" })
                        } else {
                            json!({ "outcome": "committed" })
                        };
                        (AxumStatus::OK, Json(body))
                    }
                }),
            )
            .route(
                "/v1/spec_hash",
                post(move || {
                    let s = Arc::clone(&s3);
                    async move {
                        let hash = s.lock().3.then_some("hash-1");
                        Json(json!({ "spec_hash": hash }))
                    }
                }),
            )
            .route(
                "/v1/receipt",
                post(|| async {
                    Json(json!({ "receipt": { "job_id": "j1", "result_digest": "digest-1" } }))
                }),
            )
            .route(
                "/v1/load_job",
                post(|| async {
                    let out = json!({ "uri": null, "data_b64": BASE64.encode(b"payload-1234"), "metadata": {} });
                    Json(json!({ "job": sample_wire_job("j1", "succeeded", vec![out]), "budget_exceeded": false }))
                }),
            )
            .route(
                "/v1/load_job_preview",
                post(|| async {
                    let prev = json!({ "uri": null, "head_b64": BASE64.encode(b"payl"), "size_bytes": 12, "metadata": {} });
                    Json(json!({ "job": sample_wire_job("j1", "succeeded", vec![]), "output_previews": [prev] }))
                }),
            )
            .route(
                "/v1/scan_jobs",
                post(|| async { Json(json!({ "jobs": [sample_wire_job("j1", "succeeded", vec![])] })) }),
            )
            .route(
                "/v1/purge",
                post(move || {
                    let s = Arc::clone(&s4);
                    async move {
                        let fenced = s.lock().1;
                        Json(json!({ "fenced": fenced, "deleted": if fenced { 0 } else { 2 } }))
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let mut cfg = JournalConfig::cloudflare(format!("http://{addr}"));
        cfg.cloudflare.as_mut().unwrap().lease_duration = Duration::from_secs(5);
        cfg.cloudflare.as_mut().unwrap().poll_interval = Duration::from_millis(50);
        let j = CloudflareJournal::open(&cfg).await.unwrap();
        let l = j.try_acquire_leadership().await.unwrap().unwrap();
        assert_eq!(l.term, 1);

        // Normal commit + ambiguous 503 commit verified via spec_hash.
        assert_eq!(
            j.enqueue(l.term, JournalOp::Probe).unwrap().await.unwrap(),
            CommitOutcome::Committed
        );
        state.lock().2 = true;
        let accept = JournalOp::Accept(Box::new(AcceptRecord {
            job_id: "j1".into(),
            spec_hash: "hash-1".into(),
            spec: Arc::new(JobSpec::default()),
            max_attempts: 3,
            created_at_ms: 100,
            initial_attempt: None,
        }));
        assert_eq!(
            j.enqueue(l.term, accept).unwrap().await.unwrap(),
            CommitOutcome::Committed
        );

        // Read/query/preview/budget/purge endpoints.
        assert_eq!(j.spec_hash("j1").await.unwrap().as_deref(), Some("hash-1"));
        assert_eq!(
            j.receipt("lease-1").await.unwrap(),
            Some(("j1".into(), "digest-1".into()))
        );
        let tight = Arc::new(ByteBudget::new(4));
        assert!(j.load_job("j1", true, tight).await.is_err());
        let budget = Arc::new(ByteBudget::new(64));
        let loaded = j
            .load_job("j1", true, Arc::clone(&budget))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded.outputs.len(), 1);
        assert_eq!(budget.used(), 12);
        drop(loaded);
        assert_eq!(budget.used(), 0);

        let (_, previews) = j.load_job_preview("j1").await.unwrap().unwrap();
        assert_eq!(previews[0].size_bytes, Some(12));
        assert_eq!(j.scan_jobs(0, 500, None, None, 10).await.unwrap().len(), 1);
        assert_eq!(j.purge(l.term, 500).await.unwrap(), 2);

        // Fencing on commit_batch and purge.
        state.lock().1 = true;
        assert!(j.purge(l.term, 500).await.is_err());
        let rx = j.enqueue(l.term, JournalOp::Probe).unwrap();
        assert!(matches!(rx.await.unwrap(), CommitOutcome::Fenced(_)));
        assert!(*l.lease.lost().borrow());

        l.lease.relinquish().await;
        j.close().await;
        server.abort();
    }
}
