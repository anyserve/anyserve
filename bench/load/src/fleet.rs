use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyserve_client::execution::{Attempt, AttemptClient, ExecutionClient, WorkerSession, v2};
use anyserve_core::auth::{SignedTokenClaims, parse_signing_keys, sign_token};
use clap::Args;
use serde_json::{Value, json};
use tokio::sync::{RwLock, mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::Result;

const TOKEN_TTL_SECS: u64 = 24 * 60 * 60;
const TOKEN_REFRESH_INTERVAL: Duration = Duration::from_secs(12 * 60 * 60);
const RPC_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Args)]
pub(super) struct FleetArgs {
    #[arg(long)]
    endpoint: String,
    #[arg(long, default_value = "demo-live")]
    namespace: String,
    #[arg(long)]
    signing_key_env: Option<String>,
    #[arg(long)]
    client_token: Option<String>,
    #[arg(long)]
    worker_token: Option<String>,
    #[arg(long, default_value = "15s", value_parser = crate::duration)]
    interval: Duration,
    #[arg(long, default_value_t = 0)]
    rounds: u64,
    #[arg(long, default_value_t = 40)]
    failover_every: u64,
    #[arg(long)]
    health_file: Option<PathBuf>,
}

#[derive(Clone)]
struct TokenPair {
    client: Option<String>,
    worker: Option<String>,
}

struct TokenSource {
    namespace: String,
    signing_key: Option<Vec<u8>>,
    static_pair: TokenPair,
    current: RwLock<TokenPair>,
}

impl TokenSource {
    fn from_args(args: &FleetArgs) -> Result<Arc<Self>> {
        let signing_key = match &args.signing_key_env {
            Some(env_name) => {
                let raw = std::env::var(env_name).unwrap_or_default();
                let keys = parse_signing_keys(&raw);
                if keys.is_empty() {
                    return Err(format!("signing key env {env_name} is unset or empty").into());
                }
                Some(keys.into_iter().next().unwrap())
            }
            None => None,
        };
        let static_pair = TokenPair {
            client: args
                .client_token
                .clone()
                .or_else(|| std::env::var("ANYSERVE_CLIENT_TOKEN").ok())
                .filter(|v| !v.trim().is_empty()),
            worker: args
                .worker_token
                .clone()
                .or_else(|| std::env::var("ANYSERVE_WORKER_TOKEN").ok())
                .filter(|v| !v.trim().is_empty()),
        };
        let initial = mint_pair(&args.namespace, signing_key.as_deref(), &static_pair)?;
        Ok(Arc::new(Self {
            namespace: args.namespace.clone(),
            signing_key,
            static_pair,
            current: RwLock::new(initial),
        }))
    }

    async fn pair(&self) -> TokenPair {
        self.current.read().await.clone()
    }

    async fn refresh(&self) -> Result {
        if self.signing_key.is_none() {
            return Ok(());
        }
        let next = mint_pair(
            &self.namespace,
            self.signing_key.as_deref(),
            &self.static_pair,
        )?;
        *self.current.write().await = next;
        Ok(())
    }
}

fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn mint_pair(
    namespace: &str,
    signing_key: Option<&[u8]>,
    fallback: &TokenPair,
) -> Result<TokenPair> {
    let Some(key) = signing_key else {
        return Ok(fallback.clone());
    };
    let iat = unix_now_secs();
    let exp = Some(iat.saturating_add(TOKEN_TTL_SECS));
    let client = sign_token(
        key,
        &SignedTokenClaims {
            jti: format!("fleet-c-{iat}"),
            ns: namespace.to_owned(),
            role: "client".to_owned(),
            sub: format!("demo-fleet:{namespace}:client"),
            iat,
            exp,
            fp: None,
        },
    )?;
    let worker = sign_token(
        key,
        &SignedTokenClaims {
            jti: format!("fleet-w-{iat}"),
            ns: namespace.to_owned(),
            role: "worker".to_owned(),
            sub: format!("demo-fleet:{namespace}:worker"),
            iat,
            exp,
            fp: None,
        },
    )?;
    Ok(TokenPair {
        client: Some(client),
        worker: Some(worker),
    })
}

#[derive(Clone)]
struct WorkerProfile {
    worker_id: &'static str,
    pool: &'static str,
    interfaces: &'static [&'static str],
    attributes: &'static [(&'static str, &'static str)],
    capacity: &'static [(&'static str, i64)],
    max_concurrency: u32,
    latency_ms: u64,
    pausable: bool,
}

const PROFILES: &[WorkerProfile] = &[
    WorkerProfile {
        worker_id: "demo-rtx4090-01",
        pool: "local-gpu",
        interfaces: &["llm.vllm.chat.v1"],
        attributes: &[
            ("gpu", "rtx-4090"),
            ("vram_gb", "24"),
            ("location", "home-lab"),
            ("simulated", "true"),
        ],
        capacity: &[("slot", 6), ("vram_gb", 24)],
        max_concurrency: 6,
        latency_ms: 35,
        pausable: true,
    },
    WorkerProfile {
        worker_id: "demo-mac-studio-m4",
        pool: "local-gpu",
        interfaces: &["llm.vllm.chat.v1"],
        attributes: &[
            ("chip", "m4-max"),
            ("memory_gb", "128"),
            ("location", "office-lan"),
            ("simulated", "true"),
        ],
        capacity: &[("slot", 4), ("memory_gb", 128)],
        max_concurrency: 4,
        latency_ms: 45,
        pausable: false,
    },
    WorkerProfile {
        worker_id: "demo-jetson-orin-02",
        pool: "edge-robotics",
        interfaces: &["robotics.smolvla.v1", "vision.yolo.v1"],
        attributes: &[
            ("soc", "orin-agx"),
            ("arch", "arm64"),
            ("robot", "so101-arm"),
            ("simulated", "true"),
        ],
        capacity: &[("slot", 4)],
        max_concurrency: 4,
        latency_ms: 25,
        pausable: false,
    },
    WorkerProfile {
        worker_id: "demo-cloud-spot-a100",
        pool: "cloud-spot",
        interfaces: &["image.comfyui.v1", "llm.vllm.chat.v1"],
        attributes: &[
            ("gpu", "a100-80gb"),
            ("billing", "spot"),
            ("region", "us-west"),
            ("simulated", "true"),
        ],
        capacity: &[("slot", 4), ("vram_gb", 80)],
        max_concurrency: 4,
        latency_ms: 55,
        pausable: false,
    },
];

pub(super) async fn run(args: FleetArgs) -> Result {
    let tokens = TokenSource::from_args(&args)?;
    let (stop_tx, stop_rx) = watch::channel(false);
    let (pause_tx, pause_rx) = watch::channel(false);
    let online_workers = Arc::new(AtomicUsize::new(0));
    let rtx_online = Arc::new(AtomicUsize::new(0));

    let daemon_mode = args.rounds == 0;
    let mut worker_tasks = JoinSet::new();
    for profile in PROFILES {
        let mut profile = profile.clone();
        if daemon_mode {
            profile.latency_ms = profile.latency_ms.saturating_mul(16);
        }
        let ctx = SimWorkerCtx {
            endpoint: args.endpoint.clone(),
            namespace: args.namespace.clone(),
            tokens: Arc::clone(&tokens),
            stop_rx: stop_rx.clone(),
            pause_rx: pause_rx.clone(),
            online_workers: Arc::clone(&online_workers),
            rtx_online: Arc::clone(&rtx_online),
        };
        worker_tasks.spawn(async move {
            run_sim_worker(profile, ctx).await;
        });
    }

    let refresh_tokens = Arc::clone(&tokens);
    let mut refresh_stop = stop_rx.clone();
    let refresh_task = tokio::spawn(async move {
        let mut tick = tokio::time::interval(TOKEN_REFRESH_INTERVAL);
        tick.tick().await;
        loop {
            tokio::select! {
                _ = refresh_stop.changed() => break,
                _ = tick.tick() => {
                    if let Err(err) = refresh_tokens.refresh().await {
                        eprintln!("demo-fleet token refresh failed: {err}");
                    }
                }
            }
        }
    });

    let wait_deadline = Instant::now() + Duration::from_secs(30);
    while online_workers.load(Ordering::Acquire) < PROFILES.len() {
        if Instant::now() >= wait_deadline {
            let _ = stop_tx.send(true);
            refresh_task.abort();
            worker_tasks.abort_all();
            return Err("timed out waiting for simulated workers to connect".into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    println!(
        "demo-fleet ready endpoint={} namespace={} workers={}",
        args.endpoint,
        args.namespace,
        PROFILES.len()
    );

    let stop_signal = crate::shutdown_signal();
    tokio::pin!(stop_signal);

    let mut rounds_ok = 0u64;
    let mut requests_ok = 0u64;
    let mut errors = 0u64;
    let mut failover_drills_ok = 0u64;
    let mut round = 0u64;

    loop {
        if args.rounds > 0 && round >= args.rounds {
            break;
        }
        round += 1;

        let drill = args.failover_every > 0 && round.is_multiple_of(args.failover_every);
        let round_result = if drill {
            run_failover_round(&args, &tokens, &pause_tx, &rtx_online).await
        } else {
            run_standard_round(&args, &tokens, round, daemon_mode).await
        };

        match round_result {
            Ok(n) => {
                rounds_ok += 1;
                requests_ok += n;
                if drill {
                    failover_drills_ok += 1;
                }
                if let Some(path) = &args.health_file {
                    let _ = write_health(
                        path,
                        rounds_ok,
                        requests_ok,
                        errors,
                        failover_drills_ok,
                        &args.namespace,
                    )
                    .await;
                }
                if args.rounds > 0 || round == 1 || round.is_multiple_of(20) || drill {
                    println!(
                        "{}",
                        json!({
                            "event": "demo_fleet_round",
                            "round": round,
                            "drill": drill,
                            "rounds_ok": rounds_ok,
                            "requests_ok": requests_ok,
                            "errors": errors,
                            "failover_drills_ok": failover_drills_ok,
                        })
                    );
                }
            }
            Err(err) => {
                errors += 1;
                eprintln!("demo-fleet round {round} error: {err}");
                if args.rounds > 0 {
                    let _ = stop_tx.send(true);
                    refresh_task.abort();
                    worker_tasks.abort_all();
                    return Err(format!("demo-fleet failed on round {round}: {err}").into());
                }
            }
        }

        if args.rounds > 0 && round >= args.rounds {
            break;
        }

        let next_wait = if daemon_mode && !drill {
            args.interval / 4
        } else {
            args.interval
        };
        tokio::select! {
            _ = &mut stop_signal => break,
            _ = tokio::time::sleep(next_wait) => {}
        }
    }

    let _ = stop_tx.send(true);
    refresh_task.abort();
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while worker_tasks.join_next().await.is_some() {}
    })
    .await;
    worker_tasks.abort_all();

    if args.rounds > 0 && errors > 0 {
        return Err(format!("demo-fleet completed with {errors} errors").into());
    }
    Ok(())
}

async fn write_health(
    path: &std::path::Path,
    rounds_ok: u64,
    requests_ok: u64,
    errors: u64,
    failover_drills_ok: u64,
    namespace: &str,
) -> Result {
    let body = serde_json::to_vec(&json!({
        "status": "ok",
        "namespace": namespace,
        "rounds_ok": rounds_ok,
        "requests_ok": requests_ok,
        "errors": errors,
        "failover_drills_ok": failover_drills_ok,
        "updated_unix_s": unix_now_secs(),
    }))?;
    let tmp = path.with_extension("tmp");
    tokio::fs::write(&tmp, body).await?;
    tokio::fs::rename(&tmp, path).await?;
    Ok(())
}

async fn connect_client(args: &FleetArgs, tokens: &TokenSource) -> Result<ExecutionClient> {
    let pair = tokens.pair().await;
    let client = ExecutionClient::connect_with_options(
        &args.endpoint,
        pair.client.as_deref(),
        Some(&args.namespace),
    )
    .await?
    .with_failover_timeout(Duration::from_secs(8));
    Ok(client)
}

async fn run_standard_round(
    args: &FleetArgs,
    tokens: &TokenSource,
    round: u64,
    stagger: bool,
) -> Result<u64> {
    let mut client = connect_client(args, tokens).await?;
    let gap = if stagger {
        args.interval / 4
    } else {
        Duration::ZERO
    };

    let llm_out = run_durable_json(
        &mut client,
        "llm.vllm.chat.v1",
        json!({"model": "qwen2.5-32b-awq", "round": round, "prompt": "Check outbound pool routing"}),
    )
    .await?;
    if llm_out.get("worker").and_then(Value::as_str).is_none() {
        return Err("llm.vllm.chat.v1 output missing worker field".into());
    }
    if !gap.is_zero() {
        tokio::time::sleep(gap).await;
    }

    let chunks = run_streaming_invoke(
        &mut client,
        "robotics.smolvla.v1",
        json!({"robot": "so101-arm", "hz": 30, "round": round}),
    )
    .await?;
    if chunks != 4 {
        return Err(format!("robotics.smolvla.v1 expected 4 streamed chunks, got {chunks}").into());
    }
    if !gap.is_zero() {
        tokio::time::sleep(gap).await;
    }

    let img_out = run_durable_json(
        &mut client,
        "image.comfyui.v1",
        json!({"workflow": "flux-dev", "steps": 20, "round": round}),
    )
    .await?;
    if img_out.get("workflow").and_then(Value::as_str) != Some("flux-dev") {
        return Err("image.comfyui.v1 output missing workflow=flux-dev".into());
    }
    if !gap.is_zero() {
        tokio::time::sleep(gap).await;
    }

    let vis_out = run_ephemeral_json(
        &mut client,
        "vision.yolo.v1",
        json!({"camera": "bay07_rgb", "round": round}),
    )
    .await?;
    if vis_out
        .get("detections")
        .and_then(Value::as_array)
        .is_none()
    {
        return Err("vision.yolo.v1 output missing detections array".into());
    }

    Ok(4)
}

async fn run_failover_round(
    args: &FleetArgs,
    tokens: &TokenSource,
    pause_tx: &watch::Sender<bool>,
    rtx_online: &Arc<AtomicUsize>,
) -> Result<u64> {
    let _ = pause_tx.send(true);
    let down_deadline = Instant::now() + Duration::from_secs(5);
    while rtx_online.load(Ordering::Acquire) > 0 && Instant::now() < down_deadline {
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut client = connect_client(args, tokens).await?;
    let outcome = run_durable_json(
        &mut client,
        "llm.vllm.chat.v1",
        json!({"model": "qwen2.5-32b-awq", "failover_drill": true}),
    )
    .await;

    let _ = pause_tx.send(false);
    let up_deadline = Instant::now() + Duration::from_secs(10);
    while rtx_online.load(Ordering::Acquire) == 0 && Instant::now() < up_deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let body = outcome?;
    let worker = body
        .get("worker")
        .and_then(Value::as_str)
        .ok_or("failover output missing worker")?;
    if worker == "demo-rtx4090-01" {
        return Err("failover drill unexpectedly routed to paused demo-rtx4090-01".into());
    }
    Ok(1)
}

fn build_spec(interface: &str, payload: Value, durable: bool) -> Result<v2::JobSpec> {
    let bytes = serde_json::to_vec(&payload)?;
    Ok(v2::JobSpec {
        demand: Some(v2::Demand {
            interface: interface.to_owned(),
            required_capacity: [("slot".into(), 1)].into(),
            ..Default::default()
        }),
        inputs: vec![v2::Object {
            body: Some(v2::object::Body::Inline(bytes.into())),
            ..Default::default()
        }],
        policy: Some(v2::ExecutionPolicy {
            durability: if durable {
                v2::Durability::Durable
            } else {
                v2::Durability::Ephemeral
            } as i32,
            max_attempts: 3,
            total_timeout_ms: RPC_TIMEOUT.as_millis() as u64,
            ..Default::default()
        }),
        ..Default::default()
    })
}

async fn run_durable_json(
    client: &mut ExecutionClient,
    interface: &str,
    payload: Value,
) -> Result<Value> {
    let spec = build_spec(interface, payload, true)?;
    let accepted = tokio::time::timeout(RPC_TIMEOUT, client.submit(None, spec)).await??;
    let job = accepted.job.ok_or("Submit omitted job")?;
    let mut events = tokio::time::timeout(RPC_TIMEOUT, client.watch(&job.job_id, 0)).await??;
    let out = collect_terminal_json(&mut events).await?;
    let fetched = tokio::time::timeout(RPC_TIMEOUT, client.get(&job.job_id, false)).await??;
    if fetched.state != v2::JobState::Succeeded as i32 {
        return Err(format!("durable job {} state was {}", job.job_id, fetched.state).into());
    }
    Ok(out)
}

async fn run_ephemeral_json(
    client: &mut ExecutionClient,
    interface: &str,
    payload: Value,
) -> Result<Value> {
    let spec = build_spec(interface, payload, false)?;
    let mut events = tokio::time::timeout(RPC_TIMEOUT, client.invoke(spec)).await??;
    collect_terminal_json(&mut events).await
}

async fn run_streaming_invoke(
    client: &mut ExecutionClient,
    interface: &str,
    payload: Value,
) -> Result<usize> {
    let spec = build_spec(interface, payload, false)?;
    let mut events = tokio::time::timeout(RPC_TIMEOUT, client.invoke(spec)).await??;
    let mut chunks = 0usize;
    while let Some(event) = tokio::time::timeout(RPC_TIMEOUT, events.message()).await?? {
        match event.event {
            Some(v2::execution_event::Event::Output(frame)) => {
                if !frame.progress {
                    let _: Value = serde_json::from_slice(&frame.data)?;
                    chunks += 1;
                }
            }
            Some(v2::execution_event::Event::Finished(finish)) => {
                if finish.state != v2::JobState::Succeeded as i32 {
                    return Err(format!("streaming invoke failed: {:?}", finish.error).into());
                }
                return Ok(chunks);
            }
            _ => {}
        }
    }
    Err("streaming invoke ended before Finished".into())
}

async fn collect_terminal_json(
    events: &mut anyserve_client::execution::ExecutionEvents,
) -> Result<Value> {
    while let Some(event) = tokio::time::timeout(RPC_TIMEOUT, events.message()).await?? {
        if let Some(v2::execution_event::Event::Finished(finish)) = event.event {
            if finish.state != v2::JobState::Succeeded as i32 {
                return Err(format!("job failed: {:?}", finish.error).into());
            }
            let obj = finish
                .outputs
                .first()
                .ok_or("Finished omitted output object")?;
            let Some(v2::object::Body::Inline(bytes)) = &obj.body else {
                return Err("Finished output was not inline bytes".into());
            };
            return Ok(serde_json::from_slice(bytes)?);
        }
    }
    Err("event stream ended before Finished".into())
}

struct SimWorkerCtx {
    endpoint: String,
    namespace: String,
    tokens: Arc<TokenSource>,
    stop_rx: watch::Receiver<bool>,
    pause_rx: watch::Receiver<bool>,
    online_workers: Arc<AtomicUsize>,
    rtx_online: Arc<AtomicUsize>,
}

async fn run_sim_worker(profile: WorkerProfile, mut ctx: SimWorkerCtx) {
    let mut resume = String::new();
    while !*ctx.stop_rx.borrow() {
        if profile.pausable && *ctx.pause_rx.borrow() {
            tokio::select! {
                _ = ctx.stop_rx.changed() => break,
                _ = ctx.pause_rx.changed() => continue,
            }
        }
        let pair = ctx.tokens.pair().await;
        let hello = v2::Hello {
            worker_id: profile.worker_id.to_owned(),
            pool: profile.pool.to_owned(),
            resume_session_id: resume.clone(),
            interfaces: profile.interfaces.iter().map(|s| (*s).to_owned()).collect(),
            attributes: profile
                .attributes
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            total_capacity: profile
                .capacity
                .iter()
                .map(|(k, v)| ((*k).to_owned(), *v))
                .collect(),
            max_concurrency: profile.max_concurrency,
            sdk_version: env!("CARGO_PKG_VERSION").to_owned(),
            ..Default::default()
        };

        let connected = tokio::select! {
            _ = ctx.stop_rx.changed() => break,
            res = WorkerSession::connect_with_namespace(&ctx.endpoint, pair.worker.as_deref(), Some(&ctx.namespace), hello) => res,
        };
        let mut session = match connected {
            Ok(s) => s,
            Err(err) => {
                eprintln!("demo worker {} connect failed: {err}", profile.worker_id);
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
        };

        let welcome = match session
            .messages
            .message()
            .await
            .ok()
            .flatten()
            .and_then(|m| m.msg)
        {
            Some(v2::server_message::Msg::Welcome(w)) => w,
            _ => {
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
        };
        let Some(limits) = welcome.limits else {
            continue;
        };
        let heartbeat_timeout = Duration::from_millis(u64::from(welcome.heartbeat_timeout_ms));
        resume = welcome.session_id;

        ctx.online_workers.fetch_add(1, Ordering::AcqRel);
        if profile.pausable {
            ctx.rtx_online.fetch_add(1, Ordering::AcqRel);
        }

        let _ = serve_worker_session(
            &profile,
            &mut session,
            &limits,
            heartbeat_timeout,
            u64::from(welcome.heartbeat_interval_ms.max(1000)),
            &mut ctx.stop_rx,
            &mut ctx.pause_rx,
        )
        .await;

        ctx.online_workers.fetch_sub(1, Ordering::AcqRel);
        if profile.pausable {
            ctx.rtx_online.fetch_sub(1, Ordering::AcqRel);
        }

        if *ctx.stop_rx.borrow() {
            break;
        }
        if profile.pausable && *ctx.pause_rx.borrow() {
            resume.clear();
            continue;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

async fn serve_worker_session(
    profile: &WorkerProfile,
    session: &mut WorkerSession,
    limits: &v2::Limits,
    heartbeat_timeout: Duration,
    heartbeat_interval_ms: u64,
    stop_rx: &mut watch::Receiver<bool>,
    pause_rx: &mut watch::Receiver<bool>,
) -> Result {
    let mut active: HashMap<String, watch::Sender<bool>> = HashMap::new();
    let mut tasks = JoinSet::new();
    let mut task_leases = HashMap::new();
    let mut draining = false;

    send_credit(&session.control, profile.max_concurrency, 0, false).await?;
    let mut heartbeat = tokio::time::interval(Duration::from_millis(heartbeat_interval_ms));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = stop_rx.changed() => {
                let _ = send_msg(
                    &session.control,
                    v2::worker_message::Msg::Draining(v2::Draining { preempting: true }),
                )
                .await;
                return Ok(());
            }
            _ = pause_rx.changed(), if profile.pausable => {
                if *pause_rx.borrow() {
                    let _ = send_msg(
                        &session.control,
                        v2::worker_message::Msg::Draining(v2::Draining { preempting: true }),
                    )
                    .await;
                    return Ok(());
                }
            }
            _ = heartbeat.tick() => {
                send_msg(&session.control, v2::worker_message::Msg::Heartbeat(v2::Heartbeat {
                    load: Some(v2::Load { running: active.len() as u32, ..Default::default() }),
                })).await?;
            }
            completed = tasks.join_next_with_id(), if !tasks.is_empty() => {
                let (id, res) = match completed.ok_or("worker task set closed")? {
                    Ok((id, res)) => (id, res),
                    Err(err) => (err.id(), Err(err.into())),
                };
                if let Some(lease) = task_leases.remove(&id) {
                    let cancelled = active.remove(&lease).is_some_and(|c| *c.borrow());
                    if cancelled {
                        let _ = send_msg(&session.control, v2::worker_message::Msg::CancelAck(v2::CancelAck { lease_id: lease })).await;
                    }
                }
                if let Err(err) = res {
                    eprintln!("demo worker {} task error: {err}", profile.worker_id);
                }
                send_credit(&session.control, profile.max_concurrency, active.len(), draining).await?;
            }
            message = session.messages.message() => match message?.and_then(|m| m.msg) {
                Some(v2::server_message::Msg::Assign(assignment)) => {
                    let accepted = !draining && active.len() < profile.max_concurrency as usize;
                    send_msg(&session.control, v2::worker_message::Msg::AssignReply(v2::AssignReply {
                        lease_id: assignment.lease_id.clone(),
                        accepted,
                        reject_reason: if accepted { String::new() } else { "no local slot".into() },
                    })).await?;
                    if accepted {
                        let (cancel_tx, mut cancel_rx) = watch::channel(false);
                        active.insert(assignment.lease_id.clone(), cancel_tx);
                        let mut data = session.data.clone();
                        let limits = *limits;
                        let profile = profile.clone();
                        let lease = assignment.lease_id.clone();
                        let task = tasks.spawn(async move {
                            tokio::select! {
                                _ = cancel_rx.changed() => Ok(()),
                                res = execute_sim(&mut data, &assignment, &limits, heartbeat_timeout, &profile) => res,
                            }
                        });
                        task_leases.insert(task.id(), lease);
                    } else {
                        send_credit(&session.control, profile.max_concurrency, active.len(), draining).await?;
                    }
                }
                Some(v2::server_message::Msg::Cancel(c)) => {
                    if let Some(sig) = active.get(&c.lease_id) {
                        let _ = sig.send(true);
                    } else {
                        send_msg(&session.control, v2::worker_message::Msg::CancelAck(v2::CancelAck { lease_id: c.lease_id })).await?;
                    }
                }
                Some(v2::server_message::Msg::Fence(f)) => {
                    if let Some(sig) = active.get(&f.lease_id) {
                        let _ = sig.send(true);
                    }
                }
                Some(v2::server_message::Msg::Drain(_)) => {
                    draining = true;
                    send_credit(&session.control, profile.max_concurrency, active.len(), true).await?;
                }
                None => return Err("worker control stream closed".into()),
                _ => {}
            }
        }
    }
}

async fn execute_sim(
    data: &mut AttemptClient,
    assignment: &v2::Assign,
    limits: &v2::Limits,
    heartbeat_timeout: Duration,
    profile: &WorkerProfile,
) -> Result {
    let mut attempt = Attempt::open(data, assignment, limits, heartbeat_timeout).await?;
    let input_json: Value = attempt
        .inputs
        .first()
        .and_then(|o| match &o.body {
            Some(v2::object::Body::Inline(bytes)) => serde_json::from_slice(bytes).ok(),
            _ => None,
        })
        .unwrap_or_else(|| json!({}));

    let iface = assignment.interface.as_str();
    if iface == "robotics.smolvla.v1" {
        for step in 0..4u32 {
            tokio::time::sleep(Duration::from_millis(profile.latency_ms / 4)).await;
            let chunk = serde_json::to_vec(&json!({
                "step": step,
                "action_chunk": [0.12 + f64::from(step) * 0.02, -0.04, 0.31, 0.08],
                "hz": input_json.get("hz").and_then(Value::as_u64).unwrap_or(30),
                "worker": profile.worker_id,
            }))?;
            attempt
                .frame(chunk.into(), Default::default(), false)
                .await?;
        }
        attempt
            .commit(
                data,
                assignment,
                limits,
                &[],
                v2::finish::Outcome::Succeeded(v2::Succeeded {}),
            )
            .await?;
        return Ok(());
    }

    tokio::time::sleep(Duration::from_millis(profile.latency_ms)).await;
    let body = match iface {
        "llm.vllm.chat.v1" => json!({
            "model": input_json.get("model").and_then(Value::as_str).unwrap_or("qwen2.5-32b-awq"),
            "tokens": 148,
            "tok_per_s": if profile.worker_id.contains("rtx4090") { 91.4 } else { 66.8 },
            "worker": profile.worker_id,
            "pool": profile.pool,
        }),
        "image.comfyui.v1" => json!({
            "workflow": input_json.get("workflow").and_then(Value::as_str).unwrap_or("flux-dev"),
            "steps": input_json.get("steps").and_then(Value::as_u64).unwrap_or(20),
            "output_uri": "s3://demo-renders/flux-0042.png",
            "worker": profile.worker_id,
        }),
        _ => json!({
            "camera": input_json.get("camera").and_then(Value::as_str).unwrap_or("bay07_rgb"),
            "detections": [
                {"label": "pallet", "conf": 0.97},
                {"label": "forklift", "conf": 0.94}
            ],
            "fps": 42.1,
            "worker": profile.worker_id,
        }),
    };
    let output = v2::Object {
        body: Some(v2::object::Body::Inline(serde_json::to_vec(&body)?.into())),
        ..Default::default()
    };
    attempt
        .commit(
            data,
            assignment,
            limits,
            &[output],
            v2::finish::Outcome::Succeeded(v2::Succeeded {}),
        )
        .await?;
    Ok(())
}

async fn send_msg(
    control: &mpsc::Sender<v2::WorkerMessage>,
    msg: v2::worker_message::Msg,
) -> Result {
    control.send(v2::WorkerMessage { msg: Some(msg) }).await?;
    Ok(())
}

async fn send_credit(
    control: &mpsc::Sender<v2::WorkerMessage>,
    concurrency: u32,
    active: usize,
    draining: bool,
) -> Result {
    send_msg(
        control,
        v2::worker_message::Msg::Credit(v2::Credit {
            free_slots: if draining {
                0
            } else {
                concurrency.saturating_sub(active as u32)
            },
        }),
    )
    .await
}
