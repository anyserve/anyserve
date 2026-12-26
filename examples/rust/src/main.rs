//! Minimal native client and echo worker; pass `--direct` to exercise
//! `iroh` peer-to-peer QUIC object transfer and full-duplex streaming.
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use anyserve_client::direct::{DirectCancel, DirectConfig, DirectEndpoint};
use anyserve_client::execution::{
    Attempt, DirectWorkerSession, ExecutionClient, WorkerSession, v2,
};
use bytes::Bytes;
use clap::{Parser, ValueEnum};
use tokio::sync::watch;
use tokio::task::JoinSet;

#[derive(Clone, Debug, ValueEnum)]
enum Mode {
    Submit,
    Invoke,
    InvokeStream,
    Worker,
}
#[derive(Parser, Debug)]
struct Args {
    #[arg(long, value_enum, default_value = "worker")]
    mode: Mode,
    #[arg(long, default_value = "http://127.0.0.1:50052")]
    endpoint: String,
    #[arg(long)]
    job_id: Option<String>,
    #[arg(long, default_value = "rust-echo")]
    worker_id: String,
    /// Enable iroh P2P QUIC direct data plane (both static objects and full-duplex streams).
    #[arg(long)]
    direct: bool,
    /// Optional custom iroh relay URL (e.g. http://127.0.0.1:3001/p2p).
    #[arg(long = "direct-relay-url")]
    direct_relay_url: Option<String>,
}

fn build_direct_config(relay_url: Option<String>, token: Option<&str>) -> DirectConfig {
    let mut cfg = DirectConfig::default();
    if let Some(url) = relay_url {
        cfg.relay_url = Some(url);
    } else if cfg.relay_url.is_none() {
        cfg.disable_relays = true;
    }
    if cfg.relay_url.is_some() && !cfg.disable_relays && cfg.relay_auth_token.is_none() {
        cfg.relay_auth_token = token.map(str::to_owned);
    }
    cfg.threshold_bytes = 1;
    cfg
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    match args.mode {
        Mode::Worker => {
            if args.direct {
                direct_worker(&args.endpoint, args.worker_id, args.direct_relay_url).await
            } else {
                worker(&args.endpoint, args.worker_id).await
            }
        }
        Mode::InvokeStream => {
            request_stream(&args.endpoint, args.direct, args.direct_relay_url).await
        }
        mode => {
            request(
                &args.endpoint,
                args.job_id,
                matches!(mode, Mode::Submit),
                args.direct,
                args.direct_relay_url,
            )
            .await
        }
    }
}

async fn request(
    endpoint: &str,
    job_id: Option<String>,
    durable: bool,
    direct: bool,
    direct_relay_url: Option<String>,
) -> Result<()> {
    let token = std::env::var(anyserve_client::TOKEN_ENV).ok();
    let mut client = ExecutionClient::connect_with_token(endpoint, token.as_deref()).await?;
    let spec = v2::JobSpec {
        demand: Some(v2::Demand {
            interface: "demo.echo.v1".into(),
            ..Default::default()
        }),
        inputs: vec![v2::Object {
            body: Some(v2::object::Body::Inline(b"hello from Rust".to_vec().into())),
            metadata: HashMap::new(),
        }],
        ..Default::default()
    };
    if direct && !durable {
        client = client.with_direct(build_direct_config(direct_relay_url, token.as_deref()));
        let mut events = client.invoke_direct(spec).await?;
        while let Some(event) = events.message().await? {
            println!(
                "{} seq={} attempt={}",
                event.job_id, event.sequence, event.attempt_id
            );
            if let Some(v2::execution_event::Event::Finished(finish)) = event.event {
                if finish.state != v2::JobState::Succeeded as i32 {
                    bail!("execution failed: {:?}", finish.error);
                }
                for output in finish.outputs {
                    if let Some(v2::object::Body::Inline(bytes)) = output.body {
                        println!("{}", String::from_utf8_lossy(&bytes));
                    }
                }
                if let Some(ep) = client.direct_endpoint().await? {
                    ep.close().await;
                }
                return Ok(());
            }
        }
        bail!("execution ended without a terminal event")
    }
    let mut events = if durable {
        let job = client
            .submit(job_id, spec)
            .await?
            .job
            .context("missing job")?;
        println!("durably accepted {}", job.job_id);
        client.watch(job.job_id, 0).await?
    } else {
        client.invoke(spec).await?
    };
    while let Some(event) = events.message().await? {
        println!(
            "{} seq={} attempt={}",
            event.job_id, event.sequence, event.attempt_id
        );
        if let Some(v2::execution_event::Event::Finished(finish)) = event.event {
            if finish.state != v2::JobState::Succeeded as i32 {
                bail!("execution failed: {:?}", finish.error);
            }
            for output in finish.outputs {
                if let Some(v2::object::Body::Inline(bytes)) = output.body {
                    println!("{}", String::from_utf8_lossy(&bytes));
                }
            }
            return Ok(());
        }
    }
    bail!("execution ended without a terminal event")
}

async fn request_stream(
    endpoint: &str,
    direct: bool,
    direct_relay_url: Option<String>,
) -> Result<()> {
    let token = std::env::var(anyserve_client::TOKEN_ENV).ok();
    let mut client = ExecutionClient::connect_with_token(endpoint, token.as_deref()).await?;
    let spec = v2::JobSpec {
        demand: Some(v2::Demand {
            interface: "demo.echo.v1".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    if direct {
        client = client.with_direct(build_direct_config(direct_relay_url, token.as_deref()));
        let mut inv = client.invoke_stream_direct(spec).await?;
        inv.send(Bytes::from_static(b"hello ")).await?;
        inv.send(Bytes::from_static(b"via iroh P2P stream")).await?;
        inv.finish_input().await?;
        while let Some(event) = inv.message().await? {
            match event.event {
                Some(v2::execution_event::Event::Output(out)) => {
                    print!("{}", String::from_utf8_lossy(&out.data));
                }
                Some(v2::execution_event::Event::Finished(fin)) => {
                    println!();
                    if fin.state != v2::JobState::Succeeded as i32 {
                        bail!("execution failed: {:?}", fin.error);
                    }
                    if let Some(ep) = client.direct_endpoint().await? {
                        ep.close().await;
                    }
                    return Ok(());
                }
                _ => {}
            }
        }
        bail!("stream ended without terminal event")
    }
    let mut inv = client.invoke_stream(spec).await?;
    inv.send(Bytes::from_static(b"hello ")).await?;
    inv.send(Bytes::from_static(b"via relay stream")).await?;
    inv.finish_input().await?;
    while let Some(event) = inv.events.message().await? {
        match event.event {
            Some(v2::execution_event::Event::Output(out)) => {
                print!("{}", String::from_utf8_lossy(&out.data));
            }
            Some(v2::execution_event::Event::Finished(fin)) => {
                println!();
                if fin.state != v2::JobState::Succeeded as i32 {
                    bail!("execution failed: {:?}", fin.error);
                }
                return Ok(());
            }
            _ => {}
        }
    }
    bail!("stream ended without terminal event")
}

async fn direct_worker(
    endpoint: &str,
    worker_id: String,
    direct_relay_url: Option<String>,
) -> Result<()> {
    let token = std::env::var(anyserve_client::TOKEN_ENV).ok();
    let direct_ep = DirectEndpoint::bind(build_direct_config(direct_relay_url, token.as_deref()))
        .await
        .context("bind iroh direct endpoint")?;
    println!("iroh P2P EndpointId: {}", direct_ep.id());
    let mut session = DirectWorkerSession::connect(
        endpoint,
        token.as_deref(),
        v2::Hello {
            worker_id,
            interfaces: vec!["demo.echo.v1".into()],
            max_concurrency: 1,
            total_capacity: HashMap::from([("slot".into(), 1)]),
            ..Default::default()
        },
        Arc::clone(&direct_ep),
    )
    .await?;
    let Some(v2::server_message::Msg::Welcome(welcome)) = session
        .session
        .messages
        .message()
        .await?
        .and_then(|message| message.msg)
    else {
        bail!("missing Welcome");
    };
    let limits = welcome.limits.context("missing limits")?;
    let heartbeat_timeout = Duration::from_millis(u64::from(welcome.heartbeat_timeout_ms));
    send(
        &session.session.control,
        v2::worker_message::Msg::Credit(v2::Credit { free_slots: 1 }),
    )
    .await?;
    let mut heartbeat = tokio::time::interval(Duration::from_millis(u64::from(
        welcome.heartbeat_interval_ms.max(1),
    )));
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                direct_ep.close().await;
                return Ok(());
            }
            _ = heartbeat.tick() => {
                send(&session.session.control, v2::worker_message::Msg::Heartbeat(v2::Heartbeat { load: None })).await?;
            }
            message = session.session.messages.message() => match message?.and_then(|m| m.msg) {
                Some(v2::server_message::Msg::Assign(assignment)) => {
                    send(&session.session.control, v2::worker_message::Msg::AssignReply(v2::AssignReply {
                        lease_id: assignment.lease_id.clone(),
                        accepted: true,
                        reject_reason: String::new(),
                    })).await?;
                    let cancel = DirectCancel::new();
                    if assignment.streaming_input
                        || assignment.metadata.contains_key(anyserve_client::DIRECT_STREAM_URI_METADATA_KEY)
                    {
                        let mut att = session.open_stream_attempt(&assignment, &limits, heartbeat_timeout, &cancel).await?;
                        while let Some(chunk) = att.input_chunk().await? {
                            att.frame(chunk.data, chunk.metadata, false).await?;
                        }
                        att.finish_succeeded(Vec::new()).await?;
                    } else {
                        let mut att = session.open_attempt(&assignment, &limits, heartbeat_timeout, &cancel).await?;
                        if !att.terminal_replay() {
                            let outs: Vec<(Bytes, HashMap<String, String>)> = att.inputs().iter().filter_map(|o| {
                                match &o.body {
                                    Some(v2::object::Body::Inline(b)) => Some((b.clone(), o.metadata.clone())),
                                    _ => None,
                                }
                            }).collect();
                            att.finish_succeeded(outs).await?;
                        }
                    }
                    send(&session.session.control, v2::worker_message::Msg::Credit(v2::Credit { free_slots: 1 })).await?;
                }
                Some(v2::server_message::Msg::Drain(_)) | None => {
                    direct_ep.close().await;
                    return Ok(());
                }
                _ => {}
            }
        }
    }
}

async fn worker(endpoint: &str, worker_id: String) -> Result<()> {
    let token = std::env::var(anyserve_client::TOKEN_ENV).ok();
    let mut session = WorkerSession::connect(
        endpoint,
        token.as_deref(),
        v2::Hello {
            worker_id,
            interfaces: vec!["demo.echo.v1".into()],
            max_concurrency: 1,
            total_capacity: HashMap::from([("slot".into(), 1)]),
            ..Default::default()
        },
    )
    .await?;
    let Some(v2::server_message::Msg::Welcome(welcome)) = session
        .messages
        .message()
        .await?
        .and_then(|message| message.msg)
    else {
        bail!("missing Welcome");
    };
    let limits = welcome.limits.context("missing limits")?;
    let heartbeat_timeout = Duration::from_millis(u64::from(welcome.heartbeat_timeout_ms));
    send(
        &session.control,
        v2::worker_message::Msg::Credit(v2::Credit { free_slots: 1 }),
    )
    .await?;
    let mut heartbeat = tokio::time::interval(Duration::from_millis(u64::from(
        welcome.heartbeat_interval_ms.max(1),
    )));
    let mut running = JoinSet::new();
    let mut cancellation = None;
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => return Ok(()),
            _ = heartbeat.tick() => send(&session.control, v2::worker_message::Msg::Heartbeat(v2::Heartbeat { load: None })).await?,
            result = running.join_next(), if !running.is_empty() => {
                let (lease, result, cancelled) = result.context("worker task set closed")??;
                cancellation = None;
                if cancelled { send(&session.control, v2::worker_message::Msg::CancelAck(v2::CancelAck { lease_id: lease })).await?; }
                result?;
                send(&session.control, v2::worker_message::Msg::Credit(v2::Credit { free_slots: 1 })).await?;
            }
            message = session.messages.message() => match message?.and_then(|message| message.msg) {
                Some(v2::server_message::Msg::Assign(assignment)) => {
                    send(&session.control, v2::worker_message::Msg::AssignReply(v2::AssignReply { lease_id: assignment.lease_id.clone(), accepted: true, reject_reason: String::new() })).await?;
                    let (cancel, mut cancelled) = watch::channel(false);
                    cancellation = Some(cancel);
                    let mut data = session.data.clone();
                    running.spawn(async move {
                        let result: Result<()> = tokio::select! {
                            _ = cancelled.changed() => Ok(()),
                            result = async {
                                let mut attempt = Attempt::open(&mut data, &assignment, &limits, heartbeat_timeout).await?;
                                if !attempt.terminal_replay {
                                    let outputs = attempt.inputs.clone();
                                    attempt.commit(&mut data, &assignment, &limits, &outputs, v2::finish::Outcome::Succeeded(v2::Succeeded {})).await?;
                                }
                                Ok(())
                            } => result,
                        };
                        (assignment.lease_id, result, *cancelled.borrow())
                    });
                }
                Some(v2::server_message::Msg::Cancel(_) | v2::server_message::Msg::Fence(_)) => {
                    if let Some(cancel) = &cancellation { let _ = cancel.send(true); }
                }
                Some(v2::server_message::Msg::Drain(_)) | None => return Ok(()),
                _ => {},
            }
        }
    }
}
async fn send(
    sender: &tokio::sync::mpsc::Sender<v2::WorkerMessage>,
    msg: v2::worker_message::Msg,
) -> Result<()> {
    sender.send(v2::WorkerMessage { msg: Some(msg) }).await?;
    Ok(())
}
