use std::collections::HashMap;
use std::io::{self, Read as _, Write as _};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use anyserve_client::execution::{ExecutionClient, v2};
use anyserve_client::{NAMESPACE_ENV, TOKEN_ENV};
use anyserve_core::auth::{
    SIGNING_KEYS_ENV, SignedTokenClaims, generate_token, inspect_signed_token, parse_signing_keys,
    sign_token,
};
use anyserve_core::now_ms;
use clap::{Args, Subcommand, ValueEnum};
use serde_json::{Value, json};
use tonic::transport::{ClientTlsConfig, Endpoint};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus as GrpcServingStatus;
use tonic_health::pb::health_client::HealthClient;

use crate::{arg_or_env, normalize_http_base, process_env};

const LOCAL_TIMEOUT_GRACE: Duration = Duration::from_secs(2);

#[derive(Subcommand, Debug)]
pub(crate) enum TokenCommands {
    /// Mint a stateless HMAC-signed bearer token (`asv1.`).
    Mint(TokenMintArgs),
    /// Inspect an `asv1.` bearer token's claims and optionally verify its signature.
    Inspect(TokenInspectArgs),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub(crate) enum TokenRoleArg {
    Client,
    Worker,
}

#[derive(Args, Debug)]
pub(crate) struct TokenMintArgs {
    #[arg(long, default_value = "default")]
    namespace: String,
    #[arg(long, value_enum)]
    role: TokenRoleArg,
    #[arg(long)]
    subject: String,
    #[arg(long)]
    ttl_secs: Option<u64>,
    #[arg(long)]
    forced_pool: Option<String>,
    #[arg(long)]
    jti: Option<String>,
    #[arg(long)]
    signing_key: Option<String>,
    #[arg(long)]
    json: bool,
}

#[derive(Args, Debug)]
pub(crate) struct TokenInspectArgs {
    token: String,
    #[arg(long)]
    signing_key: Option<String>,
}

#[derive(Args, Debug, Default)]
pub(crate) struct InvokeArgs {
    interface: String,
    #[arg(long)]
    input: Option<String>,
    #[arg(long)]
    json: bool,
    #[arg(long)]
    token: Option<String>,
    #[arg(long)]
    namespace: Option<String>,
    #[arg(long)]
    stream: bool,
    #[arg(long)]
    timeout_secs: Option<u64>,
    /// Transfer payloads and live streams directly peer-to-peer over iroh QUIC.
    #[arg(long)]
    direct: bool,
    /// Custom iroh relay URL for --direct (defaults to ANYSERVE_DIRECT_RELAY_URL).
    #[arg(long = "direct-relay-url", value_name = "URL")]
    direct_relay_url: Option<String>,
    /// Optional bearer token for the custom iroh relay (defaults to ANYSERVE_DIRECT_RELAY_TOKEN or ANYSERVE_TOKEN).
    #[arg(long = "direct-relay-token", value_name = "TOKEN")]
    direct_relay_token: Option<String>,
    /// Persistent Ed25519 secret key path for --direct (defaults to ANYSERVE_DIRECT_SECRET_KEY_PATH).
    #[arg(long = "direct-secret-key", value_name = "PATH")]
    direct_secret_key: Option<std::path::PathBuf>,
    /// Restrict --direct peer connections to the given EndpointId (repeatable).
    #[arg(long = "direct-allow-peer", value_name = "ENDPOINT_ID")]
    direct_allow_peers: Vec<String>,
    /// Byte threshold above which --direct switches from inline to iroh P2P transfer.
    #[arg(long = "direct-threshold-bytes", value_name = "BYTES")]
    direct_threshold_bytes: Option<usize>,
    /// Disable relays in --direct mode (LAN / direct UDP only).
    #[arg(long = "direct-no-relay")]
    direct_no_relay: bool,
    /// Omit local IP addresses from advertised direct URIs (relay-only signaling).
    #[arg(long = "direct-no-addrs")]
    direct_no_addrs: bool,
}

#[derive(Args, Debug, Default)]
pub(crate) struct DoctorArgs {
    #[arg(long)]
    token: Option<String>,
    #[arg(long)]
    json: bool,
    /// Also verify embedded P2P relay reachability and local iroh QUIC endpoint binding.
    #[arg(long)]
    p2p: bool,
}

fn signing_keys(cli: Option<String>) -> Vec<Vec<u8>> {
    parse_signing_keys(&arg_or_env(cli, SIGNING_KEYS_ENV, process_env).unwrap_or_default())
}

fn mint_token(args: TokenMintArgs) -> Result<(String, SignedTokenClaims, bool)> {
    anyhow::ensure!(
        args.ttl_secs != Some(0),
        "--ttl-secs must be positive; omit for a non-expiring token"
    );
    let key = signing_keys(args.signing_key)
        .into_iter()
        .next()
        .with_context(|| format!("signing key requires --signing-key or {SIGNING_KEYS_ENV}"))?;
    let subject = args.subject.trim().to_owned();
    anyhow::ensure!(!subject.is_empty(), "--subject must not be empty");
    let iat = now_ms() / 1000;
    let claims = SignedTokenClaims {
        jti: crate::serve_config::nonempty_trimmed(args.jti)
            .unwrap_or_else(|| generate_token("jti_")),
        ns: args.namespace.trim().to_owned(),
        role: match args.role {
            TokenRoleArg::Client => "client",
            TokenRoleArg::Worker => "worker",
        }
        .to_owned(),
        sub: subject,
        iat,
        exp: args.ttl_secs.map(|ttl| iat.saturating_add(ttl)),
        fp: crate::serve_config::nonempty_trimmed(args.forced_pool),
    };
    Ok((sign_token(&key, &claims)?, claims, args.json))
}

fn inspect_token(args: TokenInspectArgs) -> Result<(Value, Option<&'static str>)> {
    let keys = signing_keys(args.signing_key);
    let inspected = inspect_signed_token(args.token.trim(), &keys)?;
    let expired = inspected
        .claims
        .exp
        .is_some_and(|exp| exp <= now_ms() / 1000);
    let body = json!({
        "claims": inspected.claims,
        "signature_valid": inspected.signature_valid,
        "expired": expired,
    });
    let verify_err = if keys.is_empty() {
        None
    } else if inspected.signature_valid == Some(false) {
        Some("token signature verification failed")
    } else if expired {
        Some("token has expired")
    } else {
        None
    };
    Ok((body, verify_err))
}

pub(crate) fn run_token_command(command: TokenCommands) -> Result<()> {
    match command {
        TokenCommands::Mint(args) => {
            let (token, claims, as_json) = mint_token(args)?;
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({ "token": token, "claims": claims }))?
                );
            } else {
                println!("{token}");
            }
        }
        TokenCommands::Inspect(args) => {
            let (body, verify_err) = inspect_token(args)?;
            println!("{}", serde_json::to_string_pretty(&body)?);
            if let Some(msg) = verify_err {
                bail!("{msg}");
            }
        }
    }
    Ok(())
}

fn read_invoke_input(raw: Option<&str>, is_json: bool) -> Result<Vec<u8>> {
    let bytes = match raw {
        None => {
            if is_json {
                b"{}".to_vec()
            } else {
                Vec::new()
            }
        }
        Some("-") => {
            let mut buf = Vec::new();
            io::stdin()
                .read_to_end(&mut buf)
                .context("read invoke input from stdin")?;
            buf
        }
        Some(v) if let Some(path) = v.strip_prefix('@') => {
            std::fs::read(path).with_context(|| format!("read invoke input file '{path}'"))?
        }
        Some(v) => v.as_bytes().to_vec(),
    };
    if is_json {
        serde_json::from_slice::<serde::de::IgnoredAny>(&bytes)
            .context("--json input must be valid JSON")?;
    }
    Ok(bytes)
}

fn handle_invoke_event<W: io::Write>(
    ev: v2::ExecutionEvent,
    stream: bool,
    saw_frames: &mut bool,
    buffered: &mut Vec<u8>,
    out_writer: &mut W,
) -> Result<bool> {
    match ev.event {
        Some(v2::execution_event::Event::Output(out)) => {
            if out.progress {
                if tracing::enabled!(tracing::Level::DEBUG) && !out.data.is_empty() {
                    let mut stderr = io::stderr().lock();
                    let _ = stderr.write_all(&out.data);
                    let _ = stderr.flush();
                }
                return Ok(false);
            }
            *saw_frames = true;
            if stream {
                out_writer.write_all(&out.data)?;
                out_writer.flush()?;
            } else {
                buffered.extend_from_slice(&out.data);
            }
            Ok(false)
        }
        Some(v2::execution_event::Event::AttemptRestarted(_)) if !stream => {
            buffered.clear();
            *saw_frames = false;
            Ok(false)
        }
        Some(v2::execution_event::Event::Finished(fin)) => {
            if fin.state != v2::JobState::Succeeded as i32 {
                let msg = fin
                    .error
                    .as_ref()
                    .map(|e| format!("{}: {}", e.code, e.message))
                    .unwrap_or_else(|| format!("execution ended in state {}", fin.state));
                bail!("{msg}");
            }
            if *saw_frames {
                if !stream {
                    out_writer.write_all(buffered)?;
                    out_writer.flush()?;
                }
            } else {
                for obj in &fin.outputs {
                    match &obj.body {
                        Some(v2::object::Body::Inline(b)) => out_writer.write_all(b)?,
                        Some(v2::object::Body::Uri(u)) => writeln!(out_writer, "{u}")?,
                        None => {}
                    }
                }
                out_writer.flush()?;
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}

macro_rules! drain_events {
    ($events:expr, $stream:expr, $out:expr) => {{
        let (mut saw_frames, mut buffered, mut done) = (false, Vec::new(), false);
        while let Some(ev) = $events.message().await? {
            if handle_invoke_event(ev, $stream, &mut saw_frames, &mut buffered, $out)? {
                done = true;
                break;
            }
        }
        if done {
            Ok(())
        } else {
            Err(anyhow::anyhow!("execution ended without a terminal event"))
        }
    }};
}

async fn run_invoke_to_writer<W: io::Write>(
    endpoint: &str,
    args: InvokeArgs,
    out_writer: &mut W,
) -> Result<()> {
    anyhow::ensure!(
        args.timeout_secs != Some(0),
        "--timeout-secs must be positive"
    );
    #[cfg(not(feature = "direct"))]
    anyhow::ensure!(
        !args.direct,
        "--direct requires building anyserve with the 'direct' feature enabled"
    );
    let payload = read_invoke_input(args.input.as_deref(), args.json)?;
    let token = arg_or_env(args.token, TOKEN_ENV, process_env);
    let namespace = arg_or_env(args.namespace, NAMESPACE_ENV, process_env);

    #[cfg(feature = "direct")]
    let direct_cfg = if args.direct {
        let mut cfg = crate::p2p_commands::build_direct_config(
            args.direct_relay_url,
            args.direct_relay_token,
            token.clone(),
            args.direct_secret_key,
            args.direct_no_relay,
        );
        if !args.direct_allow_peers.is_empty() {
            cfg.allowed_peers = Some(
                args.direct_allow_peers
                    .iter()
                    .map(|raw| {
                        raw.trim().parse().with_context(|| {
                            format!("invalid --direct-allow-peer EndpointId '{raw}'")
                        })
                    })
                    .collect::<Result<Vec<_>>>()?,
            );
        }
        if let Some(t) = args.direct_threshold_bytes {
            cfg.threshold_bytes = t;
        }
        if args.direct_no_addrs {
            cfg.advertise_direct_addrs = false;
        }
        Some(cfg)
    } else {
        None
    };

    let mut metadata = HashMap::new();
    if args.json {
        metadata.insert("content_type".into(), "application/json".into());
    }
    let timeout_ms = args.timeout_secs.map_or(0, |s| s.saturating_mul(1000));
    let make_spec = |inputs| v2::JobSpec {
        demand: Some(v2::Demand {
            interface: args.interface,
            ..Default::default()
        }),
        inputs,
        policy: Some(v2::ExecutionPolicy {
            durability: v2::Durability::Ephemeral as i32,
            execution_timeout_ms: timeout_ms,
            total_timeout_ms: timeout_ms,
            ..Default::default()
        }),
        ..Default::default()
    };

    let fut = async {
        let client =
            ExecutionClient::connect_with_options(endpoint, token.as_deref(), namespace.as_deref())
                .await?;
        #[cfg(feature = "direct")]
        if let Some(cfg) = direct_cfg {
            let mut client = client.with_direct(cfg);
            let res = if args.stream {
                let mut inv = client.invoke_stream_direct(make_spec(Vec::new())).await?;
                if !payload.is_empty() {
                    inv.send_with_metadata(bytes::Bytes::from(payload), metadata)
                        .await?;
                }
                inv.finish_input().await?;
                drain_events!(inv, true, out_writer)
            } else {
                let mut evs = client
                    .invoke_direct(make_spec(vec![v2::Object {
                        body: Some(v2::object::Body::Inline(payload.into())),
                        metadata,
                    }]))
                    .await?;
                drain_events!(evs, false, out_writer)
            };
            if let Some(ep) = client.direct_endpoint_if_initialized() {
                ep.close().await;
            }
            return res;
        }

        let mut client = client;
        let mut evs = client
            .invoke(make_spec(vec![v2::Object {
                body: Some(v2::object::Body::Inline(payload.into())),
                metadata,
            }]))
            .await?;
        drain_events!(evs, args.stream, out_writer)
    };

    if let Some(secs) = args.timeout_secs {
        tokio::time::timeout(
            Duration::from_secs(secs).saturating_add(LOCAL_TIMEOUT_GRACE),
            fut,
        )
        .await
        .context("invoke timed out")?
    } else {
        fut.await
    }
}

pub(crate) async fn run_invoke_command(endpoint: &str, args: InvokeArgs) -> Result<()> {
    run_invoke_to_writer(endpoint, args, &mut io::stdout()).await
}

async fn probe(req: reqwest::RequestBuilder) -> Result<reqwest::Response, Value> {
    match req.send().await {
        Ok(resp) if resp.status().is_success() => Ok(resp),
        Ok(resp) => Err(json!({ "ok": false, "status": resp.status().as_u16() })),
        Err(err) => Err(json!({ "ok": false, "error": err.to_string() })),
    }
}

async fn probe_grpc_health(endpoint: &str) -> Result<i32, String> {
    let mut ep = Endpoint::from_shared(endpoint.to_owned())
        .map_err(|e| format!("invalid gRPC endpoint: {e}"))?
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(3));
    if endpoint
        .get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"))
    {
        ep = ep
            .tls_config(ClientTlsConfig::new().with_webpki_roots())
            .map_err(|e| format!("configure gRPC TLS: {e}"))?;
    }
    let ch = ep.connect().await.map_err(|e| e.to_string())?;
    let resp = HealthClient::new(ch)
        .check(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .map_err(|s| format!("gRPC health check failed ({}): {}", s.code(), s.message()))?;
    Ok(resp.into_inner().status)
}

struct EndpointDoctorReport {
    endpoint: String,
    healthy: bool,
    role: &'static str,
    leader_hint: Option<String>,
    checks: serde_json::Map<String, Value>,
}

impl EndpointDoctorReport {
    fn to_json(&self) -> Value {
        let mut obj = serde_json::Map::from_iter([
            ("endpoint".into(), json!(self.endpoint)),
            ("healthy".into(), json!(self.healthy)),
            ("role".into(), json!(self.role)),
            ("checks".into(), Value::Object(self.checks.clone())),
        ]);
        if let Some(leader) = &self.leader_hint {
            obj.insert("leader_endpoint".into(), json!(leader));
        }
        Value::Object(obj)
    }
}

async fn probe_single_endpoint(
    http: &reqwest::Client,
    raw_endpoint: &str,
    token: Option<&str>,
    check_p2p: bool,
) -> EndpointDoctorReport {
    let is_ws = raw_endpoint
        .trim()
        .split_once("://")
        .is_some_and(|(s, _)| s.eq_ignore_ascii_case("ws") || s.eq_ignore_ascii_case("wss"));
    let base = normalize_http_base(raw_endpoint);
    let (healthz, readyz_raw, info) = tokio::join!(
        probe(http.get(format!("{base}/healthz"))),
        http.get(format!("{base}/readyz")).send(),
        probe(http.get(format!("{base}/api/info"))),
    );

    if !is_ws
        && healthz.is_err()
        && let Ok(status) = probe_grpc_health(&base).await
    {
        let serving = status == GrpcServingStatus::Serving as i32;
        let label = match GrpcServingStatus::try_from(status) {
            Ok(GrpcServingStatus::Serving) => "SERVING",
            Ok(GrpcServingStatus::NotServing) => "NOT_SERVING",
            Ok(GrpcServingStatus::ServiceUnknown) => "SERVICE_UNKNOWN",
            _ => "UNKNOWN",
        };
        return EndpointDoctorReport {
            endpoint: base,
            healthy: serving,
            role: if serving { "leader" } else { "unhealthy" },
            leader_hint: None,
            checks: serde_json::Map::from_iter([(
                "grpc_health".into(),
                json!({ "ok": serving, "status": label }),
            )]),
        };
    }

    let mut checks = serde_json::Map::new();
    let mut healthy = true;
    let healthz_ok = healthz.is_ok();
    checks.insert(
        "healthz".into(),
        match healthz {
            Ok(r) => json!({ "ok": true, "status": r.status().as_u16() }),
            Err(failed) => {
                healthy = false;
                failed
            }
        },
    );

    let (mut explicit_standby, mut leader_hint) = (false, None);
    let readyz_val = match readyz_raw {
        Ok(r) if r.status().is_success() => json!({ "ok": true, "status": r.status().as_u16() }),
        Ok(r) => {
            let status = r.status().as_u16();
            let hdr = |k| {
                r.headers()
                    .get(k)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned)
            };
            let role_hdr = hdr("x-anyserve-role");
            leader_hint = hdr("x-anyserve-leader");
            if status == 503 && healthz_ok && role_hdr.as_deref() == Some("standby") {
                explicit_standby = true;
            }
            healthy = false;
            let mut val = json!({ "ok": false, "status": status });
            if let Some(role) = role_hdr {
                val["role"] = json!(role);
            }
            if let Some(leader) = &leader_hint {
                val["leader_endpoint"] = json!(leader);
            }
            val
        }
        Err(err) => {
            healthy = false;
            json!({ "ok": false, "error": err.to_string() })
        }
    };
    checks.insert("readyz".into(), readyz_val);

    let (mut auth_enabled, mut p2p_relay_enabled, mut p2p_relay_url) = (None, false, None);
    let info_val = match info {
        Ok(r) => {
            let status = r.status().as_u16();
            match r.json::<Value>().await {
                Ok(data) => {
                    auth_enabled = data.get("auth_enabled").and_then(Value::as_bool);
                    p2p_relay_enabled = data
                        .get("p2p_relay_enabled")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    p2p_relay_url = data
                        .get("p2p_relay_url")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned);
                    json!({ "ok": true, "status": status, "data": data })
                }
                Err(err) => {
                    healthy = false;
                    json!({ "ok": false, "status": status, "error": format!("invalid JSON response: {err}") })
                }
            }
        }
        Err(failed) => failed,
    };
    checks.insert("info".into(), info_val);

    if check_p2p {
        let relay_check = match p2p_relay_url
            .or_else(|| p2p_relay_enabled.then(|| format!("{base}/p2p")))
        {
            Some(url) => match probe(http.get(format!("{}/ping", url.trim_end_matches('/')))).await
            {
                Ok(r) => json!({ "ok": true, "relay_url": url, "status": r.status().as_u16() }),
                Err(mut failed) => {
                    healthy = false;
                    if let Some(obj) = failed.as_object_mut() {
                        obj.insert("relay_url".into(), json!(url));
                    }
                    failed
                }
            },
            None => {
                json!({ "ok": true, "enabled": false, "note": "embedded P2P relay not enabled on server" })
            }
        };
        checks.insert("p2p_relay".into(), relay_check);
        checks.insert(
            "p2p_local_endpoint".into(),
            probe_local_p2p(&mut healthy).await,
        );
    }

    if !explicit_standby && (token.is_some() || auth_enabled == Some(false)) {
        let mut req = http.get(format!("{base}/api/overview"));
        if let Some(tok) = token {
            req = req.bearer_auth(tok);
        }
        let ov_val = match probe(req).await {
            Ok(r) => {
                let status = r.status().as_u16();
                match r.json::<Value>().await {
                    Ok(body) => {
                        json!({ "ok": true, "status": status, "workers": body.get("workers").cloned().unwrap_or(Value::Null) })
                    }
                    Err(err) => {
                        healthy = false;
                        json!({ "ok": false, "status": status, "error": format!("invalid JSON response: {err}") })
                    }
                }
            }
            Err(failed) => {
                healthy = false;
                failed
            }
        };
        checks.insert("overview".into(), ov_val);
    }

    EndpointDoctorReport {
        endpoint: base,
        healthy,
        role: if healthy {
            "leader"
        } else if explicit_standby {
            "standby"
        } else {
            "unhealthy"
        },
        leader_hint,
        checks,
    }
}

async fn probe_local_p2p(healthy: &mut bool) -> Value {
    #[cfg(feature = "direct")]
    {
        use anyserve_client::direct::{DirectConfig, DirectEndpoint};
        let cfg = DirectConfig {
            disable_relays: true,
            bind_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 0))),
            ..DirectConfig::default()
        };
        match DirectEndpoint::bind(cfg).await {
            Ok(ep) => {
                let st = ep.status();
                let res = json!({
                    "ok": true,
                    "endpoint_id": st.endpoint_id.to_string(),
                    "direct_addrs": st.direct_addrs.iter().map(ToString::to_string).collect::<Vec<_>>(),
                });
                ep.close().await;
                res
            }
            Err(err) => {
                *healthy = false;
                json!({ "ok": false, "error": err.to_string() })
            }
        }
    }
    #[cfg(not(feature = "direct"))]
    {
        *healthy = false;
        json!({ "ok": false, "error": "built without 'direct' feature" })
    }
}

async fn evaluate_doctor_with_options(
    endpoint: &str,
    token: Option<&str>,
    check_p2p: bool,
) -> Result<(bool, Value, Vec<EndpointDoctorReport>)> {
    let raw: Vec<&str> = endpoint
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    anyhow::ensure!(!raw.is_empty(), "endpoint must not be empty");
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("build HTTP probe client")?;

    let reports = futures::future::join_all(
        raw.into_iter()
            .map(|ep| probe_single_endpoint(&http, ep, token, check_p2p)),
    )
    .await;
    let healthy = if reports.len() == 1 {
        reports[0].healthy
    } else {
        reports.iter().any(|r| r.healthy)
            && reports.iter().all(|r| r.healthy || r.role == "standby")
    };
    let json_report = if reports.len() == 1 {
        reports[0].to_json()
    } else {
        json!({
            "healthy": healthy,
            "endpoints": reports.iter().map(EndpointDoctorReport::to_json).collect::<Vec<_>>(),
        })
    };
    Ok((healthy, json_report, reports))
}

pub(crate) async fn run_doctor_command(endpoint: &str, args: DoctorArgs) -> Result<()> {
    let token = arg_or_env(args.token, TOKEN_ENV, process_env);
    let (healthy, json_report, reports) =
        evaluate_doctor_with_options(endpoint, token.as_deref(), args.p2p).await?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&json_report)?);
    } else {
        for r in &reports {
            println!("Endpoint: {}", r.endpoint);
            for (name, val) in &r.checks {
                let tag = if val.get("ok").and_then(Value::as_bool).unwrap_or(false) {
                    "ok"
                } else {
                    "FAIL"
                };
                println!("[{tag}] {name}: {val}");
            }
        }
    }
    anyhow::ensure!(healthy, "doctor health checks failed");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{Server, Worker};
    use anyserve_client::execution::Attempt;
    use anyserve_core::auth::AuthPolicy;
    use anyserve_core::runtime::api::RuntimeConfig;
    use axum::{Router, http::StatusCode, response::Redirect, routing::get};
    use tokio_stream::wrappers::TcpListenerStream;

    #[test]
    fn token_mint_inspect_and_input_validation() {
        let key = "test-signing-key-0123456789abcdef";
        let (tok, claims, _) = mint_token(TokenMintArgs {
            namespace: " team-z ".into(),
            role: TokenRoleArg::Client,
            subject: " ci ".into(),
            ttl_secs: Some(600),
            forced_pool: Some(" gpu ".into()),
            jti: Some(" j1 ".into()),
            signing_key: Some(key.into()),
            json: false,
        })
        .unwrap();
        assert_eq!(
            (
                claims.ns.as_str(),
                claims.sub.as_str(),
                claims.fp.as_deref()
            ),
            ("team-z", "ci", Some("gpu"))
        );
        let (body, err) = inspect_token(TokenInspectArgs {
            token: tok.clone(),
            signing_key: Some(key.into()),
        })
        .unwrap();
        assert!(err.is_none() && body["signature_valid"] == true && body["expired"] == false);
        assert!(
            run_token_command(TokenCommands::Inspect(TokenInspectArgs {
                token: tok,
                signing_key: Some("bad".into())
            }))
            .is_err()
        );

        let expired = sign_token(
            key.as_bytes(),
            &SignedTokenClaims {
                jti: "e".into(),
                ns: "default".into(),
                role: "worker".into(),
                sub: "w".into(),
                iat: 1,
                exp: Some(2),
                fp: None,
            },
        )
        .unwrap();
        assert_eq!(
            inspect_token(TokenInspectArgs {
                token: expired,
                signing_key: Some(key.into())
            })
            .unwrap()
            .1,
            Some("token has expired")
        );

        assert_eq!(
            normalize_http_base("WSS://A.Example.Com/"),
            "https://A.Example.Com"
        );
        assert_eq!(read_invoke_input(Some("hello"), false).unwrap(), b"hello");
        assert!(read_invoke_input(Some("{bad"), true).is_err());
    }

    #[tokio::test]
    async fn invoke_streaming_unary_and_failure() {
        assert!(
            run_invoke_to_writer(
                "http://127.0.0.1:1",
                InvokeArgs {
                    interface: "x".into(),
                    timeout_secs: Some(0),
                    ..Default::default()
                },
                &mut Vec::new()
            )
            .await
            .is_err()
        );

        let server = Server::start(RuntimeConfig::default(), AuthPolicy::default()).await;
        let mut worker = Worker::connect(&server, "w-inv", vec!["demo.v1".into()], 2).await;

        let ep = server.endpoint.clone();
        let t = tokio::spawn(async move {
            let mut out = Vec::new();
            run_invoke_to_writer(
                &ep,
                InvokeArgs {
                    interface: "demo.v1".into(),
                    input: Some(r#"{"k":1}"#.into()),
                    json: true,
                    stream: true,
                    timeout_secs: Some(5),
                    ..Default::default()
                },
                &mut out,
            )
            .await
            .unwrap();
            out
        });
        let a = worker.assignment().await;
        let mut att = Attempt::open(
            &mut worker.session.data,
            &a,
            &worker.limits,
            worker.heartbeat_timeout,
        )
        .await
        .unwrap();
        assert_eq!(
            att.inputs[0]
                .metadata
                .get("content_type")
                .map(String::as_str),
            Some("application/json")
        );
        att.frame(b"ignore".to_vec().into(), HashMap::new(), true)
            .await
            .unwrap();
        att.frame(b"ok".to_vec().into(), HashMap::new(), false)
            .await
            .unwrap();
        att.finish(&[], v2::finish::Outcome::Succeeded(v2::Succeeded {}))
            .await
            .unwrap();
        assert_eq!(t.await.unwrap(), b"ok");
        server.stop().await;
    }

    #[tokio::test]
    async fn doctor_http_grpc_standby_and_p2p() {
        let spawn = |r: Router| async {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = l.local_addr().unwrap();
            let h = tokio::spawn(async move { axum::serve(l, r).await.unwrap() });
            (format!("http://{addr}"), h)
        };
        let (ok_ep, h1) = spawn(
            Router::new()
                .route("/healthz", get(|| async { StatusCode::NO_CONTENT }))
                .route("/readyz", get(|| async { StatusCode::NO_CONTENT }))
                .route(
                    "/api/info",
                    get(|| async {
                        axum::Json(json!({ "auth_enabled": false, "p2p_relay_enabled": true }))
                    }),
                )
                .route(
                    "/api/overview",
                    get(|| async { axum::Json(json!({ "workers": { "healthy": 2 } })) }),
                )
                .route("/p2p/ping", get(|| async { StatusCode::OK })),
        )
        .await;
        let (redir_ep, h2) = spawn(
            Router::new()
                .route("/healthz", get(|| async { Redirect::temporary("/login") }))
                .route("/readyz", get(|| async { Redirect::temporary("/login") })),
        )
        .await;
        let leader = ok_ep.clone();
        let (standby_ep, h3) = spawn(
            Router::new()
                .route("/healthz", get(|| async { StatusCode::NO_CONTENT }))
                .route(
                    "/readyz",
                    get(move || {
                        let l = leader.clone();
                        async move {
                            (
                                StatusCode::SERVICE_UNAVAILABLE,
                                [
                                    ("x-anyserve-role", "standby".to_string()),
                                    ("x-anyserve-leader", l),
                                ],
                            )
                        }
                    }),
                )
                .route(
                    "/api/info",
                    get(|| async { axum::Json(json!({ "auth_enabled": false })) }),
                ),
        )
        .await;

        let (ok, rep, _) = evaluate_doctor_with_options(&ok_ep, None, cfg!(feature = "direct"))
            .await
            .unwrap();
        assert!(ok, "{rep}");
        assert_eq!(rep["checks"]["overview"]["workers"]["healthy"], 2);
        assert!(
            !evaluate_doctor_with_options(&redir_ep, None, false)
                .await
                .unwrap()
                .0
        );

        let (ha_ok, ha_rep, _) =
            evaluate_doctor_with_options(&format!("{ok_ep},{standby_ep}"), None, false)
                .await
                .unwrap();
        assert!(
            ha_ok && ha_rep["endpoints"][1]["role"] == "standby",
            "{ha_rep}"
        );

        // gRPC health fallback
        let gl = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gaddr = gl.local_addr().unwrap();
        let (mut r, svc) = tonic_health::server::health_reporter();
        r.set_service_status("", tonic_health::ServingStatus::Serving)
            .await;
        let h4 = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(TcpListenerStream::new(gl))
                .await
                .unwrap();
        });
        let (gok, grep, _) = evaluate_doctor_with_options(&format!("http://{gaddr}"), None, false)
            .await
            .unwrap();
        assert!(
            gok && grep["checks"]["grpc_health"]["status"] == "SERVING",
            "{grep}"
        );
        for h in [h1, h2, h3, h4] {
            h.abort();
        }
    }

    #[cfg(feature = "direct")]
    #[tokio::test]
    async fn invoke_direct_buffered_and_streaming_roundtrip() {
        use anyserve_client::direct::{DirectCancel, DirectConfig, DirectEndpoint};
        use anyserve_client::execution::DirectWorkerSession;
        use std::sync::Arc;

        let server = Server::start(RuntimeConfig::default(), AuthPolicy::default()).await;
        let ep = DirectEndpoint::bind(DirectConfig {
            disable_relays: true,
            bind_addr: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 0))),
            threshold_bytes: 1,
            ..Default::default()
        })
        .await
        .unwrap();
        let mut ws = DirectWorkerSession::connect(
            &server.endpoint,
            None,
            v2::Hello {
                worker_id: "cli-dir-w".into(),
                interfaces: vec!["cli.dir.v1".into()],
                max_concurrency: 2,
                ..Default::default()
            },
            Arc::clone(&ep),
        )
        .await
        .unwrap();
        let limits = match ws.session.messages.message().await.unwrap().unwrap().msg {
            Some(v2::server_message::Msg::Welcome(w)) => w.limits.unwrap(),
            other => panic!("expected welcome, got {other:?}"),
        };
        ws.session
            .control
            .send(v2::WorkerMessage {
                msg: Some(v2::worker_message::Msg::Credit(v2::Credit {
                    free_slots: 2,
                })),
            })
            .await
            .unwrap();
        let w_task = tokio::spawn(async move {
            for _ in 0..2 {
                let Some(Ok(v2::ServerMessage {
                    msg: Some(v2::server_message::Msg::Assign(a)),
                })) = ws.session.messages.message().await.transpose()
                else {
                    break;
                };
                ws.session
                    .control
                    .send(v2::WorkerMessage {
                        msg: Some(v2::worker_message::Msg::AssignReply(v2::AssignReply {
                            lease_id: a.lease_id.clone(),
                            accepted: true,
                            reject_reason: String::new(),
                        })),
                    })
                    .await
                    .unwrap();
                if a.streaming_input
                    || a.metadata
                        .contains_key(anyserve_client::DIRECT_STREAM_URI_METADATA_KEY)
                {
                    let mut att = ws
                        .open_stream_attempt(
                            &a,
                            &limits,
                            Duration::from_secs(5),
                            &DirectCancel::new(),
                        )
                        .await
                        .unwrap();
                    assert!(att.is_p2p());
                    while let Some(c) = att.input_chunk().await.unwrap() {
                        let mut u = c.data.to_vec();
                        u.make_ascii_uppercase();
                        att.frame(u.into(), HashMap::new(), false).await.unwrap();
                    }
                    att.finish_succeeded(Vec::new()).await.unwrap();
                } else {
                    let mut att = ws
                        .open_attempt(&a, &limits, Duration::from_secs(5), &DirectCancel::new())
                        .await
                        .unwrap();
                    let b = match &att.inputs()[0].body {
                        Some(v2::object::Body::Inline(b)) => b.clone(),
                        _ => bytes::Bytes::new(),
                    };
                    let mut r = b.to_vec();
                    r.reverse();
                    att.finish_succeeded(vec![(r.into(), HashMap::new())])
                        .await
                        .unwrap();
                }
                ws.session
                    .control
                    .send(v2::WorkerMessage {
                        msg: Some(v2::worker_message::Msg::Credit(v2::Credit {
                            free_slots: 2,
                        })),
                    })
                    .await
                    .unwrap();
            }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;

        let mut out1 = Vec::new();
        run_invoke_to_writer(
            &server.endpoint,
            InvokeArgs {
                interface: "cli.dir.v1".into(),
                input: Some("abcdef".into()),
                direct: true,
                direct_threshold_bytes: Some(1),
                direct_no_relay: true,
                timeout_secs: Some(10),
                ..Default::default()
            },
            &mut out1,
        )
        .await
        .unwrap();
        assert_eq!(out1, b"fedcba");

        let mut out2 = Vec::new();
        run_invoke_to_writer(
            &server.endpoint,
            InvokeArgs {
                interface: "cli.dir.v1".into(),
                input: Some("direct-stream".into()),
                stream: true,
                direct: true,
                direct_no_relay: true,
                timeout_secs: Some(10),
                ..Default::default()
            },
            &mut out2,
        )
        .await
        .unwrap();
        assert_eq!(out2, b"DIRECT-STREAM");

        w_task.await.unwrap();
        ep.close().await;
        server.stop().await;
    }
}
