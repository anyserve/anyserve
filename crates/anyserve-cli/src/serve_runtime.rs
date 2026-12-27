use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use anyserve_core::auth::{AuthLayer, AuthPolicy};
use anyserve_core::client_service::ClientGrpcService;
use anyserve_core::router::RuntimeRouter;
use anyserve_core::runtime::Runtime;
use anyserve_core::runtime::api::RuntimeConfig;
use anyserve_core::sharding::{MAX_SHARD_COUNT, RebalanceInput, ShardLeaseOwner, plan_next_move};
use anyserve_core::worker_service::WorkerGrpcService;
use anyserve_proto::v2::{client_server::ClientServer, worker_server::WorkerServer};
use clap::Args;
use sqlx::Row;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Identity, Server, ServerTlsConfig};
use tracing::{info, warn};

use crate::normalize_http_base;
use crate::serve_config::{
    AuthRevocationConfig, AutoTokens, GrpcConfig, ResolvedServeConfig, ServeOverrides,
    nonempty_trimmed, sqlite_sibling_path,
};
use crate::serve_console::{ControlPlaneMetadata, format_host_port};

#[cfg(test)]
mod tests;

const MAX_PENDING_RESET_STREAMS: usize = 1024;
const REVOCATION_STARTUP_TIMEOUT: Duration = Duration::from_secs(3);
const REVOCATION_MAX_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Args, Debug)]
pub(crate) struct ServeArgs {
    #[command(flatten)]
    pub(crate) overrides: ServeOverrides,
    /// Number of PostgreSQL virtual shards to host in this control-plane process.
    #[arg(long = "shards", value_name = "COUNT")]
    shards: Option<u32>,
}

#[derive(Clone, Debug)]
pub(crate) struct StartupSummary<'a> {
    pub grpc_addr: Option<SocketAddr>,
    pub grpc_tls_enabled: bool,
    pub console_addr: Option<SocketAddr>,
    pub embedded_console_ui: bool,
    pub public_endpoint: Option<&'a str>,
    pub p2p_relay_url: Option<&'a str>,
    pub auth_enabled: bool,
    pub auto_tokens: Option<&'a AutoTokens>,
}

fn connectable_addr(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V4(v4) if v4.ip().is_unspecified() => {
            SocketAddr::from(([127, 0, 0, 1], v4.port()))
        }
        SocketAddr::V6(v6) if v6.ip().is_unspecified() => {
            SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], v6.port()))
        }
        other => other,
    }
}

fn percent_encode(input: &str) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

fn console_http_base(console_addr: SocketAddr, public_endpoint: Option<&str>) -> String {
    if let Some(raw) = public_endpoint {
        let base = normalize_http_base(raw);
        if base.starts_with("http://") || base.starts_with("https://") {
            return base;
        }
    }
    format!("http://{}", connectable_addr(console_addr))
}

pub(crate) fn format_startup_summary(s: &StartupSummary<'_>) -> String {
    use std::fmt::Write;
    let scheme = if s.grpc_tls_enabled { "https" } else { "http" };
    let mut out = String::from("AnyServe relay ready\n");
    match s.grpc_addr {
        Some(a) => {
            let _ = writeln!(out, "  gRPC:     {scheme}://{a}");
        }
        None => {
            let _ = writeln!(out, "  gRPC:     disabled");
        }
    }
    match s.console_addr {
        Some(a) => {
            let ui = if s.embedded_console_ui {
                " (embedded UI enabled)"
            } else {
                ""
            };
            let _ = writeln!(out, "  Console:  http://{a}{ui}");
        }
        None => {
            let _ = writeln!(out, "  Console:  disabled");
        }
    }
    if let Some(ep) = s.public_endpoint {
        let _ = writeln!(out, "  Public:   {ep}");
    }
    if let Some(url) = s.p2p_relay_url {
        let _ = writeln!(out, "  P2P relay: {url}");
    }
    if let Some(auto) = s.auto_tokens {
        let detail = match (&auto.persisted_path, auto.reused_existing) {
            (Some(p), true) => format!("auto-token loaded from {}", p.display()),
            (Some(p), false) => format!("auto-generated, saved to {}", p.display()),
            (None, _) => "auto-generated, ephemeral".into(),
        };
        let _ = writeln!(
            out,
            "  Auth:     enabled ({detail})\n  Client token: {}\n  Worker token: {}",
            auto.client_token, auto.worker_token
        );
    } else {
        let _ = writeln!(
            out,
            "  Auth:     {}",
            if s.auth_enabled {
                "enabled"
            } else {
                "disabled (anonymous)"
            }
        );
    }
    if let (Some(addr), Some(auto)) = (s.console_addr, s.auto_tokens)
        && !auto.client_token.trim().is_empty()
    {
        let _ = writeln!(
            out,
            "  Console login: {}/#token={}",
            console_http_base(addr, s.public_endpoint),
            percent_encode(auto.client_token.trim())
        );
    }
    let endpoint = s
        .public_endpoint
        .map(str::to_owned)
        .or_else(|| {
            s.grpc_addr
                .map(|a| format!("{scheme}://{}", connectable_addr(a)))
        })
        .or_else(|| {
            s.console_addr
                .map(|a| format!("ws://{}", connectable_addr(a)))
        });
    if let Some(ep) = endpoint {
        let tok = match (s.auto_tokens, s.auth_enabled) {
            (Some(auto), _) => auto.client_token.as_str(),
            (None, true) => "<client-or-worker-token>",
            (None, false) => "\"\"",
        };
        let _ = writeln!(
            out,
            "  Quickstart:\n    export ANYSERVE_ENDPOINT={ep}\n    export ANYSERVE_TOKEN={tok}"
        );
    }
    out.trim_end_matches('\n').to_owned()
}

fn emit_startup_ready(s: &StartupSummary<'_>, json_logs: bool) {
    if json_logs {
        let grpc = s.grpc_addr.map(|a| a.to_string());
        let console = s.console_addr.map(|a| a.to_string());
        let auto_token_source =
            s.auto_tokens
                .map(|a| match (&a.persisted_path, a.reused_existing) {
                    (Some(_), true) => "reloaded",
                    (Some(_), false) => "persisted",
                    (None, _) => "ephemeral",
                });
        let auto_token_path = s
            .auto_tokens
            .and_then(|a| a.persisted_path.as_ref())
            .map(|p| p.display().to_string());
        info!(
            grpc = grpc.as_deref(),
            grpc_tls = s.grpc_tls_enabled,
            console = console.as_deref(),
            embedded_ui = s.embedded_console_ui,
            public_endpoint = s.public_endpoint,
            p2p_relay_url = s.p2p_relay_url,
            auth_enabled = s.auth_enabled,
            auto_token_source,
            auto_token_path = auto_token_path.as_deref(),
            "anyserve relay ready"
        );
    } else {
        eprintln!("{}", format_startup_summary(s));
    }
}

pub(crate) fn validate_listeners(config: &ResolvedServeConfig) -> Result<()> {
    anyhow::ensure!(
        config.grpc.enabled || config.console.is_some(),
        "cannot disable gRPC server when console server is also disabled"
    );
    if config.p2p.relay_enabled {
        #[cfg(not(feature = "direct"))]
        anyhow::bail!(
            "embedded P2P relay requires building anyserve with the 'direct' feature enabled"
        );
        #[cfg(feature = "direct")]
        anyhow::ensure!(
            config.console.is_some(),
            "embedded P2P relay requires the HTTP console listener (--console-listen or [console])"
        );
    }
    Ok(())
}

async fn load_grpc_tls(config: &GrpcConfig) -> Result<Option<ServerTlsConfig>> {
    if !config.tls_enabled {
        return Ok(None);
    }
    let cert = config
        .cert_file
        .as_deref()
        .context("--grpc-cert-file is required when TLS is enabled")?;
    let key = config
        .key_file
        .as_deref()
        .context("--grpc-key-file is required when TLS is enabled")?;
    let id = Identity::from_pem(
        tokio::fs::read(cert)
            .await
            .context("read tls certificate")?,
        tokio::fs::read(key).await.context("read tls private key")?,
    );
    Ok(Some(ServerTlsConfig::new().identity(id)))
}

async fn bind_opt(
    addr: Option<SocketAddr>,
    label: &str,
) -> Result<Option<(tokio::net::TcpListener, SocketAddr)>> {
    let Some(addr) = addr else { return Ok(None) };
    let l = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind {label} listener {addr}"))?;
    let bound = l
        .local_addr()
        .with_context(|| format!("read bound {label} address"))?;
    Ok(Some((l, bound)))
}

pub(crate) async fn run(args: ServeArgs, json_logs: bool) -> Result<()> {
    let requested_shards = args.shards;
    let config = ResolvedServeConfig::load(args.overrides)?;
    validate_listeners(&config)?;

    let grpc_addr = config
        .grpc
        .enabled
        .then(|| resolve_socket_addr(&format_host_port(&config.grpc.host, config.grpc.port)))
        .transpose()?;
    let console_addr = config
        .console
        .as_ref()
        .map(|c| resolve_socket_addr(&c.listen))
        .transpose()?;
    let grpc_tls = if config.grpc.enabled {
        load_grpc_tls(&config.grpc).await?
    } else {
        None
    };
    let runtime_mode = config.runtime_mode();
    let settings_path =
        sqlite_sibling_path(config.runtime.journal.as_ref(), "runtime-settings.json");

    let ResolvedServeConfig {
        config_path,
        grpc,
        mut runtime,
        console: console_config,
        public_endpoint,
        auth,
        auth_revocation,
        auto_tokens,
        p2p,
    } = config;

    if let Some(pg) = runtime.journal.as_mut().and_then(|j| j.postgres.as_mut())
        && pg.advertise_endpoint.is_none()
    {
        pg.advertise_endpoint = nonempty_trimmed(std::env::var("ANYSERVE_ADVERTISE_ENDPOINT").ok())
            .or_else(|| {
                console_config
                    .as_ref()
                    .and_then(|c| c.public_endpoint.clone())
            })
            .or_else(|| {
                console_config.as_ref().and_then(|c| {
                    let l = c.listen.trim();
                    (!l.starts_with("0.0.0.0:") && !l.starts_with("[::]:") && !l.ends_with(":0"))
                        .then(|| format!("http://{l}"))
                })
            });
    }

    let has_pg = runtime
        .journal
        .as_ref()
        .and_then(|j| j.postgres.as_ref())
        .is_some();
    let configured_shards = runtime
        .journal
        .as_ref()
        .and_then(|j| j.postgres.as_ref())
        .map_or(1, |p| p.shard_count);
    let shard_count = requested_shards.unwrap_or(configured_shards);
    anyhow::ensure!(
        (1..=MAX_SHARD_COUNT).contains(&shard_count),
        "--shards must be between 1 and {MAX_SHARD_COUNT}"
    );
    anyhow::ensure!(
        shard_count == 1 || has_pg,
        "--shards requires the PostgreSQL journal backend"
    );
    if let Some(pg) = runtime.journal.as_mut().and_then(|j| j.postgres.as_mut()) {
        if shard_count > 1 && pg.shard_id != 0 {
            warn!(
                configured_shard_id = pg.shard_id,
                "ignoring journal.shard_id because this process hosts every shard"
            );
        }
        pg.shard_count = shard_count;
        pg.shard_id = 0;
    }

    let has_leased_journal = runtime
        .journal
        .as_ref()
        .is_some_and(|j| j.postgres.is_some() || j.cloudflare.is_some());
    let pg_rebalance_info = runtime
        .journal
        .as_ref()
        .and_then(|j| j.postgres.as_ref())
        .filter(|_| shard_count > 1)
        .and_then(|pg| {
            Some((
                pg.url.clone(),
                pg.schema.clone(),
                pg.advertise_endpoint.clone()?,
            ))
        });
    let supervisor_config = has_leased_journal.then(|| runtime.clone());

    let mut runtimes = Vec::with_capacity(shard_count as usize);
    if shard_count == 1 {
        runtimes.push(
            Runtime::start(runtime)
                .await
                .context("start execution runtime for shard 0")?,
        );
    } else {
        for shard_id in 0..shard_count {
            let mut shard_cfg = runtime.clone();
            if let Some(pg) = shard_cfg.journal.as_mut().and_then(|j| j.postgres.as_mut()) {
                pg.shard_count = shard_count;
                pg.shard_id = shard_id;
            }
            runtimes.push(
                Runtime::start(shard_cfg)
                    .await
                    .with_context(|| format!("start execution runtime for shard {shard_id}"))?,
            );
        }
    }
    let router = RuntimeRouter::new(runtimes, shard_count)
        .context("build namespace shard runtime router")?;
    if let Some(ref path) = settings_path {
        match crate::serve_console::settings::SettingsStore::load_file(path) {
            Ok(Some(saved)) => match router.primary().update_live_settings(saved) {
                Ok(_) => {
                    info!(path = %path.display(), "loaded persisted runtime settings overrides")
                }
                Err(error) => {
                    warn!(path = %path.display(), %error, "ignoring invalid persisted settings")
                }
            },
            Ok(None) => {}
            Err(error) => {
                warn!(path = %path.display(), %error, "failed reading persisted settings")
            }
        }
    }

    let auth = Arc::new(auth);
    if !auth.is_enabled() {
        warn!("auth is disabled; configure [auth] tokens before exposing beyond a trusted network");
    }

    let (grpc_bound, console_bound) = match async {
        anyhow::Ok((
            bind_opt(grpc_addr, "gRPC").await?,
            bind_opt(console_addr, "console").await?,
        ))
    }
    .await
    {
        Ok(bound) => bound,
        Err(e) => {
            router.shutdown().await;
            return Err(e);
        }
    };
    let grpc_bound_addr = grpc_bound.as_ref().map(|(_, a)| *a);
    let console_bound_addr = console_bound.as_ref().map(|(_, a)| *a);

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let supervisor_task = supervisor_config.map(|cfg| {
        tokio::spawn(supervise_shards(
            router.clone(),
            cfg,
            shard_count,
            shutdown_tx.subscribe(),
        ))
    });
    let rebalance_task = pg_rebalance_info.map(|(url, schema, ep)| {
        tokio::spawn(run_rebalance_loop(
            url,
            schema,
            ep,
            router.clone(),
            shutdown_tx.subscribe(),
        ))
    });
    let settings_sync_task = router.primary().supports_cluster_settings().then(|| {
        let sync_router = router.clone();
        let mut sync_shutdown = shutdown_tx.subscribe();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(2));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        for rt in sync_router.runtimes().iter() {
                            if let Err(error) = rt.refresh_persisted_live_settings().await {
                                warn!(%error, "persisted settings refresh failed");
                            }
                        }
                    }
                    r = sync_shutdown.changed() => if r.is_err() || *sync_shutdown.borrow() { break },
                }
            }
        })
    });

    let mut revocation_sync_ok = None;
    if let Some(rev_cfg) = auth_revocation {
        let sync_ok = Arc::new(AtomicBool::new(false));
        revocation_sync_ok = Some(Arc::clone(&sync_ok));
        match reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
        {
            Ok(client) => {
                let (init_fails, init_err) = match tokio::time::timeout(
                    REVOCATION_STARTUP_TIMEOUT,
                    poll_revocations_once_all(&client, &rev_cfg, &auth, &router, &sync_ok),
                )
                .await
                {
                    Ok(Ok(())) => (0, None),
                    Ok(Err(e)) => {
                        warn!(url = %rev_cfg.url, error = %e, "initial auth revocation sync failed");
                        (1, Some(e))
                    }
                    Err(_) => {
                        let msg = "initial auth revocation sync timed out".to_owned();
                        warn!(url = %rev_cfg.url, "{msg}");
                        (1, Some(msg))
                    }
                };
                tokio::spawn(run_revocation_poller(
                    client,
                    rev_cfg,
                    Arc::clone(&auth),
                    router.clone(),
                    sync_ok,
                    init_fails,
                    init_err,
                    shutdown_tx.subscribe(),
                ));
            }
            Err(error) => warn!(%error, "build HTTP client for auth revocation poller"),
        }
    }

    let p2p_relay_url = p2p
        .relay_url
        .as_deref()
        .map(|u| u.trim_end_matches('/').to_owned())
        .or_else(|| {
            p2p.relay_enabled
                .then_some(console_bound_addr)
                .flatten()
                .map(|a| format!("{}/p2p", console_http_base(a, public_endpoint.as_deref())))
        });
    #[cfg(feature = "direct")]
    let p2p_relay = p2p.relay_enabled.then(|| {
        crate::p2p_relay::EmbeddedP2pRelay::new(
            Arc::clone(&auth),
            p2p.relay_auth_token.clone(),
            p2p.max_relay_clients,
        )
    });

    let grpc_listen = match grpc_bound_addr {
        Some(b) if grpc.port == 0 => format_host_port(&grpc.host, b.port()),
        _ => format_host_port(&grpc.host, grpc.port),
    };
    let console_meta = ControlPlaneMetadata {
        grpc_enabled: grpc.enabled,
        grpc_listen,
        grpc_tls_enabled: grpc.tls_enabled,
        public_endpoint: console_config
            .as_ref()
            .and_then(|c| c.public_endpoint.clone()),
        auth_portal_url: console_config
            .as_ref()
            .and_then(|c| c.auth_portal_url.clone()),
        public_demo_namespace: console_config
            .as_ref()
            .and_then(|c| c.public_demo_namespace.clone()),
        p2p_relay_enabled: p2p.relay_enabled,
        p2p_relay_url: p2p_relay_url.clone(),
        #[cfg(feature = "direct")]
        p2p_relay,
        revocation_sync_ok,
        settings_path,
    };

    let mut servers = tokio::task::JoinSet::new();
    if let Some((listener, _)) = grpc_bound {
        servers.spawn(run_grpc_server(
            listener,
            grpc_tls,
            router.clone(),
            AuthPolicy::clone(&auth),
            shutdown_rx,
        ));
    } else {
        drop(shutdown_rx);
    }
    if let (Some(adapter), Some((listener, _))) = (console_config, console_bound) {
        servers.spawn(crate::serve_console::run_server_with_router(
            listener,
            router.clone(),
            adapter,
            console_meta,
            runtime_mode,
            Arc::clone(&auth),
            shutdown_tx.subscribe(),
        ));
    }

    let tls = grpc.tls_enabled;
    match (grpc_bound_addr, config_path.as_ref().map(|p| p.display())) {
        (Some(grpc), Some(cfg)) => info!(%grpc, tls, config = %cfg, "control plane started"),
        (Some(grpc), None) => info!(%grpc, tls, "control plane started"),
        (None, Some(cfg)) => info!(grpc_enabled = false, config = %cfg, "control plane started"),
        (None, None) => info!(grpc_enabled = false, "control plane started"),
    }
    if let Some(console) = console_bound_addr {
        info!(
            %console,
            embedded_ui = cfg!(feature = "embed-console"),
            p2p_relay = p2p.relay_enabled,
            p2p_relay_url = p2p_relay_url.as_deref(),
            "console api started"
        );
    }
    emit_startup_ready(
        &StartupSummary {
            grpc_addr: grpc_bound_addr,
            grpc_tls_enabled: grpc.tls_enabled,
            console_addr: console_bound_addr,
            embedded_console_ui: cfg!(feature = "embed-console"),
            public_endpoint: public_endpoint.as_deref(),
            p2p_relay_url: p2p_relay_url.as_deref(),
            auth_enabled: auth.is_enabled(),
            auto_tokens: auto_tokens.as_ref(),
        },
        json_logs,
    );

    let failure = tokio::select! {
        sig = shutdown_signal() => { sig?; None }
        ended = servers.join_next() => Some(match ended {
            Some(Ok(Err(e))) => e,
            Some(Err(e)) => e.into(),
            _ => anyhow::anyhow!("a configured server stopped unexpectedly"),
        }),
    };
    router.begin_drain();
    let _ = shutdown_tx.send(true);
    let drained = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(joined) = servers.join_next().await {
            if let Ok(Err(error)) = joined {
                warn!(%error, "server stopped during shutdown");
            }
        }
    })
    .await;
    if drained.is_err() {
        servers.abort_all();
    }
    if let Some(t) = supervisor_task {
        let _ = tokio::time::timeout(Duration::from_secs(2), t).await;
    }
    if let Some(t) = rebalance_task {
        t.abort();
    }
    if let Some(t) = settings_sync_task {
        t.abort();
    }
    router.shutdown().await;
    if let Some(err) = failure {
        return Err(err);
    }
    Ok(())
}

fn next_revocation_delay(base: Duration, failures: u32) -> Duration {
    if failures == 0 {
        base
    } else {
        base.saturating_mul(1u32 << failures.min(10))
            .min(REVOCATION_MAX_BACKOFF.max(base))
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_revocation_poller(
    client: reqwest::Client,
    cfg: AuthRevocationConfig,
    auth: Arc<AuthPolicy>,
    router: RuntimeRouter,
    sync_ok: Arc<AtomicBool>,
    mut failures: u32,
    mut last_error: Option<String>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = tokio::time::sleep(next_revocation_delay(cfg.poll_interval, failures)) => {}
            _ = shutdown.changed() => if *shutdown.borrow() { break },
        }
        if *shutdown.borrow() {
            break;
        }
        match poll_revocations_once_all(&client, &cfg, &auth, &router, &sync_ok).await {
            Ok(()) => {
                failures = 0;
                last_error = None;
            }
            Err(error) => {
                failures = failures.saturating_add(1);
                if failures == 1
                    || failures.is_multiple_of(10)
                    || last_error.as_deref() != Some(error.as_str())
                {
                    warn!(url = %cfg.url, consecutive_failures = failures, %error, "auth revocation sync failed");
                }
                last_error = Some(error);
            }
        }
    }
}

async fn poll_revocations_once_all(
    client: &reqwest::Client,
    cfg: &AuthRevocationConfig,
    auth: &AuthPolicy,
    router: &RuntimeRouter,
    sync_ok: &AtomicBool,
) -> Result<(), String> {
    let since = auth.revocation_version();
    let mut bearers = vec![cfg.bearer_token.clone()];
    for b in auth.revocation_bearers() {
        if !bearers.contains(&b) {
            bearers.push(b);
        }
    }
    let mut result = Err("no revocation bearer configured".to_owned());
    for (idx, bearer) in bearers.iter().enumerate() {
        match client
            .get(&cfg.url)
            .query(&[("since_version", since)])
            .bearer_auth(bearer)
            .send()
            .await
        {
            Ok(r) if r.status() == reqwest::StatusCode::NOT_MODIFIED => {
                auth.mark_revocation_synced();
                result = Ok(());
                break;
            }
            Ok(r) if r.status().is_success() => {
                result = r
                    .json::<anyserve_core::auth::RevocationSnapshot>()
                    .await
                    .map(|snap| auth.apply_revocations(snap))
                    .map_err(|e| format!("decode auth revocation snapshot: {e}"));
                break;
            }
            Ok(r) if r.status() == reqwest::StatusCode::UNAUTHORIZED && idx + 1 < bearers.len() => {
                continue;
            }
            Ok(r) => {
                result = Err(format!("auth revocation endpoint status {}", r.status()));
                break;
            }
            Err(e) => {
                result = Err(format!("poll auth revocation endpoint: {e}"));
                break;
            }
        }
    }
    sync_ok.store(result.is_ok(), Ordering::Relaxed);
    for rt in router.runtimes().iter() {
        rt.disconnect_revoked_and_expired_sessions(auth);
    }
    result
}

pub(crate) async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .context("install SIGTERM handler")?;
        tokio::select! { s = tokio::signal::ctrl_c() => { s.context("listen for SIGINT")?; }, _ = term.recv() => {} }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c()
        .await
        .context("listen for shutdown")?;
    Ok(())
}

async fn run_rebalance_loop(
    url: String,
    schema: String,
    node_endpoint: String,
    router: RuntimeRouter,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let Ok(options) = url.parse::<PgConnectOptions>() else {
        warn!("cannot start shard rebalancer with invalid PostgreSQL URL");
        return;
    };
    let options = options.options([
        ("search_path", format!("\"{schema}\",pg_catalog")),
        ("statement_timeout", "5000".into()),
        ("lock_timeout", "1000".into()),
    ]);
    let Ok(pool) = PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(5))
        .connect_with(options)
        .await
    else {
        warn!("cannot start shard rebalancer PostgreSQL pool");
        return;
    };
    loop {
        tokio::select! {
            r = shutdown.changed() => if r.is_err() || *shutdown.borrow() { break },
            _ = tokio::time::sleep(Duration::from_secs(2)) => {
                if let Err(error) = rebalance_once(&pool, &node_endpoint, &router).await {
                    warn!(%error, "shard rebalance cycle failed");
                }
            }
        }
    }
    pool.close().await;
}

async fn rebalance_once(
    pool: &sqlx::PgPool,
    node_endpoint: &str,
    router: &RuntimeRouter,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO cluster_nodes (node_id, advertise_endpoint, state, last_heartbeat_at)
         VALUES ($1, $1, 'active', clock_timestamp())
         ON CONFLICT (node_id) DO UPDATE SET
             advertise_endpoint = EXCLUDED.advertise_endpoint, state = 'active', last_heartbeat_at = EXCLUDED.last_heartbeat_at",
    )
    .bind(node_endpoint)
    .execute(pool)
    .await?;
    let active_nodes: Vec<String> = sqlx::query_scalar(
        "SELECT node_id FROM cluster_nodes WHERE state = 'active' AND last_heartbeat_at > clock_timestamp() - interval '15 seconds' ORDER BY node_id",
    )
    .fetch_all(pool)
    .await?;
    if active_nodes.len() < 2 {
        return Ok(());
    }
    let shard_count: i32 =
        sqlx::query_scalar("SELECT shard_count FROM cluster_config WHERE id = 1")
            .fetch_one(pool)
            .await?;
    let rows = sqlx::query(
        "SELECT shard_id, COALESCE(advertise_endpoint, holder_id) AS owner,
                (EXTRACT(EPOCH FROM acquired_at) * 1000)::bigint AS acquired_at_ms
         FROM scheduler_lease ORDER BY shard_id",
    )
    .fetch_all(pool)
    .await?;
    let leases = rows
        .into_iter()
        .map(|row| {
            Ok(ShardLeaseOwner {
                shard_id: row.try_get::<i32, _>("shard_id")? as u32,
                owner: row.try_get("owner")?,
                acquired_at_ms: row.try_get::<i64, _>("acquired_at_ms")? as u64,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let Some(move_) = plan_next_move(&RebalanceInput {
        shard_count: shard_count as u32,
        active_nodes,
        leases,
        now_ms: anyserve_core::now_ms(),
        cooldown_ms: 120_000,
    })
    .map_err(|e| anyhow::anyhow!(e))?
    else {
        return Ok(());
    };
    if move_.source != node_endpoint {
        return Ok(());
    }
    let rt = router
        .runtime_for_shard(move_.shard_id)
        .ok_or_else(|| anyhow::anyhow!("missing runtime for shard {}", move_.shard_id))?;
    info!(shard_id = move_.shard_id, source = %move_.source, destination = %move_.destination, "handing off shard");
    rt.handoff_to(&move_.destination).await?;
    Ok(())
}

async fn supervise_shards(
    router: RuntimeRouter,
    base_config: RuntimeConfig,
    shard_count: u32,
    shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut tasks = futures::stream::FuturesUnordered::new();
    for shard_id in 0..shard_count {
        let (router, base_config, mut shutdown) =
            (router.clone(), base_config.clone(), shutdown.clone());
        tasks.push(async move {
            while let Some(rt) = router.runtime_for_shard(shard_id) {
                tokio::select! {
                    _ = rt.wait_for_lease_loss() => {
                        if *shutdown.borrow() { return; }
                        warn!(shard_id, "shard leadership lost; rebuilding shard runtime");
                        rt.shutdown().await;
                        while !*shutdown.borrow() {
                            let mut cfg = base_config.clone();
                            if let Some(pg) = cfg.journal.as_mut().and_then(|j| j.postgres.as_mut()) {
                                pg.shard_id = shard_id;
                            }
                            let handle = tokio::runtime::Handle::current();
                            let started = tokio::task::spawn_blocking(move || handle.block_on(Runtime::start(cfg)))
                                .await
                                .map_err(anyhow::Error::from)
                                .and_then(|r| r);
                            match started {
                                Ok(replacement) => {
                                    if *shutdown.borrow() || router.replace_shard(shard_id, replacement.clone()).is_err() {
                                        replacement.shutdown().await;
                                        return;
                                    }
                                    info!(shard_id, "replacement shard runtime started");
                                    break;
                                }
                                Err(error) => {
                                    warn!(shard_id, %error, "shard runtime restart failed; retrying");
                                    tokio::select! {
                                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                                        r = shutdown.changed() => if r.is_err() || *shutdown.borrow() { return },
                                    }
                                }
                            }
                        }
                    }
                    r = shutdown.changed() => if r.is_err() || *shutdown.borrow() { return },
                }
            }
        });
    }
    while futures::StreamExt::next(&mut tasks).await.is_some() {}
}

async fn set_grpc_health(reporter: &mut tonic_health::server::HealthReporter, serving: bool) {
    use tonic::server::NamedService;
    let status = if serving {
        tonic_health::ServingStatus::Serving
    } else {
        tonic_health::ServingStatus::NotServing
    };
    for svc in [
        "",
        ClientServer::<ClientGrpcService>::NAME,
        WorkerServer::<WorkerGrpcService>::NAME,
    ] {
        reporter.set_service_status(svc, status).await;
    }
}

pub(crate) fn grpc_server_builder() -> Server {
    Server::builder()
        .tcp_nodelay(true)
        .initial_stream_window_size(Some(4 * 1024 * 1024))
        .initial_connection_window_size(Some(32 * 1024 * 1024))
        .http2_keepalive_interval(Some(Duration::from_secs(20)))
        .http2_max_pending_accept_reset_streams(Some(MAX_PENDING_RESET_STREAMS))
}

async fn run_grpc_server(
    listener: tokio::net::TcpListener,
    tls_config: Option<ServerTlsConfig>,
    router: RuntimeRouter,
    auth: AuthPolicy,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let mut builder = grpc_server_builder();
    if let Some(tls) = tls_config {
        builder = builder.tls_config(tls).context("configure grpc tls")?;
    }
    let incoming = TcpIncoming::from_listener(listener, true, None)
        .map_err(|e| anyhow::anyhow!("configure gRPC TCP listener: {e}"))?;
    let client_svc = ClientServer::new(ClientGrpcService::from_router(router.clone()))
        .max_decoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
        .max_encoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE);
    let worker_svc = WorkerGrpcService::server_from_router(router.clone());
    let (mut reporter, health_svc) = tonic_health::server::health_reporter();
    let initial = router.any_ready_leader();
    set_grpc_health(&mut reporter, initial).await;
    let (h_router, mut h_shutdown) = (router.clone(), shutdown.clone());
    let health_watch = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(200));
        let mut last = initial;
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    let serving = h_router.any_ready_leader();
                    if serving != last {
                        set_grpc_health(&mut reporter, serving).await;
                        last = serving;
                    }
                }
                r = h_shutdown.changed() => if r.is_err() || *h_shutdown.borrow() { break },
            }
        }
    });

    builder
        .layer(AuthLayer::new(auth))
        .add_service(health_svc)
        .add_service(client_svc)
        .add_service(worker_svc)
        .serve_with_incoming_shutdown(incoming, async move {
            let _ = shutdown.changed().await;
            health_watch.abort();
        })
        .await
        .context("run grpc server")
}

pub(crate) fn resolve_socket_addr(value: &str) -> Result<SocketAddr> {
    value
        .to_socket_addrs()
        .with_context(|| format!("resolve socket address {value}"))?
        .next()
        .ok_or_else(|| anyhow::anyhow!("no socket addresses resolved for {value}"))
}
