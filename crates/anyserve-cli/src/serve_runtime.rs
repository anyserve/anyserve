use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use anyserve_core::auth::{AuthLayer, AuthPolicy};
use anyserve_core::client_service::ClientGrpcService;
use anyserve_core::router::RuntimeRouter;
use anyserve_core::runtime::Runtime;
use anyserve_core::sharding::{RebalanceInput, ShardLeaseOwner, plan_next_move};
use anyserve_core::worker_service::WorkerGrpcService;
use anyserve_proto::v2::{client_server::ClientServer, worker_server::WorkerServer};
use clap::Args;
use sqlx::Row;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Identity, Server, ServerTlsConfig};
use tracing::{info, warn};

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

fn connectable_socket_addr(addr: SocketAddr) -> SocketAddr {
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

fn percent_encode_uri_component(input: &str) -> String {
    use std::fmt::Write;

    let mut encoded = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(byte));
        } else {
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

fn console_http_base_url(console_addr: SocketAddr, public_endpoint: Option<&str>) -> String {
    if let Some(raw) = public_endpoint {
        let trimmed = raw.trim();
        let without_fragment = trimmed.split('#').next().unwrap_or(trimmed).trim();
        let base = without_fragment.trim_end_matches('/');
        if let Some((scheme, rest)) = base.split_once("://")
            && !rest.is_empty()
        {
            if scheme.eq_ignore_ascii_case("https") || scheme.eq_ignore_ascii_case("wss") {
                return format!("https://{rest}");
            }
            if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("ws") {
                return format!("http://{rest}");
            }
        }
    }
    format!("http://{}", connectable_socket_addr(console_addr))
}

fn resolve_advertised_p2p_relay_url(
    explicit_url: Option<&str>,
    relay_enabled: bool,
    console_addr: Option<SocketAddr>,
    public_endpoint: Option<&str>,
) -> Option<String> {
    if let Some(url) = explicit_url {
        return Some(url.trim_end_matches('/').to_owned());
    }
    if !relay_enabled {
        return None;
    }
    let addr = console_addr?;
    let base = console_http_base_url(addr, public_endpoint);
    Some(format!("{base}/p2p"))
}

fn console_login_url(summary: &StartupSummary<'_>) -> Option<String> {
    let console_addr = summary.console_addr?;
    let auto = summary.auto_tokens?;
    let token = auto.client_token.trim();
    if token.is_empty() {
        return None;
    }
    let base = console_http_base_url(console_addr, summary.public_endpoint);
    Some(format!(
        "{base}/#token={}",
        percent_encode_uri_component(token)
    ))
}

pub(crate) fn format_startup_summary(summary: &StartupSummary<'_>) -> String {
    use std::fmt::Write;

    let scheme = if summary.grpc_tls_enabled {
        "https"
    } else {
        "http"
    };
    let mut out = String::from("AnyServe relay ready\n");
    match summary.grpc_addr {
        Some(addr) => {
            let _ = writeln!(out, "  gRPC:     {scheme}://{addr}");
        }
        None => {
            let _ = writeln!(out, "  gRPC:     disabled");
        }
    }
    match summary.console_addr {
        Some(addr) => {
            let ui = if summary.embedded_console_ui {
                " (embedded UI enabled)"
            } else {
                ""
            };
            let _ = writeln!(out, "  Console:  http://{addr}{ui}");
        }
        None => {
            let _ = writeln!(out, "  Console:  disabled");
        }
    }
    if let Some(public_endpoint) = summary.public_endpoint {
        let _ = writeln!(out, "  Public:   {public_endpoint}");
    }
    if let Some(p2p_relay_url) = summary.p2p_relay_url {
        let _ = writeln!(out, "  P2P relay: {p2p_relay_url}");
    }

    if let Some(auto) = summary.auto_tokens {
        let detail = match (&auto.persisted_path, auto.reused_existing) {
            (Some(path), true) => format!("auto-token loaded from {}", path.display()),
            (Some(path), false) => format!("auto-generated, saved to {}", path.display()),
            (None, _) => "auto-generated, ephemeral".to_string(),
        };
        let _ = writeln!(out, "  Auth:     enabled ({detail})");
        let _ = writeln!(out, "  Client token: {}", auto.client_token);
        let _ = writeln!(out, "  Worker token: {}", auto.worker_token);
    } else {
        let state = if summary.auth_enabled {
            "enabled"
        } else {
            "disabled (anonymous)"
        };
        let _ = writeln!(out, "  Auth:     {state}");
    }
    if let Some(login_url) = console_login_url(summary) {
        let _ = writeln!(out, "  Console login: {login_url}");
    }

    let endpoint = summary
        .public_endpoint
        .map(str::to_owned)
        .or_else(|| {
            summary
                .grpc_addr
                .map(|a| format!("{scheme}://{}", connectable_socket_addr(a)))
        })
        .or_else(|| {
            summary
                .console_addr
                .map(|a| format!("ws://{}", connectable_socket_addr(a)))
        });
    if let Some(endpoint) = endpoint {
        let token = match (summary.auto_tokens, summary.auth_enabled) {
            (Some(auto), _) => auto.client_token.as_str(),
            (None, true) => "<client-or-worker-token>",
            (None, false) => "\"\"",
        };
        let _ = writeln!(
            out,
            "  Quickstart:\n    export ANYSERVE_ENDPOINT={endpoint}\n    export ANYSERVE_TOKEN={token}"
        );
    }

    out.trim_end_matches('\n').to_owned()
}

fn emit_startup_ready(summary: &StartupSummary<'_>, json_logs: bool) {
    if json_logs {
        let grpc_str = summary.grpc_addr.map(|a| a.to_string());
        let console_str = summary.console_addr.map(|a| a.to_string());
        let auto_token_source =
            summary
                .auto_tokens
                .map(|auto| match (&auto.persisted_path, auto.reused_existing) {
                    (Some(_), true) => "reloaded",
                    (Some(_), false) => "persisted",
                    (None, _) => "ephemeral",
                });
        let auto_token_path = summary
            .auto_tokens
            .and_then(|auto| auto.persisted_path.as_ref())
            .map(|p| p.display().to_string());
        info!(
            grpc = grpc_str.as_deref(),
            grpc_tls = summary.grpc_tls_enabled,
            console = console_str.as_deref(),
            embedded_ui = summary.embedded_console_ui,
            public_endpoint = summary.public_endpoint,
            p2p_relay_url = summary.p2p_relay_url,
            auth_enabled = summary.auth_enabled,
            auto_token_source,
            auto_token_path = auto_token_path.as_deref(),
            "anyserve relay ready"
        );
    } else {
        eprintln!("{}", format_startup_summary(summary));
    }
}

pub(crate) fn validate_listeners(config: &ResolvedServeConfig) -> Result<()> {
    if !config.grpc.enabled && config.console.is_none() {
        anyhow::bail!("cannot disable gRPC server when console server is also disabled");
    }
    if config.p2p.relay_enabled {
        #[cfg(not(feature = "direct"))]
        anyhow::bail!(
            "embedded P2P relay requires building anyserve with the 'direct' feature enabled"
        );
        #[cfg(feature = "direct")]
        if config.console.is_none() {
            anyhow::bail!(
                "embedded P2P relay (--p2p-relay / [p2p].relay_enabled) requires the HTTP console listener (--console-listen or [console])"
            );
        }
    }
    Ok(())
}

async fn load_grpc_tls_config(config: &GrpcConfig) -> Result<Option<ServerTlsConfig>> {
    if !config.tls_enabled {
        return Ok(None);
    }
    let cert_file = config
        .cert_file
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("--grpc-cert-file is required when TLS is enabled"))?;
    let key_file = config
        .key_file
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("--grpc-key-file is required when TLS is enabled"))?;
    let identity = Identity::from_pem(
        tokio::fs::read(cert_file)
            .await
            .context("read tls certificate")?,
        tokio::fs::read(key_file)
            .await
            .context("read tls private key")?,
    );
    Ok(Some(ServerTlsConfig::new().identity(identity)))
}

async fn bind_listener(
    addr: Option<SocketAddr>,
    label: &str,
) -> Result<Option<(tokio::net::TcpListener, SocketAddr)>> {
    let Some(addr) = addr else {
        return Ok(None);
    };
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind {label} listener {addr}"))?;
    let bound = listener
        .local_addr()
        .with_context(|| format!("read bound {label} address"))?;
    Ok(Some((listener, bound)))
}

async fn bind_listeners(
    grpc_addr: Option<SocketAddr>,
    console_addr: Option<SocketAddr>,
) -> Result<(
    Option<(tokio::net::TcpListener, SocketAddr)>,
    Option<(tokio::net::TcpListener, SocketAddr)>,
)> {
    Ok((
        bind_listener(grpc_addr, "gRPC").await?,
        bind_listener(console_addr, "console").await?,
    ))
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
        .map(|console| resolve_socket_addr(&console.listen))
        .transpose()?;
    let grpc_tls = if config.grpc.enabled {
        load_grpc_tls_config(&config.grpc).await?
    } else {
        None
    };

    let settings_path =
        sqlite_sibling_path(config.runtime.journal.as_ref(), "runtime-settings.json");

    let mut runtime_config = config.runtime.clone();
    if let Some(pg) = runtime_config
        .journal
        .as_mut()
        .and_then(|j| j.postgres.as_mut())
        && pg.advertise_endpoint.is_none()
    {
        pg.advertise_endpoint = nonempty_trimmed(std::env::var("ANYSERVE_ADVERTISE_ENDPOINT").ok())
            .or_else(|| {
                config
                    .console
                    .as_ref()
                    .and_then(|c| c.public_endpoint.clone())
            })
            .or_else(|| {
                config.console.as_ref().and_then(|c| {
                    let listen = c.listen.trim();
                    (!listen.starts_with("0.0.0.0:")
                        && !listen.starts_with("[::]:")
                        && !listen.ends_with(":0"))
                    .then(|| format!("http://{listen}"))
                })
            });
    }
    let configured_shards = runtime_config
        .journal
        .as_ref()
        .and_then(|journal| journal.postgres.as_ref())
        .map(|postgres| postgres.shard_count)
        .unwrap_or(1);
    let shard_count = requested_shards.unwrap_or(configured_shards);
    anyhow::ensure!(
        (1..=anyserve_core::sharding::MAX_SHARD_COUNT).contains(&shard_count),
        "--shards must be between 1 and {}",
        anyserve_core::sharding::MAX_SHARD_COUNT
    );
    if shard_count > 1
        && runtime_config
            .journal
            .as_ref()
            .and_then(|journal| journal.postgres.as_ref())
            .is_none()
    {
        anyhow::bail!("--shards requires the PostgreSQL journal backend");
    }
    if let Some(postgres) = runtime_config
        .journal
        .as_mut()
        .and_then(|journal| journal.postgres.as_mut())
    {
        if shard_count > 1 && postgres.shard_id != 0 {
            warn!(
                configured_shard_id = postgres.shard_id,
                "ignoring journal.shard_id because this process hosts every configured shard"
            );
        }
        postgres.shard_count = shard_count;
        postgres.shard_id = 0;
    }
    let mut runtimes = Vec::with_capacity(shard_count as usize);
    for shard_id in 0..shard_count {
        let mut shard_config = runtime_config.clone();
        if let Some(postgres) = shard_config
            .journal
            .as_mut()
            .and_then(|journal| journal.postgres.as_mut())
        {
            postgres.shard_count = shard_count;
            postgres.shard_id = shard_id;
        }
        runtimes.push(
            Runtime::start(shard_config)
                .await
                .with_context(|| format!("start execution runtime for shard {shard_id}"))?,
        );
    }
    let router = RuntimeRouter::new(runtimes, shard_count)
        .context("build namespace shard runtime router")?;
    let runtime = router.primary();
    if let Some(ref path) = settings_path {
        match crate::serve_console::settings::SettingsStore::load_file(path) {
            Ok(Some(saved)) => match runtime.update_live_settings(saved) {
                Ok(_) => {
                    info!(path = %path.display(), "loaded persisted runtime settings overrides")
                }
                Err(error) => warn!(
                    path = %path.display(),
                    error = %error,
                    "ignoring invalid persisted runtime settings overrides"
                ),
            },
            Ok(None) => {}
            Err(error) => warn!(
                path = %path.display(),
                error = %error,
                "failed to read persisted runtime settings overrides; using startup config"
            ),
        }
    }
    let auth = Arc::new(config.auth.clone());
    if !auth.is_enabled() {
        warn!(
            "auth is disabled; any client can reach the control plane (set [auth] tokens before exposing it beyond a trusted network)"
        );
    }

    let (grpc_bound, console_bound) = match bind_listeners(grpc_addr, console_addr).await {
        Ok(bound) => bound,
        Err(err) => {
            router.shutdown().await;
            return Err(err);
        }
    };
    let grpc_bound_addr = grpc_bound.as_ref().map(|(_, addr)| *addr);
    let console_bound_addr = console_bound.as_ref().map(|(_, addr)| *addr);

    let tls = config.grpc.tls_enabled;
    let grpc_listen_display = match grpc_bound_addr {
        Some(bound) if config.grpc.port == 0 => format_host_port(&config.grpc.host, bound.port()),
        _ => format_host_port(&config.grpc.host, config.grpc.port),
    };
    let runtime_mode = config.runtime_mode();
    let config_path = config.config_path;
    let console_config = config.console;
    let public_endpoint = config.public_endpoint;
    let auth_revocation = config.auth_revocation;
    let auto_tokens = config.auto_tokens;

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    let has_leased_journal = runtime_config
        .journal
        .as_ref()
        .is_some_and(|j| j.postgres.is_some() || j.cloudflare.is_some());
    let supervisor_task = has_leased_journal.then(|| {
        tokio::spawn(supervise_shards(
            router.clone(),
            runtime_config.clone(),
            shard_count,
            shutdown_tx.subscribe(),
        ))
    });
    let rebalance_task = runtime_config
        .journal
        .as_ref()
        .and_then(|journal| journal.postgres.as_ref())
        .filter(|_| shard_count > 1)
        .and_then(|postgres| {
            let endpoint = postgres.advertise_endpoint.clone()?;
            Some(tokio::spawn(run_rebalance_loop(
                postgres.url.clone(),
                postgres.schema.clone(),
                endpoint,
                router.clone(),
                shutdown_tx.subscribe(),
            )))
        });
    let settings_sync_task = router.primary().supports_cluster_settings().then(|| {
        let settings_sync_router = router.clone();
        let mut settings_sync_shutdown = shutdown_tx.subscribe();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(2));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        for runtime in settings_sync_router.runtimes().iter() {
                            if let Err(error) = runtime.refresh_persisted_live_settings().await {
                                warn!(error = %error, "persisted settings refresh failed");
                            }
                        }
                    }
                    changed = settings_sync_shutdown.changed() => {
                        if changed.is_err() || *settings_sync_shutdown.borrow() {
                            break;
                        }
                    }
                }
            }
        })
    });

    // Run one bounded startup revocation sync before serving traffic to close
    // the restart window when the auth service is reachable.
    let mut revocation_sync_ok: Option<Arc<AtomicBool>> = None;
    if let Some(rev_cfg) = auth_revocation {
        let sync_ok = Arc::new(AtomicBool::new(false));
        revocation_sync_ok = Some(Arc::clone(&sync_ok));
        match build_revocation_http_client() {
            Ok(client) => {
                let (initial_failures, initial_error) = match tokio::time::timeout(
                    REVOCATION_STARTUP_TIMEOUT,
                    poll_revocations_once_all(&client, &rev_cfg, &auth, &router, &sync_ok),
                )
                .await
                {
                    Ok(Ok(())) => (0u32, None),
                    Ok(Err(error)) => {
                        warn!(
                            url = %rev_cfg.url,
                            error = %error,
                            "initial auth revocation sync failed; continuing with background polling"
                        );
                        (1u32, Some(error))
                    }
                    Err(_) => {
                        let msg = "initial auth revocation sync timed out".to_owned();
                        warn!(url = %rev_cfg.url, "{msg}; continuing with background polling");
                        (1u32, Some(msg))
                    }
                };
                tokio::spawn(run_revocation_poller(
                    client,
                    rev_cfg,
                    Arc::clone(&auth),
                    router.clone(),
                    sync_ok,
                    initial_failures,
                    initial_error,
                    shutdown_tx.subscribe(),
                ));
            }
            Err(error) => {
                warn!(%error, "build HTTP client for auth revocation poller");
            }
        }
    }

    let p2p_config = config.p2p;
    let p2p_relay_url = resolve_advertised_p2p_relay_url(
        p2p_config.relay_url.as_deref(),
        p2p_config.relay_enabled,
        console_bound_addr,
        public_endpoint.as_deref(),
    );
    #[cfg(feature = "direct")]
    let p2p_relay = p2p_config.relay_enabled.then(|| {
        crate::p2p_relay::EmbeddedP2pRelay::new(
            Arc::clone(&auth),
            p2p_config.relay_auth_token.clone(),
            p2p_config.max_relay_clients,
        )
    });

    let console_meta = ControlPlaneMetadata {
        grpc_enabled: config.grpc.enabled,
        grpc_listen: grpc_listen_display,
        grpc_tls_enabled: tls,
        public_endpoint: console_config
            .as_ref()
            .and_then(|c| c.public_endpoint.clone()),
        auth_portal_url: console_config
            .as_ref()
            .and_then(|c| c.auth_portal_url.clone()),
        public_demo_namespace: console_config
            .as_ref()
            .and_then(|c| c.public_demo_namespace.clone()),
        p2p_relay_enabled: p2p_config.relay_enabled,
        p2p_relay_url: p2p_relay_url.clone(),
        #[cfg(feature = "direct")]
        p2p_relay,
        revocation_sync_ok,
        settings_path,
    };

    let mut servers = tokio::task::JoinSet::new();
    if let Some((listener, _)) = grpc_bound {
        servers.spawn(run_grpc_server_with_router(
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
            p2p_relay = p2p_config.relay_enabled,
            p2p_relay_url = p2p_relay_url.as_deref(),
            "console api started"
        );
    }

    let summary = StartupSummary {
        grpc_addr: grpc_bound_addr,
        grpc_tls_enabled: tls,
        console_addr: console_bound_addr,
        embedded_console_ui: cfg!(feature = "embed-console"),
        public_endpoint: public_endpoint.as_deref(),
        p2p_relay_url: p2p_relay_url.as_deref(),
        auth_enabled: auth.is_enabled(),
        auto_tokens: auto_tokens.as_ref(),
    };
    emit_startup_ready(&summary, json_logs);

    let failure = tokio::select! {
        signal = shutdown_signal() => { signal?; None }
        ended = servers.join_next() => Some(match ended {
            Some(Ok(Err(error))) => error,
            Some(Err(error)) => error.into(),
            _ => anyhow::anyhow!("a configured server stopped unexpectedly"),
        }),
    };
    // 1. Begin runtime drain FIRST while listeners are still open so /readyz
    //    and gRPC health flip to NOT_SERVING immediately and connected workers
    //    actually receive Drain frames over live streams.
    router.begin_drain();
    let _ = shutdown_tx.send(true);
    // 2. Give active streams a short bounded grace window to deliver Drain
    //    frames and finish fast in-flight RPCs before relinquishing the lease.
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
    // 3. Stop shard supervisors before the final runtime snapshot so a
    // replacement cannot appear after shutdown has begun.
    if let Some(supervisor_task) = supervisor_task {
        let _ = tokio::time::timeout(Duration::from_secs(2), supervisor_task).await;
    }
    if let Some(rebalance_task) = rebalance_task {
        rebalance_task.abort();
    }
    if let Some(settings_sync_task) = settings_sync_task {
        settings_sync_task.abort();
    }
    // 4. Flush pending journal commits and relinquish scheduler_lease cleanly.
    router.shutdown().await;
    if let Some(error) = failure {
        return Err(error);
    }
    Ok(())
}

fn build_revocation_http_client() -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
}

fn next_revocation_delay(base: Duration, consecutive_failures: u32) -> Duration {
    if consecutive_failures == 0 {
        return base;
    }
    let max_delay = REVOCATION_MAX_BACKOFF.max(base);
    let factor = 1u32 << consecutive_failures.min(10);
    base.saturating_mul(factor).min(max_delay)
}

#[allow(clippy::too_many_arguments)]
async fn run_revocation_poller(
    client: reqwest::Client,
    cfg: AuthRevocationConfig,
    auth: Arc<AuthPolicy>,
    router: RuntimeRouter,
    sync_ok: Arc<AtomicBool>,
    mut consecutive_failures: u32,
    mut last_error: Option<String>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        let delay = next_revocation_delay(cfg.poll_interval, consecutive_failures);
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
        }
        if *shutdown.borrow() {
            break;
        }
        match poll_revocations_once_all(&client, &cfg, &auth, &router, &sync_ok).await {
            Ok(()) => {
                consecutive_failures = 0;
                last_error = None;
            }
            Err(error) => {
                consecutive_failures = consecutive_failures.saturating_add(1);
                let changed = last_error.as_deref() != Some(error.as_str());
                if consecutive_failures == 1 || consecutive_failures.is_multiple_of(10) || changed {
                    warn!(
                        url = %cfg.url,
                        consecutive_failures,
                        error = %error,
                        "auth revocation sync failed"
                    );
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
    let since_version = auth.revocation_version();
    let mut bearers = vec![cfg.bearer_token.clone()];
    for candidate in auth.revocation_bearers() {
        if !bearers.iter().any(|existing| existing == &candidate) {
            bearers.push(candidate);
        }
    }

    let mut result = Err("no revocation bearer configured".to_owned());
    for (idx, bearer) in bearers.iter().enumerate() {
        match client
            .get(&cfg.url)
            .query(&[("since_version", since_version)])
            .bearer_auth(bearer)
            .send()
            .await
        {
            Ok(resp) if resp.status() == reqwest::StatusCode::NOT_MODIFIED => {
                auth.mark_revocation_synced();
                result = Ok(());
                break;
            }
            Ok(resp) if resp.status().is_success() => {
                match resp.json::<anyserve_core::auth::RevocationSnapshot>().await {
                    Ok(snapshot) => {
                        auth.apply_revocations(snapshot);
                        result = Ok(());
                    }
                    Err(error) => {
                        result = Err(format!("decode auth revocation snapshot: {error}"));
                    }
                }
                break;
            }
            Ok(resp)
                if resp.status() == reqwest::StatusCode::UNAUTHORIZED
                    && idx + 1 < bearers.len() =>
            {
                continue;
            }
            Ok(resp) => {
                result = Err(format!("auth revocation endpoint status {}", resp.status()));
                break;
            }
            Err(error) => {
                result = Err(format!("poll auth revocation endpoint: {error}"));
                break;
            }
        }
    }

    sync_ok.store(result.is_ok(), Ordering::Relaxed);
    for runtime in router.runtimes().iter() {
        runtime.disconnect_revoked_and_expired_sessions(auth);
    }
    result
}

pub(crate) async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .context("install SIGTERM handler")?;
        tokio::select! { signal = tokio::signal::ctrl_c() => { signal.context("listen for SIGINT")?; }, _ = terminate.recv() => {} }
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
    let options = match url.parse::<PgConnectOptions>() {
        Ok(options) => options.options([
            ("search_path", format!("\"{schema}\",pg_catalog")),
            ("statement_timeout", "5000".to_string()),
            ("lock_timeout", "1000".to_string()),
        ]),
        Err(error) => {
            warn!(%error, "cannot start shard rebalancer with invalid PostgreSQL URL");
            return;
        }
    };
    let pool = match PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(5))
        .connect_with(options)
        .await
    {
        Ok(pool) => pool,
        Err(error) => {
            warn!(%error, "cannot start shard rebalancer PostgreSQL pool");
            return;
        }
    };
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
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
             advertise_endpoint = EXCLUDED.advertise_endpoint,
             state = 'active',
             last_heartbeat_at = EXCLUDED.last_heartbeat_at",
    )
    .bind(node_endpoint)
    .execute(pool)
    .await?;
    let active_nodes: Vec<String> = sqlx::query_scalar(
        "SELECT node_id FROM cluster_nodes
         WHERE state = 'active' AND last_heartbeat_at > clock_timestamp() - interval '15 seconds'
         ORDER BY node_id",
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
    .map_err(|error| anyhow::anyhow!(error))?
    else {
        return Ok(());
    };
    if move_.source != node_endpoint {
        return Ok(());
    }
    let runtime = router
        .runtime_for_shard(move_.shard_id)
        .ok_or_else(|| anyhow::anyhow!("missing runtime for shard {}", move_.shard_id))?;
    info!(
        shard_id = move_.shard_id,
        source = %move_.source,
        destination = %move_.destination,
        "handing off shard according to bounded-load planner"
    );
    runtime.handoff_to(&move_.destination).await?;
    Ok(())
}

async fn supervise_shard(
    router: RuntimeRouter,
    base_config: anyserve_core::runtime::api::RuntimeConfig,
    shard_id: u32,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        let Some(runtime) = router.runtime_for_shard(shard_id) else {
            return;
        };
        tokio::select! {
            _ = runtime.wait_for_lease_loss() => {
                if *shutdown.borrow() {
                    return;
                }
                warn!(shard_id, "shard leadership lost; rebuilding only this shard runtime");
                runtime.shutdown().await;
                loop {
                    if *shutdown.borrow() {
                        return;
                    }
                    let mut config = base_config.clone();
                    if let Some(postgres) = config
                        .journal
                        .as_mut()
                        .and_then(|journal| journal.postgres.as_mut())
                    {
                        postgres.shard_id = shard_id;
                    }
                    // `Runtime::start`'s sqlx future hits rustc's HRTB `Send` check under `tokio::spawn`;
                    // run only the rare restart via `spawn_blocking` so idle supervision uses zero OS threads.
                    let handle = tokio::runtime::Handle::current();
                    let started = tokio::task::spawn_blocking(move || {
                        handle.block_on(Runtime::start(config))
                    })
                    .await
                    .map_err(anyhow::Error::from)
                    .and_then(|res| res);
                    match started {
                        Ok(replacement) => {
                            if *shutdown.borrow() {
                                replacement.shutdown().await;
                                return;
                            }
                            if let Err(error) = router.replace_shard(shard_id, replacement.clone()) {
                                warn!(shard_id, %error, "failed to install replacement shard runtime");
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
                                changed = shutdown.changed() => {
                                    if changed.is_err() || *shutdown.borrow() {
                                        return;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
        }
    }
}

async fn supervise_shards(
    router: RuntimeRouter,
    base_config: anyserve_core::runtime::api::RuntimeConfig,
    shard_count: u32,
    shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut supervisors = futures::stream::FuturesUnordered::new();
    for shard_id in 0..shard_count {
        supervisors.push(supervise_shard(
            router.clone(),
            base_config.clone(),
            shard_id,
            shutdown.clone(),
        ));
    }
    while futures::StreamExt::next(&mut supervisors).await.is_some() {}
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
        // A draining worker cancels its attempt streams at once; the
        // default rapid-reset guard (20) would drop the whole connection.
        .http2_max_pending_accept_reset_streams(Some(MAX_PENDING_RESET_STREAMS))
}

async fn run_grpc_server_with_router(
    listener: tokio::net::TcpListener,
    tls_config: Option<ServerTlsConfig>,
    router: RuntimeRouter,
    auth: AuthPolicy,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let mut builder = grpc_server_builder();
    if let Some(tls_cfg) = tls_config {
        builder = builder.tls_config(tls_cfg).context("configure grpc tls")?;
    }
    let incoming = TcpIncoming::from_listener(listener, true, None)
        .map_err(|error| anyhow::anyhow!("configure gRPC TCP listener: {error}"))?;

    let client_service = ClientServer::new(ClientGrpcService::from_router(router.clone()))
        .max_decoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
        .max_encoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE);
    let worker_service = WorkerGrpcService::server_from_router(router.clone());
    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    let initial_serving = router.any_ready_leader();
    set_grpc_health(&mut health_reporter, initial_serving).await;
    let health_router = router.clone();
    let mut health_shutdown = shutdown.clone();
    let health_watch = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(200));
        let mut last_serving = Some(initial_serving);
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    let serving = health_router.any_ready_leader();
                    if last_serving != Some(serving) {
                        set_grpc_health(&mut health_reporter, serving).await;
                        last_serving = Some(serving);
                    }
                }
                changed = health_shutdown.changed() => {
                    if changed.is_err() || *health_shutdown.borrow() {
                        break;
                    }
                }
            }
        }
    });

    builder
        .layer(AuthLayer::new(auth))
        .add_service(health_service)
        .add_service(client_service)
        .add_service(worker_service)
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
