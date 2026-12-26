//! CLI subcommands under `anyserve p2p`:
//! - `anyserve p2p keygen` — generate (or inspect) a persistent Ed25519 peer key (0600)
//! - `anyserve p2p id` — print the public EndpointId for an existing key file
//! - `anyserve p2p relay` — run a standalone authenticated `iroh-relay` server
//! - `anyserve p2p ping` — probe QUIC reachability, path (`direct` / `relay`), and RTT to a peer

use std::net::SocketAddr;
use std::path::PathBuf;
#[cfg(feature = "direct")]
use std::time::Duration;

#[cfg(feature = "direct")]
use anyhow::Context as _;
use anyhow::{Result, bail};
use clap::{Args, Subcommand};
#[cfg(feature = "direct")]
use serde_json::json;

#[cfg(feature = "direct")]
use crate::{arg_or_env, process_env};

#[cfg(feature = "direct")]
const DEFAULT_P2P_KEY_PATH: &str = ".anyserve/p2p.key";
#[cfg(feature = "direct")]
const P2P_RELAY_AUTH_TOKEN_ENV: &str = "ANYSERVE_P2P_RELAY_AUTH_TOKEN";

#[derive(Subcommand, Debug)]
pub(crate) enum P2pCommands {
    /// Generate a persistent Ed25519 iroh peer key (0600 permissions) and print its EndpointId.
    Keygen(P2pKeygenArgs),
    /// Print the public EndpointId for an existing Ed25519 iroh peer key file.
    Id(P2pIdArgs),
    /// Run a standalone authenticated iroh-relay server for NAT traversal.
    Relay(P2pRelayArgs),
    /// Probe QUIC reachability, transport path (direct/relay), and RTT to a remote peer.
    Ping(P2pPingArgs),
}

#[derive(Args, Debug)]
pub(crate) struct P2pKeygenArgs {
    /// Output path for the 32-byte Ed25519 secret key (default: .anyserve/p2p.key).
    #[arg(short = 'o', long = "output", value_name = "PATH")]
    output: Option<PathBuf>,
    /// Overwrite an existing secret key file.
    #[arg(long)]
    force: bool,
    /// Emit machine-readable JSON output.
    #[arg(long)]
    json: bool,
}

#[derive(Args, Debug)]
pub(crate) struct P2pIdArgs {
    /// Secret key path (defaults to ANYSERVE_DIRECT_SECRET_KEY_PATH or .anyserve/p2p.key).
    #[arg(long = "secret-key", value_name = "PATH")]
    secret_key: Option<PathBuf>,
    /// Emit machine-readable JSON output.
    #[arg(long)]
    json: bool,
}

#[derive(Args, Debug)]
pub(crate) struct P2pRelayArgs {
    /// HTTP listen address for the relay WebSocket endpoint (default: 127.0.0.1:3340).
    #[arg(long, default_value = "127.0.0.1:3340")]
    listen: SocketAddr,
    /// Optional bearer token required by connecting peers (defaults to ANYSERVE_P2P_RELAY_AUTH_TOKEN).
    #[arg(long = "auth-token", value_name = "TOKEN")]
    auth_token: Option<String>,
    /// Maximum concurrent connected relay clients.
    #[arg(long = "max-clients", default_value_t = 4096)]
    max_clients: usize,
}

#[derive(Args, Debug)]
pub(crate) struct P2pPingArgs {
    /// Remote peer EndpointId (hex/z32 iroh public key).
    endpoint_id: String,
    /// Optional direct IP:port address hint for the remote peer (repeatable).
    #[arg(long = "addr", value_name = "IP:PORT")]
    addrs: Vec<SocketAddr>,
    /// Custom iroh relay URL (defaults to ANYSERVE_DIRECT_RELAY_URL).
    #[arg(long = "relay-url", value_name = "URL")]
    relay_url: Option<String>,
    /// Optional bearer token for the custom relay (defaults to ANYSERVE_DIRECT_RELAY_TOKEN or ANYSERVE_TOKEN).
    #[arg(long = "relay-token", value_name = "TOKEN")]
    relay_token: Option<String>,
    /// Optional persistent secret key path for the local probe endpoint.
    #[arg(long = "secret-key", value_name = "PATH")]
    secret_key: Option<PathBuf>,
    /// Disable relays and test direct UDP/QUIC connectivity only.
    #[arg(long = "no-relay")]
    no_relay: bool,
    /// Timeout in seconds (default: 10).
    #[arg(long = "timeout-secs", default_value_t = 10)]
    timeout_secs: u64,
    /// Emit machine-readable JSON output.
    #[arg(long)]
    json: bool,
}

pub(crate) async fn run_p2p_command(command: P2pCommands) -> Result<()> {
    #[cfg(not(feature = "direct"))]
    {
        let _ = command;
        bail!(
            "`anyserve p2p` commands require building anyserve with the 'direct' feature enabled"
        );
    }
    #[cfg(feature = "direct")]
    match command {
        P2pCommands::Keygen(args) => run_keygen(args),
        P2pCommands::Id(args) => run_id(args),
        P2pCommands::Relay(args) => run_relay(args).await,
        P2pCommands::Ping(args) => run_ping(args).await,
    }
}

#[cfg(feature = "direct")]
fn resolve_key_path(explicit: Option<PathBuf>) -> PathBuf {
    explicit
        .or_else(|| {
            std::env::var(anyserve_client::direct::DIRECT_SECRET_KEY_PATH_ENV)
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
        })
        .unwrap_or_else(|| PathBuf::from(DEFAULT_P2P_KEY_PATH))
}

#[cfg(feature = "direct")]
fn run_keygen(args: P2pKeygenArgs) -> Result<()> {
    let path = resolve_key_path(args.output);
    let existed = path.exists();
    if existed && args.force {
        std::fs::remove_file(&path)
            .with_context(|| format!("remove existing key {}", path.display()))?;
    }
    let endpoint_id = anyserve_client::direct::generate_or_load_endpoint_id(&path)
        .with_context(|| format!("generate or load P2P key at {}", path.display()))?;
    let created = !existed || args.force;
    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "endpoint_id": endpoint_id.to_string(),
                "secret_key_path": path.display().to_string(),
                "created": created,
            }))?
        );
    } else {
        println!("{endpoint_id}");
        eprintln!(
            "{} key at {} (0600)",
            if created {
                "Generated"
            } else {
                "Loaded existing"
            },
            path.display()
        );
    }
    Ok(())
}

#[cfg(feature = "direct")]
fn run_id(args: P2pIdArgs) -> Result<()> {
    let path = resolve_key_path(args.secret_key);
    let endpoint_id = anyserve_client::direct::load_endpoint_id(&path)
        .with_context(|| format!("load P2P key from {}", path.display()))?;
    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "endpoint_id": endpoint_id.to_string(),
                "secret_key_path": path.display().to_string(),
            }))?
        );
    } else {
        println!("{endpoint_id}");
    }
    Ok(())
}

#[cfg(feature = "direct")]
async fn run_relay(args: P2pRelayArgs) -> Result<()> {
    if args.max_clients == 0 {
        bail!("--max-clients must be positive");
    }
    let auth_token = arg_or_env(args.auth_token, P2P_RELAY_AUTH_TOKEN_ENV, process_env);
    let max_clients = args
        .max_clients
        .max(1)
        .min(crate::p2p_relay::DEFAULT_MAX_RELAY_CLIENTS.max(args.max_clients));
    crate::p2p_relay::run_standalone_relay(args.listen, auth_token, max_clients).await
}

#[cfg(feature = "direct")]
async fn run_ping(args: P2pPingArgs) -> Result<()> {
    use anyserve_client::direct::{
        DIRECT_RELAY_TOKEN_ENV, DIRECT_RELAY_URL_ENV, DirectCancel, DirectConfig, DirectEndpoint,
        EndpointAddr, EndpointId, RelayUrl, TransportAddr,
    };

    if args.timeout_secs == 0 {
        bail!("--timeout-secs must be positive");
    }
    let peer_id: EndpointId = args
        .endpoint_id
        .trim()
        .parse()
        .with_context(|| format!("invalid peer EndpointId '{}'", args.endpoint_id))?;

    let relay_url = arg_or_env(args.relay_url, DIRECT_RELAY_URL_ENV, process_env);
    let relay_token = arg_or_env(args.relay_token, DIRECT_RELAY_TOKEN_ENV, process_env);

    let mut cfg = DirectConfig::default();
    if let Some(ref url) = relay_url {
        cfg.relay_url = Some(url.clone());
    }
    if let Some(ref tok) = relay_token {
        cfg.relay_auth_token = Some(tok.clone());
    } else if cfg.relay_url.is_some()
        && !args.no_relay
        && cfg.relay_auth_token.is_none()
        && let Some(tok) = process_env(anyserve_client::TOKEN_ENV)
    {
        cfg.relay_auth_token = Some(tok);
    }
    if let Some(key_path) = args.secret_key {
        cfg.secret_key_path = Some(key_path);
    }
    if args.no_relay {
        cfg.disable_relays = true;
    }

    let mut target_addrs: Vec<TransportAddr> =
        args.addrs.into_iter().map(TransportAddr::Ip).collect();
    if !cfg.disable_relays
        && let Some(ref raw_relay) = cfg.relay_url
    {
        for raw in raw_relay
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let parsed: RelayUrl = raw
                .parse()
                .with_context(|| format!("invalid relay URL '{raw}'"))?;
            target_addrs.push(TransportAddr::Relay(parsed));
        }
    }
    let target = EndpointAddr::from_parts(peer_id, target_addrs);

    let endpoint = DirectEndpoint::bind(cfg)
        .await
        .context("bind local iroh P2P endpoint")?;
    let local_id = endpoint.id();
    let cancel = DirectCancel::new();
    let timeout = Duration::from_secs(args.timeout_secs);
    let result = tokio::time::timeout(timeout, endpoint.ping_peer(target, &cancel)).await;
    endpoint.close().await;

    let report = match result {
        Ok(Ok(report)) => report,
        Ok(Err(err)) => bail!("P2P ping failed: {err}"),
        Err(_) => bail!("P2P ping timed out after {}s", args.timeout_secs),
    };

    let rtt_ms = report.rtt.as_secs_f64() * 1000.0;
    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "ok": true,
                "local_endpoint_id": local_id.to_string(),
                "peer_endpoint_id": report.peer_id.to_string(),
                "path": report.path.as_str(),
                "rtt_ms": rtt_ms,
            }))?
        );
    } else {
        println!(
            "pong from {} via {} in {:.2}ms (local {})",
            report.peer_id,
            report.path.as_str(),
            rtt_ms,
            local_id.fmt_short()
        );
    }
    Ok(())
}

#[cfg(all(test, feature = "direct"))]
mod tests {
    use super::*;
    use anyserve_client::direct::{DirectConfig, DirectEndpoint};

    #[tokio::test]
    async fn p2p_keygen_id_and_ping_roundtrip() {
        let dir = crate::test_support::temporary_path("p2p-cli");
        std::fs::create_dir_all(&dir).unwrap();
        let key_path = dir.join("node.key");

        // 1. keygen creates a key and id loads the same EndpointId.
        run_keygen(P2pKeygenArgs {
            output: Some(key_path.clone()),
            force: false,
            json: true,
        })
        .unwrap();
        let expected_id = anyserve_client::direct::load_endpoint_id(&key_path).unwrap();
        run_id(P2pIdArgs {
            secret_key: Some(key_path.clone()),
            json: true,
        })
        .unwrap();

        // 2. Bind a local peer with that key and ping it via run_ping!
        let peer = DirectEndpoint::bind(DirectConfig {
            disable_relays: true,
            bind_addr: Some(SocketAddr::from(([127, 0, 0, 1], 0))),
            secret_key_path: Some(key_path.clone()),
            ..DirectConfig::default()
        })
        .await
        .unwrap();
        assert_eq!(peer.id(), expected_id);
        let peer_addrs: Vec<SocketAddr> = peer.addr().ip_addrs().copied().collect();
        assert!(!peer_addrs.is_empty());

        run_ping(P2pPingArgs {
            endpoint_id: peer.id().to_string(),
            addrs: peer_addrs,
            relay_url: None,
            relay_token: None,
            secret_key: None,
            no_relay: true,
            timeout_secs: 5,
            json: true,
        })
        .await
        .unwrap();

        // 3. --force regenerates a distinct key.
        run_keygen(P2pKeygenArgs {
            output: Some(key_path.clone()),
            force: true,
            json: false,
        })
        .unwrap();
        let new_id = anyserve_client::direct::load_endpoint_id(&key_path).unwrap();
        assert_ne!(new_id, expected_id);

        peer.close().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
