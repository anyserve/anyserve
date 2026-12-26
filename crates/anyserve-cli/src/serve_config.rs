mod file;
#[cfg(test)]
mod tests;

use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use anyserve_core::auth::AuthPolicy;
use anyserve_core::runtime::api::{InterfacePolicy, JournalConfig, PoolTier, RuntimeConfig};
use clap::Args;
use serde::{Deserialize, Serialize};

use file::AnyserveConfigFile;
pub(crate) use file::nonempty_trimmed;

pub(crate) fn duration_ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PoolTierDto {
    pub(crate) pool: String,
    #[serde(default)]
    pub(crate) spillover_after_ms: u64,
    #[serde(default)]
    pub(crate) reconnect_grace_ms: Option<u64>,
}

impl From<&PoolTier> for PoolTierDto {
    fn from(tier: &PoolTier) -> Self {
        Self {
            pool: tier.pool.clone(),
            spillover_after_ms: duration_ms(tier.spillover_after),
            reconnect_grace_ms: tier.reconnect_grace.map(duration_ms),
        }
    }
}

impl From<PoolTierDto> for PoolTier {
    fn from(tier: PoolTierDto) -> Self {
        Self {
            pool: tier.pool,
            spillover_after: Duration::from_millis(tier.spillover_after_ms),
            reconnect_grace: tier.reconnect_grace_ms.map(Duration::from_millis),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct InterfacePolicyDto {
    #[serde(default)]
    pub(crate) max_queue: Option<usize>,
    #[serde(default)]
    pub(crate) queue_timeout_ms: Option<u64>,
    #[serde(default)]
    pub(crate) max_in_flight_per_key: Option<usize>,
    #[serde(default)]
    pub(crate) pool_tiers: Vec<PoolTierDto>,
}

impl From<&InterfacePolicy> for InterfacePolicyDto {
    fn from(policy: &InterfacePolicy) -> Self {
        Self {
            max_queue: policy.max_queue,
            queue_timeout_ms: policy.queue_timeout.map(duration_ms),
            max_in_flight_per_key: policy.max_in_flight_per_key,
            pool_tiers: policy.pool_tiers.iter().map(PoolTierDto::from).collect(),
        }
    }
}

impl From<InterfacePolicyDto> for InterfacePolicy {
    fn from(policy: InterfacePolicyDto) -> Self {
        Self {
            max_queue: policy.max_queue,
            queue_timeout: policy.queue_timeout_ms.map(Duration::from_millis),
            max_in_flight_per_key: policy.max_in_flight_per_key,
            pool_tiers: policy.pool_tiers.into_iter().map(PoolTier::from).collect(),
        }
    }
}

const DEFAULT_CONSOLE_LISTEN: &str = "127.0.0.1:3001";
pub(crate) const DEFAULT_P2P_MAX_RELAY_CLIENTS: usize = 4096;
const DEFAULT_REVOCATION_POLL_MS: u64 = 2_000;
const MIN_REVOCATION_POLL_MS: u64 = 250;
const AUTO_TOKEN_FILE_NAME: &str = "tokens.env";
const CLIENT_TOKEN_PREFIX: &str = "as_c_";
const WORKER_TOKEN_PREFIX: &str = "as_w_";

#[derive(Clone, Eq, PartialEq)]
pub struct P2pConfig {
    pub relay_enabled: bool,
    pub relay_url: Option<String>,
    pub relay_auth_token: Option<String>,
    pub max_relay_clients: usize,
}

impl Default for P2pConfig {
    fn default() -> Self {
        Self {
            relay_enabled: false,
            relay_url: None,
            relay_auth_token: None,
            max_relay_clients: DEFAULT_P2P_MAX_RELAY_CLIENTS,
        }
    }
}

impl std::fmt::Debug for P2pConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("P2pConfig")
            .field("relay_enabled", &self.relay_enabled)
            .field("relay_url", &self.relay_url)
            .field(
                "relay_auth_token",
                &self.relay_auth_token.as_ref().map(|_| "[redacted]"),
            )
            .field("max_relay_clients", &self.max_relay_clients)
            .finish()
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct AuthRevocationConfig {
    pub url: String,
    pub bearer_token: String,
    pub poll_interval: Duration,
}

impl std::fmt::Debug for AuthRevocationConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthRevocationConfig")
            .field("url", &self.url)
            .field("bearer_token", &"[redacted]")
            .field("poll_interval", &self.poll_interval)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct GrpcConfig {
    pub enabled: bool,
    pub host: String,
    pub port: u16,
    pub tls_enabled: bool,
    pub cert_file: Option<String>,
    pub key_file: Option<String>,
}

impl Default for GrpcConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            host: "127.0.0.1".to_string(),
            port: 50_052,
            tls_enabled: false,
            cert_file: None,
            key_file: None,
        }
    }
}

#[derive(Args, Clone, Default, Eq, PartialEq)]
pub struct ServeOverrides {
    #[arg(long = "config", value_name = "PATH")]
    pub config: Option<PathBuf>,
    #[arg(long = "grpc-host")]
    pub grpc_host: Option<String>,
    #[arg(long = "grpc-port")]
    pub grpc_port: Option<u16>,
    #[arg(
        long = "grpc-tls-enabled",
        num_args = 0..=1,
        default_missing_value = "true"
    )]
    pub grpc_tls_enabled: Option<bool>,
    #[arg(long = "grpc-cert-file")]
    pub grpc_cert_file: Option<String>,
    #[arg(long = "grpc-key-file")]
    pub grpc_key_file: Option<String>,
    /// Disable the gRPC listener (requires --console-listen or [console] in config).
    #[arg(long = "no-grpc")]
    pub no_grpc: bool,
    /// Disable durable jobs and keep the runtime entirely in memory.
    #[arg(long, conflicts_with = "journal_path")]
    pub ephemeral: bool,
    /// SQLite recovery journal (default: .anyserve/journal.sqlite).
    #[arg(long = "journal", value_name = "PATH")]
    pub journal_path: Option<PathBuf>,
    /// Maximum SQLite journal size in bytes (ANYSERVE_JOURNAL_MAX_BYTES / [journal].max_bytes).
    #[arg(long = "journal-max-bytes", value_name = "BYTES")]
    pub journal_max_bytes: Option<u64>,
    /// Approximate process memory limit in MiB used to scale byte budgets automatically.
    #[arg(long = "memory-limit", value_name = "MB")]
    pub memory_limit_mb: Option<u64>,
    /// Enable and bind the HTTP console / management API listener (e.g. 127.0.0.1:3001).
    #[arg(long = "console-listen", value_name = "ADDR")]
    pub console_listen: Option<String>,
    /// Public endpoint URL advertised to clients and workers (overrides [console].public_endpoint and ANYSERVE_PUBLIC_ENDPOINT).
    #[arg(long = "public-endpoint", value_name = "URL")]
    pub public_endpoint: Option<String>,
    /// Enable the embedded authenticated iroh P2P relay under /p2p/ on the HTTP console listener.
    #[arg(long = "p2p-relay")]
    pub p2p_relay: bool,
    /// Advertised iroh P2P relay URL (e.g. https://relay.example.com/p2p; overrides [p2p].relay_url and ANYSERVE_P2P_RELAY_URL).
    #[arg(long = "p2p-relay-url", value_name = "URL")]
    pub p2p_relay_url: Option<String>,
    /// Static client bearer token (repeatable; comma-separated values are split).
    #[arg(long = "client-token", value_name = "TOKEN")]
    pub client_tokens: Vec<String>,
    /// Static worker bearer token (repeatable; comma-separated values are split).
    #[arg(long = "worker-token", value_name = "TOKEN")]
    pub worker_tokens: Vec<String>,
    /// Generate (or reload from <journal_dir>/tokens.env) random client and worker tokens when no auth is configured.
    #[arg(long = "auto-token")]
    pub auto_token: bool,
}

impl std::fmt::Debug for ServeOverrides {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServeOverrides")
            .field("config", &self.config)
            .field("grpc_host", &self.grpc_host)
            .field("grpc_port", &self.grpc_port)
            .field("grpc_tls_enabled", &self.grpc_tls_enabled)
            .field("grpc_cert_file", &self.grpc_cert_file)
            .field("grpc_key_file", &self.grpc_key_file)
            .field("no_grpc", &self.no_grpc)
            .field("ephemeral", &self.ephemeral)
            .field("journal_path", &self.journal_path)
            .field("journal_max_bytes", &self.journal_max_bytes)
            .field("memory_limit_mb", &self.memory_limit_mb)
            .field("console_listen", &self.console_listen)
            .field("public_endpoint", &self.public_endpoint)
            .field("p2p_relay", &self.p2p_relay)
            .field("p2p_relay_url", &self.p2p_relay_url)
            .field("client_token_args", &self.client_tokens.len())
            .field("worker_token_args", &self.worker_tokens.len())
            .field("auto_token", &self.auto_token)
            .finish()
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct AutoTokens {
    pub client_token: String,
    pub worker_token: String,
    pub persisted_path: Option<PathBuf>,
    pub reused_existing: bool,
}

impl std::fmt::Debug for AutoTokens {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AutoTokens")
            .field("client_token", &"[redacted]")
            .field("worker_token", &"[redacted]")
            .field("persisted_path", &self.persisted_path)
            .field("reused_existing", &self.reused_existing)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct ResolvedServeConfig {
    pub config_path: Option<PathBuf>,
    pub grpc: GrpcConfig,
    pub runtime: RuntimeConfig,
    pub console: Option<ServeConsoleConfig>,
    pub public_endpoint: Option<String>,
    pub auth: AuthPolicy,
    pub auth_revocation: Option<AuthRevocationConfig>,
    pub auto_tokens: Option<AutoTokens>,
    pub p2p: P2pConfig,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeMode {
    Memory,
    MemoryPlusSqlite,
    MemoryPlusPostgres,
    MemoryPlusCloudflare,
}
impl RuntimeMode {
    pub fn code(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::MemoryPlusSqlite => "memory_plus_sqlite",
            Self::MemoryPlusPostgres => "memory_plus_postgres",
            Self::MemoryPlusCloudflare => "memory_plus_cloudflare",
        }
    }
    pub fn label(self) -> &'static str {
        match self {
            Self::Memory => "Memory",
            Self::MemoryPlusSqlite => "Memory + SQLite journal",
            Self::MemoryPlusPostgres => "Memory + PostgreSQL journal",
            Self::MemoryPlusCloudflare => "Memory + Cloudflare journal",
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ServeConsoleConfig {
    pub listen: String,
    pub allowed_origins: Vec<String>,
    pub public_endpoint: Option<String>,
    pub auth_portal_url: Option<String>,
    pub public_demo_namespace: Option<String>,
}

impl ResolvedServeConfig {
    pub fn load(overrides: ServeOverrides) -> Result<Self> {
        Self::load_with_env(overrides, |name| std::env::var(name).ok())
    }

    pub(crate) fn load_with_env(
        overrides: ServeOverrides,
        mut env: impl FnMut(&str) -> Option<String>,
    ) -> Result<Self> {
        let file_path = overrides.config;
        let file_config = if let Some(path) = file_path.as_ref() {
            AnyserveConfigFile::load(path)?
        } else {
            AnyserveConfigFile::default()
        };

        let server = file_config.server.unwrap_or_default();
        let tls = server.tls.unwrap_or_default();
        let defaults = GrpcConfig::default();
        let memory_limit_mb = resolve_positive_u64_override(
            "--memory-limit",
            overrides.memory_limit_mb,
            file::MEMORY_LIMIT_MB_ENV,
            &mut env,
        )?;
        let journal_max_bytes = resolve_positive_u64_override(
            "--journal-max-bytes",
            overrides.journal_max_bytes,
            file::JOURNAL_MAX_BYTES_ENV,
            &mut env,
        )?;
        let mut runtime = file_config
            .runtime
            .unwrap_or_default()
            .resolve_with_memory_limit(memory_limit_mb)?;
        runtime.journal = if overrides.ephemeral {
            None
        } else {
            let mut journal = file_config
                .journal
                .unwrap_or_default()
                .resolve_with_env(overrides.journal_path, &mut env)?;
            if let (Some(limit), Some(cfg)) = (journal_max_bytes, journal.as_mut()) {
                file::validate_journal_max_bytes(limit)?;
                cfg.max_bytes = Some(limit);
            }
            journal
        };
        let (mut auth, auth_revocation) = file_config.auth.unwrap_or_default().resolve_with_env(
            &overrides.client_tokens,
            &overrides.worker_tokens,
            &mut env,
        )?;

        let cli_public_endpoint = file::nonempty_trimmed(overrides.public_endpoint);
        let mut console = file_config
            .console
            .map(|config| config.resolve_with_env(&mut env))
            .transpose()?
            .flatten();
        if let Some(listen) = file::nonempty_trimmed(overrides.console_listen) {
            match console.as_mut() {
                Some(cfg) => cfg.listen = listen,
                None => {
                    console = file::ServeConsoleConfigFile::with_listen(listen)
                        .resolve_with_env(&mut env)?;
                }
            }
        }
        if let Some(ep) = cli_public_endpoint.as_ref()
            && let Some(cfg) = console.as_mut()
        {
            cfg.public_endpoint = Some(ep.clone());
        }
        let public_endpoint = cli_public_endpoint.or_else(|| match &console {
            Some(cfg) => cfg.public_endpoint.clone(),
            None => file::nonempty_trimmed(env(file::PUBLIC_ENDPOINT_ENV)),
        });

        let grpc = GrpcConfig {
            enabled: if overrides.no_grpc {
                false
            } else {
                server.grpc_enabled.unwrap_or(defaults.enabled)
            },
            host: overrides
                .grpc_host
                .or(server.grpc_host)
                .unwrap_or(defaults.host),
            port: overrides
                .grpc_port
                .or(server.grpc_port)
                .unwrap_or(defaults.port),
            tls_enabled: overrides
                .grpc_tls_enabled
                .or(tls.enabled)
                .unwrap_or(defaults.tls_enabled),
            cert_file: overrides.grpc_cert_file.or(tls.cert_file),
            key_file: overrides.grpc_key_file.or(tls.key_file),
        };

        let auto_tokens =
            if overrides.auto_token && !auth.is_enabled() && (grpc.enabled || console.is_some()) {
                let (resolved_auto, client_tokens, worker_tokens) =
                    resolve_or_generate_auto_tokens(runtime.journal.as_ref())?;
                auth = AuthPolicy::new(client_tokens, worker_tokens);
                Some(resolved_auto)
            } else {
                None
            };

        let p2p = file_config.p2p.unwrap_or_default().resolve_with_env(
            overrides.p2p_relay,
            overrides.p2p_relay_url,
            &mut env,
        )?;

        Ok(Self {
            config_path: file_path,
            grpc,
            runtime,
            console,
            public_endpoint,
            auth,
            auth_revocation,
            auto_tokens,
            p2p,
        })
    }

    pub fn runtime_mode(&self) -> RuntimeMode {
        match self.runtime.journal.as_ref() {
            Some(j) if j.cloudflare.is_some() => RuntimeMode::MemoryPlusCloudflare,
            Some(j) if j.postgres.is_some() => RuntimeMode::MemoryPlusPostgres,
            Some(_) => RuntimeMode::MemoryPlusSqlite,
            None => RuntimeMode::Memory,
        }
    }
}

fn resolve_positive_u64_override(
    cli_flag: &str,
    cli_value: Option<u64>,
    env_name: &str,
    env: &mut impl FnMut(&str) -> Option<String>,
) -> Result<Option<u64>> {
    match cli_value {
        Some(0) => anyhow::bail!("{cli_flag} must be positive"),
        Some(v) => Ok(Some(v)),
        None => {
            let parsed = file::nonempty_trimmed(env(env_name))
                .map(|raw| {
                    raw.parse::<u64>()
                        .with_context(|| format!("invalid integer in {env_name}: '{raw}'"))
                })
                .transpose()?;
            if parsed == Some(0) {
                anyhow::bail!("{env_name} must be positive");
            }
            Ok(parsed)
        }
    }
}

pub(crate) fn sqlite_sibling_path(
    journal: Option<&JournalConfig>,
    filename: &str,
) -> Option<PathBuf> {
    let journal = journal.filter(|j| j.postgres.is_none() && j.cloudflare.is_none())?;
    Some(
        match journal.path.parent().filter(|d| !d.as_os_str().is_empty()) {
            Some(dir) => dir.join(filename),
            None => PathBuf::from(filename),
        },
    )
}

fn resolve_or_generate_auto_tokens(
    journal: Option<&JournalConfig>,
) -> Result<(AutoTokens, Vec<String>, Vec<String>)> {
    let persisted_path = sqlite_sibling_path(journal, AUTO_TOKEN_FILE_NAME);
    if let Some(path) = &persisted_path
        && let Some((clients, workers)) = read_auto_tokens_file(path)?
    {
        return Ok((
            AutoTokens {
                client_token: clients[0].clone(),
                worker_token: workers[0].clone(),
                persisted_path: Some(path.clone()),
                reused_existing: true,
            },
            clients,
            workers,
        ));
    }

    let client_token = anyserve_core::auth::generate_token(CLIENT_TOKEN_PREFIX);
    let worker_token = anyserve_core::auth::generate_token(WORKER_TOKEN_PREFIX);
    if let Some(path) = &persisted_path {
        let content = format!(
            "{}={client_token}\n{}={worker_token}\n",
            file::DEFAULT_CLIENT_TOKENS_ENV,
            file::DEFAULT_WORKER_TOKENS_ENV,
        );
        write_private_file(path, content.as_bytes())
            .with_context(|| format!("write auto-token file {}", path.display()))?;
    }
    Ok((
        AutoTokens {
            client_token: client_token.clone(),
            worker_token: worker_token.clone(),
            persisted_path,
            reused_existing: false,
        },
        vec![client_token],
        vec![worker_token],
    ))
}

fn read_auto_tokens_file(path: &Path) -> Result<Option<(Vec<String>, Vec<String>)>> {
    match fs::read_to_string(path) {
        Ok(raw) => Ok(parse_tokens_env(&raw)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => {
            Err(error).with_context(|| format!("read auto-token file {}", path.display()))
        }
    }
}

fn parse_tokens_env(raw: &str) -> Option<(Vec<String>, Vec<String>)> {
    let parse_val = |v: &str| -> Option<Vec<String>> {
        let v = v.trim();
        let unquoted = v
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .or_else(|| v.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')))
            .unwrap_or(v);
        let tokens = file::split_tokens(unquoted);
        (!tokens.is_empty()
            && tokens
                .iter()
                .all(|t| !t.is_empty() && t.bytes().all(|b| b.is_ascii_graphic())))
        .then_some(tokens)
    };

    let (mut clients, mut workers) = (None, None);
    for line in raw
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let entry = line.strip_prefix("export ").map(str::trim).unwrap_or(line);
        let Some((key, value)) = entry.split_once('=') else {
            continue;
        };
        match key.trim() {
            file::DEFAULT_CLIENT_TOKENS_ENV => clients = parse_val(value),
            file::DEFAULT_WORKER_TOKENS_ENV => workers = parse_val(value),
            _ => {}
        }
    }
    clients.zip(workers)
}

pub(crate) fn write_private_file(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) {
        fs::create_dir_all(parent)
            .with_context(|| format!("create directory for {}", path.display()))?;
    }
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(path)
        .with_context(|| format!("open {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .with_context(|| format!("set 0600 permissions on {}", path.display()))?;
    }
    file.write_all(bytes)
        .with_context(|| format!("write {}", path.display()))?;
    file.sync_all()
        .with_context(|| format!("sync {}", path.display()))?;
    Ok(())
}
