#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use anyserve_core::auth::{AuthPolicy, Role, ScopedToken, validate_namespace};
use anyserve_core::runtime::api::{
    InterfacePolicy, JournalConfig, MAX_INTERFACE_BYTES, NamespaceQuotaOverride, PoolTier,
    RuntimeConfig, TenantQuotas, is_valid_interface_name,
};
use clap::Args;
use serde::{Deserialize, Serialize};

const DEFAULT_CONSOLE_LISTEN: &str = "127.0.0.1:3001";
const DEFAULT_P2P_MAX_RELAY_CLIENTS: usize = 4096;
const DEFAULT_REVOCATION_POLL_MS: u64 = 2_000;
const MIN_REVOCATION_POLL_MS: u64 = 250;
const MIN_JOURNAL_MAX_BYTES: u64 = 65_536;
const AUTO_TOKEN_FILE_NAME: &str = "tokens.env";
const CLIENT_TOKENS_ENV: &str = "ANYSERVE_CLIENT_TOKENS";
const WORKER_TOKENS_ENV: &str = "ANYSERVE_WORKER_TOKENS";

pub(crate) fn duration_ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

pub(crate) fn nonempty_trimmed(value: Option<String>) -> Option<String> {
    value.and_then(|raw| {
        let t = raw.trim();
        (!t.is_empty()).then(|| t.to_owned())
    })
}

fn split_tokens(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(str::to_owned)
        .collect()
}

fn validate_http_url(label: &str, url: &str) -> Result<()> {
    let lower = url.to_ascii_lowercase();
    ensure!(
        lower.starts_with("http://") || lower.starts_with("https://"),
        "{label} must use http:// or https:// scheme (got '{url}')"
    );
    Ok(())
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
    fn from(t: &PoolTier) -> Self {
        Self {
            pool: t.pool.clone(),
            spillover_after_ms: duration_ms(t.spillover_after),
            reconnect_grace_ms: t.reconnect_grace.map(duration_ms),
        }
    }
}

impl From<PoolTierDto> for PoolTier {
    fn from(t: PoolTierDto) -> Self {
        Self {
            pool: t.pool,
            spillover_after: Duration::from_millis(t.spillover_after_ms),
            reconnect_grace: t.reconnect_grace_ms.map(Duration::from_millis),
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
    fn from(p: &InterfacePolicy) -> Self {
        Self {
            max_queue: p.max_queue,
            queue_timeout_ms: p.queue_timeout.map(duration_ms),
            max_in_flight_per_key: p.max_in_flight_per_key,
            pool_tiers: p.pool_tiers.iter().map(PoolTierDto::from).collect(),
        }
    }
}

impl From<InterfacePolicyDto> for InterfacePolicy {
    fn from(p: InterfacePolicyDto) -> Self {
        Self {
            max_queue: p.max_queue,
            queue_timeout: p.queue_timeout_ms.map(Duration::from_millis),
            max_in_flight_per_key: p.max_in_flight_per_key,
            pool_tiers: p.pool_tiers.into_iter().map(PoolTier::from).collect(),
        }
    }
}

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
            host: "127.0.0.1".into(),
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
    #[arg(long = "grpc-tls-enabled", num_args = 0..=1, default_missing_value = "true")]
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
            .field("no_grpc", &self.no_grpc)
            .field("ephemeral", &self.ephemeral)
            .field("console_listen", &self.console_listen)
            .field("client_token_args", &self.client_tokens.len())
            .field("worker_token_args", &self.worker_tokens.len())
            .field("auto_token", &self.auto_token)
            .finish_non_exhaustive()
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

// --- TOML file schema ---

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    server: Option<ServerFile>,
    runtime: Option<RuntimeFile>,
    journal: Option<JournalFile>,
    console: Option<ConsoleFile>,
    auth: Option<AuthFile>,
    p2p: Option<P2pFile>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ServerFile {
    grpc_enabled: Option<bool>,
    grpc_host: Option<String>,
    grpc_port: Option<u16>,
    tls: Option<TlsFile>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct TlsFile {
    enabled: Option<bool>,
    cert_file: Option<String>,
    key_file: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConsoleFile {
    enabled: Option<bool>,
    listen: Option<String>,
    #[serde(default)]
    allowed_origins: Vec<String>,
    public_endpoint: Option<String>,
    auth_portal_url: Option<String>,
    public_demo_namespace: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct P2pFile {
    relay_enabled: Option<bool>,
    relay_url: Option<String>,
    relay_auth_token: Option<String>,
    relay_auth_token_env: Option<String>,
    max_relay_clients: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopedTokenFile {
    token: Option<String>,
    token_env: Option<String>,
    role: String,
    namespace: String,
    #[serde(default)]
    subject: String,
    forced_pool: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EnvScopedToken {
    token: String,
    role: String,
    namespace: String,
    #[serde(default)]
    subject: Option<String>,
    #[serde(default, alias = "forcedPool")]
    forced_pool: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthFile {
    #[serde(default)]
    client_tokens: Vec<String>,
    client_tokens_env: Option<String>,
    #[serde(default)]
    worker_tokens: Vec<String>,
    worker_tokens_env: Option<String>,
    #[serde(default)]
    scoped_tokens: Vec<ScopedTokenFile>,
    signing_keys_env: Option<String>,
    revocation_url: Option<String>,
    revocation_poll_interval_ms: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
enum JournalBackend {
    Sqlite,
    Postgres,
    Cloudflare,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct JournalFile {
    enabled: Option<bool>,
    backend: Option<JournalBackend>,
    endpoint: Option<String>,
    url_env: Option<String>,
    read_url_env: Option<String>,
    token_env: Option<String>,
    schema: Option<String>,
    lease_duration_ms: Option<u64>,
    poll_interval_ms: Option<u64>,
    max_connections: Option<u32>,
    shard_count: Option<u32>,
    shard_id: Option<u32>,
    r2_spill_threshold_bytes: Option<usize>,
    path: Option<PathBuf>,
    full_sync: Option<bool>,
    queue_capacity: Option<usize>,
    max_batch: Option<usize>,
    retention_secs: Option<u64>,
    max_bytes: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct QuotaOverrideFile {
    prefix: String,
    max_sessions_per_namespace: Option<usize>,
    max_pending_jobs_per_namespace: Option<usize>,
    max_interfaces_per_namespace: Option<usize>,
    max_total_sessions: Option<usize>,
    max_total_pending_jobs: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct TenantQuotasFile {
    max_sessions_per_namespace: Option<usize>,
    max_pending_jobs_per_namespace: Option<usize>,
    max_interfaces_per_namespace: Option<usize>,
    #[serde(default)]
    prefix_overrides: Vec<QuotaOverrideFile>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RuntimeFile {
    heartbeat_interval_ms: Option<u64>,
    heartbeat_timeout_ms: Option<u64>,
    reconnect_grace_ms: Option<u64>,
    max_attempts: Option<u32>,
    default_initial_backoff_ms: Option<u64>,
    default_max_backoff_ms: Option<u64>,
    max_queue: Option<usize>,
    default_max_in_flight_per_key: Option<usize>,
    max_pending_bytes: Option<u64>,
    max_pending_jobs: Option<usize>,
    max_event_bytes: Option<u64>,
    max_result_bytes: Option<u64>,
    max_inline_object_bytes: Option<u64>,
    max_inline_total_bytes: Option<u64>,
    max_sessions: Option<usize>,
    consumer_stall_timeout_ms: Option<u64>,
    cancel_grace_ms: Option<u64>,
    terminal_retention_secs: Option<u64>,
    max_terminal_jobs: Option<usize>,
    event_log_max_events: Option<usize>,
    event_log_max_bytes: Option<usize>,
    tenant_quotas: Option<TenantQuotasFile>,
    #[serde(default)]
    interfaces: BTreeMap<String, InterfacePolicyDto>,
}

macro_rules! set_opt {
    ($src:expr => $dst:expr) => {
        if let Some(v) = $src {
            $dst = v;
        }
    };
    ($src:expr => $dst:expr, ms) => {
        if let Some(v) = $src {
            $dst = Duration::from_millis(v);
        }
    };
    ($src:expr => $dst:expr, secs) => {
        if let Some(v) = $src {
            $dst = Duration::from_secs(v);
        }
    };
    ($src:expr => $dst:expr, opt_ms) => {
        if let Some(v) = $src {
            $dst = Some(Duration::from_millis(v));
        }
    };
    ($src:expr => $dst:expr, some) => {
        if let Some(v) = $src {
            $dst = Some(v);
        }
    };
}

fn parse_scoped_token(
    token: String,
    role_raw: &str,
    ns_raw: &str,
    subject: Option<String>,
    forced_pool: Option<String>,
) -> Result<ScopedToken> {
    let role = match role_raw.trim().to_ascii_lowercase().as_str() {
        "client" => Role::Client,
        "worker" => Role::Worker,
        other => bail!("unknown scoped_token role '{other}' (expected client|worker)"),
    };
    let ns = ns_raw.trim();
    validate_namespace(ns)
        .map_err(|s| anyhow::anyhow!("invalid scoped_token namespace: {}", s.message()))?;
    let tok = token.trim();
    ensure!(!tok.is_empty(), "scoped_token token must not be empty");
    Ok(ScopedToken {
        token: tok.to_owned(),
        role,
        namespace: ns.to_owned(),
        subject: nonempty_trimmed(subject).unwrap_or_else(|| format!("{}-token", role_raw.trim())),
        forced_pool: nonempty_trimmed(forced_pool),
    })
}

fn resolve_auth(
    file: AuthFile,
    cli_clients: &[String],
    cli_workers: &[String],
    env: &mut impl FnMut(&str) -> Option<String>,
) -> Result<(AuthPolicy, Option<AuthRevocationConfig>)> {
    let mut collect = |mut tokens: Vec<String>,
                       explicit: Option<&str>,
                       default_env: &str,
                       cli: &[String]|
     -> Result<Vec<String>> {
        let env_raw = match explicit {
            Some(name) => {
                Some(env(name).with_context(|| format!("read auth tokens from env var {name}"))?)
            }
            None => env(default_env),
        };
        if let Some(raw) = env_raw {
            tokens.extend(split_tokens(&raw));
        }
        for raw in cli {
            tokens.extend(split_tokens(raw));
        }
        Ok(tokens)
    };
    let clients = collect(
        file.client_tokens,
        file.client_tokens_env.as_deref(),
        CLIENT_TOKENS_ENV,
        cli_clients,
    )?;
    let workers = collect(
        file.worker_tokens,
        file.worker_tokens_env.as_deref(),
        WORKER_TOKENS_ENV,
        cli_workers,
    )?;
    let signing_keys: Vec<Vec<u8>> = collect(
        Vec::new(),
        file.signing_keys_env.as_deref(),
        anyserve_core::auth::SIGNING_KEYS_ENV,
        &[],
    )?
    .into_iter()
    .map(String::into_bytes)
    .collect();

    let revocation_url = nonempty_trimmed(env("ANYSERVE_AUTH_REVOCATION_URL"))
        .or_else(|| nonempty_trimmed(file.revocation_url));
    if revocation_url.is_some() && signing_keys.is_empty() {
        tracing::warn!(
            "revocation_url is set without ANYSERVE_TOKEN_SIGNING_KEY; revocation polling inactive"
        );
    }
    let revocation =
        revocation_url
            .zip(signing_keys.first())
            .map(|(url, key)| AuthRevocationConfig {
                url,
                bearer_token: anyserve_core::auth::internal_revocation_bearer(key),
                poll_interval: Duration::from_millis(
                    file.revocation_poll_interval_ms
                        .unwrap_or(DEFAULT_REVOCATION_POLL_MS)
                        .max(MIN_REVOCATION_POLL_MS),
                ),
            });

    let mut scoped = Vec::with_capacity(file.scoped_tokens.len());
    for entry in file.scoped_tokens {
        let token = match (entry.token, entry.token_env) {
            (Some(t), _) => t,
            (None, Some(name)) => {
                env(&name).with_context(|| format!("read scoped token from env var {name}"))?
            }
            (None, None) => bail!("auth.scoped_tokens entry requires token or token_env"),
        };
        scoped.push(parse_scoped_token(
            token,
            &entry.role,
            &entry.namespace,
            Some(entry.subject),
            entry.forced_pool,
        )?);
    }
    if let Some(raw) = nonempty_trimmed(env("ANYSERVE_SCOPED_TOKENS")) {
        for e in serde_json::from_str::<Vec<EnvScopedToken>>(&raw)
            .context("parse ANYSERVE_SCOPED_TOKENS JSON array")?
        {
            scoped.push(parse_scoped_token(
                e.token,
                &e.role,
                &e.namespace,
                e.subject,
                e.forced_pool,
            )?);
        }
    }
    Ok((
        AuthPolicy::new(clients, workers)
            .with_scoped_tokens(scoped)
            .with_signing_keys(signing_keys),
        revocation,
    ))
}

fn resolve_console(
    file: ConsoleFile,
    env: &mut impl FnMut(&str) -> Option<String>,
) -> Result<Option<ServeConsoleConfig>> {
    if !file.enabled.unwrap_or(true) {
        return Ok(None);
    }
    let public_endpoint = nonempty_trimmed(env("ANYSERVE_PUBLIC_ENDPOINT"))
        .or_else(|| nonempty_trimmed(file.public_endpoint));
    let auth_portal_url = nonempty_trimmed(env("ANYSERVE_CONSOLE_AUTH_PORTAL_URL"))
        .or_else(|| nonempty_trimmed(file.auth_portal_url));
    if let Some(ref url) = auth_portal_url {
        validate_http_url("console auth_portal_url", url)?;
    }
    let public_demo_namespace = nonempty_trimmed(env("ANYSERVE_CONSOLE_PUBLIC_DEMO_NAMESPACE"))
        .or_else(|| nonempty_trimmed(file.public_demo_namespace));
    if let Some(ref ns) = public_demo_namespace {
        validate_namespace(ns).map_err(|s| {
            anyhow::anyhow!("console public_demo_namespace invalid: {}", s.message())
        })?;
    }
    Ok(Some(ServeConsoleConfig {
        listen: file.listen.unwrap_or_else(|| DEFAULT_CONSOLE_LISTEN.into()),
        allowed_origins: file.allowed_origins,
        public_endpoint,
        auth_portal_url,
        public_demo_namespace,
    }))
}

fn resolve_p2p(
    file: P2pFile,
    cli_enabled: bool,
    cli_url: Option<String>,
    env: &mut impl FnMut(&str) -> Option<String>,
) -> Result<P2pConfig> {
    let env_enabled = nonempty_trimmed(env("ANYSERVE_P2P_RELAY_ENABLED"))
        .map(|raw| match raw.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            other => bail!("invalid boolean in ANYSERVE_P2P_RELAY_ENABLED: '{other}'"),
        })
        .transpose()?;
    let relay_enabled = cli_enabled || env_enabled.or(file.relay_enabled).unwrap_or(false);
    let relay_url = nonempty_trimmed(cli_url)
        .or_else(|| nonempty_trimmed(env("ANYSERVE_P2P_RELAY_URL")))
        .or_else(|| nonempty_trimmed(file.relay_url));
    if let Some(ref url) = relay_url {
        validate_http_url("p2p.relay_url", url)?;
    }
    let relay_auth_token = match file.relay_auth_token_env.as_deref() {
        Some(name) => {
            nonempty_trimmed(Some(env(name).with_context(|| {
                format!("read p2p.relay_auth_token from env var {name}")
            })?))
        }
        None => nonempty_trimmed(env("ANYSERVE_P2P_RELAY_AUTH_TOKEN"))
            .or_else(|| nonempty_trimmed(file.relay_auth_token)),
    };
    let max_relay_clients = file
        .max_relay_clients
        .unwrap_or(DEFAULT_P2P_MAX_RELAY_CLIENTS);
    ensure!(
        max_relay_clients > 0,
        "p2p.max_relay_clients must be positive"
    );
    Ok(P2pConfig {
        relay_enabled,
        relay_url,
        relay_auth_token,
        max_relay_clients,
    })
}

fn resolve_journal(
    file: JournalFile,
    path_override: Option<PathBuf>,
    max_bytes_override: Option<u64>,
    env: &mut impl FnMut(&str) -> Option<String>,
) -> Result<Option<JournalConfig>> {
    if !file.enabled.unwrap_or(true) && path_override.is_none() {
        return Ok(None);
    }
    let backend = if path_override.is_some() {
        JournalBackend::Sqlite
    } else {
        file.backend.unwrap_or(JournalBackend::Sqlite)
    };
    let mut cfg = match backend {
        JournalBackend::Postgres => {
            ensure!(
                file.path.is_none() && file.full_sync != Some(false),
                "journal.path and full_sync=false cannot be used with PostgreSQL"
            );
            let name = file.url_env.as_deref().unwrap_or("ANYSERVE_DATABASE_URL");
            let url = nonempty_trimmed(env(name))
                .with_context(|| format!("PostgreSQL requires connection URL in env var {name}"))?;
            let mut cfg = JournalConfig::postgres(url);
            let pg = cfg.postgres.as_mut().expect("PostgreSQL config");
            if let Some(read_env) = file.read_url_env {
                pg.read_url = nonempty_trimmed(env(&read_env));
            }
            set_opt!(file.schema => pg.schema);
            set_opt!(file.lease_duration_ms => pg.lease_duration, ms);
            set_opt!(file.poll_interval_ms => pg.poll_interval, ms);
            set_opt!(file.max_connections => pg.max_connections);
            set_opt!(file.shard_count => pg.shard_count);
            set_opt!(file.shard_id => pg.shard_id);
            ensure!(
                pg.shard_count > 0 && pg.shard_count <= 1024,
                "journal.shard_count must be between 1 and 1024"
            );
            ensure!(
                pg.shard_id < pg.shard_count,
                "journal.shard_id must be less than journal.shard_count"
            );
            cfg
        }
        JournalBackend::Cloudflare => {
            ensure!(
                file.path.is_none() && file.full_sync != Some(false),
                "journal.path and full_sync=false cannot be used with Cloudflare"
            );
            let url_env = file
                .url_env
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("ANYSERVE_CLOUDFLARE_JOURNAL_URL");
            let endpoint = nonempty_trimmed(env(url_env))
                .or_else(|| nonempty_trimmed(file.endpoint))
                .unwrap_or_else(|| "http://journal.internal".into());
            let auth_token = match file.token_env {
                Some(name) => {
                    let name = name.trim();
                    ensure!(!name.is_empty(), "journal.token_env must not be empty");
                    Some(nonempty_trimmed(env(name)).with_context(|| {
                        format!("Cloudflare journal token_env var {name} is missing or empty")
                    })?)
                }
                None => nonempty_trimmed(env("ANYSERVE_CLOUDFLARE_JOURNAL_TOKEN")),
            };
            let mut cfg = JournalConfig::cloudflare(endpoint);
            let cf = cfg.cloudflare.as_mut().expect("Cloudflare config");
            cf.auth_token = auth_token;
            set_opt!(file.lease_duration_ms => cf.lease_duration, ms);
            set_opt!(file.poll_interval_ms => cf.poll_interval, ms);
            set_opt!(file.r2_spill_threshold_bytes => cf.r2_spill_threshold_bytes);
            cfg
        }
        JournalBackend::Sqlite => JournalConfig::new(
            path_override
                .or(file.path)
                .unwrap_or_else(|| PathBuf::from(".anyserve/journal.sqlite")),
        ),
    };
    set_opt!(file.full_sync => cfg.full_sync);
    set_opt!(file.queue_capacity => cfg.queue_capacity);
    set_opt!(file.max_batch => cfg.max_batch);
    set_opt!(file.retention_secs => cfg.retention, secs);
    set_opt!(file.max_bytes => cfg.max_bytes, some);
    set_opt!(max_bytes_override => cfg.max_bytes, some);
    ensure!(
        (backend != JournalBackend::Sqlite || !cfg.path.as_os_str().is_empty())
            && cfg.queue_capacity > 0
            && cfg.max_batch > 0
            && cfg.max_bytes != Some(0),
        "journal path, queue_capacity, max_batch and max_bytes must be non-empty/positive"
    );
    if let Some(bytes) = cfg.max_bytes {
        ensure!(
            bytes >= MIN_JOURNAL_MAX_BYTES,
            "journal.max_bytes must be at least {MIN_JOURNAL_MAX_BYTES} bytes (64 KiB)"
        );
    }
    Ok(Some(cfg))
}

fn resolve_runtime(file: RuntimeFile, memory_limit_mb: Option<u64>) -> Result<RuntimeConfig> {
    let mut cfg = RuntimeConfig::default();
    if let Some(mb) = memory_limit_mb {
        let total = mb.saturating_mul(1024 * 1024);
        cfg.max_pending_bytes = (total / 4).max(1024 * 1024);
        cfg.max_result_bytes = cfg.max_pending_bytes;
        cfg.max_event_bytes = (total / 10).max(1024 * 1024);
    }
    set_opt!(file.heartbeat_interval_ms => cfg.heartbeat_interval, ms);
    set_opt!(file.heartbeat_timeout_ms => cfg.heartbeat_timeout, ms);
    set_opt!(file.reconnect_grace_ms => cfg.reconnect_grace, opt_ms);
    set_opt!(file.max_attempts => cfg.default_max_attempts);
    set_opt!(file.default_initial_backoff_ms => cfg.default_initial_backoff, ms);
    set_opt!(file.default_max_backoff_ms => cfg.default_max_backoff, ms);
    set_opt!(file.max_queue => cfg.default_max_queue);
    set_opt!(file.default_max_in_flight_per_key => cfg.default_max_in_flight_per_key, some);
    set_opt!(file.max_pending_bytes => cfg.max_pending_bytes);
    set_opt!(file.max_pending_jobs => cfg.max_pending_jobs);
    set_opt!(file.max_event_bytes => cfg.max_event_bytes);
    set_opt!(file.max_result_bytes => cfg.max_result_bytes);
    set_opt!(file.max_inline_object_bytes => cfg.limits.max_inline_object_bytes);
    set_opt!(file.max_inline_total_bytes => cfg.limits.max_inline_total_bytes);
    set_opt!(file.max_sessions => cfg.max_sessions);
    set_opt!(file.consumer_stall_timeout_ms => cfg.consumer_stall_timeout, ms);
    set_opt!(file.cancel_grace_ms => cfg.cancel_grace, ms);
    set_opt!(file.terminal_retention_secs => cfg.terminal_retention, secs);
    set_opt!(file.max_terminal_jobs => cfg.max_terminal_jobs);
    set_opt!(file.event_log_max_events => cfg.event_log_max_events);
    set_opt!(file.event_log_max_bytes => cfg.event_log_max_bytes);
    if memory_limit_mb.is_some() {
        let cap = cfg.max_pending_bytes.min(cfg.max_result_bytes);
        if file.max_inline_total_bytes.is_none() {
            cfg.limits.max_inline_total_bytes = cfg.limits.max_inline_total_bytes.min(cap);
        }
        if file.max_inline_object_bytes.is_none() {
            cfg.limits.max_inline_object_bytes = cfg
                .limits
                .max_inline_object_bytes
                .min(cfg.limits.max_inline_total_bytes);
        }
        if file.event_log_max_bytes.is_none() {
            cfg.event_log_max_bytes = cfg
                .event_log_max_bytes
                .min(usize::try_from(cfg.max_event_bytes).unwrap_or(usize::MAX));
        }
    }
    if let Some(q) = file.tenant_quotas {
        let mut seen = HashSet::with_capacity(q.prefix_overrides.len());
        let mut overrides = Vec::with_capacity(q.prefix_overrides.len());
        for e in q.prefix_overrides {
            ensure!(
                validate_namespace(&e.prefix).is_ok(),
                "runtime.tenant_quotas.prefix_overrides[].prefix '{}' invalid",
                e.prefix
            );
            ensure!(
                seen.insert(e.prefix.clone()),
                "duplicate runtime.tenant_quotas.prefix_overrides prefix '{}'",
                e.prefix
            );
            overrides.push(NamespaceQuotaOverride {
                prefix: e.prefix,
                max_sessions_per_namespace: e.max_sessions_per_namespace,
                max_pending_jobs_per_namespace: e.max_pending_jobs_per_namespace,
                max_interfaces_per_namespace: e.max_interfaces_per_namespace,
                max_total_sessions: e.max_total_sessions,
                max_total_pending_jobs: e.max_total_pending_jobs,
            });
        }
        cfg.tenant_quotas = TenantQuotas {
            max_sessions_per_namespace: q.max_sessions_per_namespace,
            max_pending_jobs_per_namespace: q.max_pending_jobs_per_namespace,
            max_interfaces_per_namespace: q.max_interfaces_per_namespace,
            prefix_overrides: overrides,
        };
    }
    for name in file.interfaces.keys() {
        ensure!(
            is_valid_interface_name(name),
            "runtime.interfaces key '{name}' must be 1..={MAX_INTERFACE_BYTES} bytes with no whitespace/control chars"
        );
    }
    cfg.interfaces = file
        .interfaces
        .into_iter()
        .map(|(k, v)| (k, InterfacePolicy::from(v)))
        .collect();
    Ok(cfg)
}

fn resolve_positive_u64(
    flag: &str,
    cli: Option<u64>,
    env_var: &str,
    env: &mut impl FnMut(&str) -> Option<String>,
) -> Result<Option<u64>> {
    match cli {
        Some(0) => bail!("{flag} must be positive"),
        Some(v) => Ok(Some(v)),
        None => {
            let parsed = nonempty_trimmed(env(env_var))
                .map(|raw| {
                    raw.parse::<u64>()
                        .with_context(|| format!("invalid integer in {env_var}: '{raw}'"))
                })
                .transpose()?;
            ensure!(parsed != Some(0), "{env_var} must be positive");
            Ok(parsed)
        }
    }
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
        let file = match file_path.as_ref() {
            Some(path) => {
                let raw = fs::read_to_string(path)
                    .with_context(|| format!("read config file {}", path.display()))?;
                toml::from_str::<ConfigFile>(&raw)
                    .with_context(|| format!("parse config file {}", path.display()))?
            }
            None => ConfigFile::default(),
        };

        let server = file.server.unwrap_or_default();
        let tls = server.tls.unwrap_or_default();
        let defaults = GrpcConfig::default();
        let memory_limit_mb = resolve_positive_u64(
            "--memory-limit",
            overrides.memory_limit_mb,
            "ANYSERVE_MEMORY_LIMIT_MB",
            &mut env,
        )?;
        let journal_max_bytes = resolve_positive_u64(
            "--journal-max-bytes",
            overrides.journal_max_bytes,
            "ANYSERVE_JOURNAL_MAX_BYTES",
            &mut env,
        )?;

        let mut runtime = resolve_runtime(file.runtime.unwrap_or_default(), memory_limit_mb)?;
        runtime.journal = if overrides.ephemeral {
            None
        } else {
            resolve_journal(
                file.journal.unwrap_or_default(),
                overrides.journal_path,
                journal_max_bytes,
                &mut env,
            )?
        };
        let (mut auth, auth_revocation) = resolve_auth(
            file.auth.unwrap_or_default(),
            &overrides.client_tokens,
            &overrides.worker_tokens,
            &mut env,
        )?;

        let cli_public = nonempty_trimmed(overrides.public_endpoint);
        let mut console = file
            .console
            .map(|c| resolve_console(c, &mut env))
            .transpose()?
            .flatten();
        if let Some(listen) = nonempty_trimmed(overrides.console_listen) {
            match console.as_mut() {
                Some(cfg) => cfg.listen = listen,
                None => {
                    console = resolve_console(
                        ConsoleFile {
                            listen: Some(listen),
                            ..Default::default()
                        },
                        &mut env,
                    )?;
                }
            }
        }
        if let (Some(ep), Some(cfg)) = (cli_public.as_ref(), console.as_mut()) {
            cfg.public_endpoint = Some(ep.clone());
        }
        let public_endpoint = cli_public.or_else(|| match &console {
            Some(cfg) => cfg.public_endpoint.clone(),
            None => nonempty_trimmed(env("ANYSERVE_PUBLIC_ENDPOINT")),
        });

        let grpc = GrpcConfig {
            enabled: !overrides.no_grpc && server.grpc_enabled.unwrap_or(defaults.enabled),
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
                let (auto, clients, workers) =
                    resolve_or_generate_auto_tokens(runtime.journal.as_ref())?;
                auth = AuthPolicy::new(clients, workers);
                Some(auto)
            } else {
                None
            };

        let p2p = resolve_p2p(
            file.p2p.unwrap_or_default(),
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
    let client_token = anyserve_core::auth::generate_token("as_c_");
    let worker_token = anyserve_core::auth::generate_token("as_w_");
    if let Some(path) = &persisted_path {
        let content =
            format!("{CLIENT_TOKENS_ENV}={client_token}\n{WORKER_TOKENS_ENV}={worker_token}\n");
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
    let raw = match fs::read_to_string(path) {
        Ok(raw) => raw,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(e).with_context(|| format!("read auto-token file {}", path.display()));
        }
    };
    let parse_val = |v: &str| {
        let v = v.trim();
        let unquoted = v
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .or_else(|| v.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')))
            .unwrap_or(v);
        let tokens = split_tokens(unquoted);
        (!tokens.is_empty()
            && tokens
                .iter()
                .all(|t| t.bytes().all(|b| b.is_ascii_graphic())))
        .then_some(tokens)
    };
    let (mut clients, mut workers) = (None, None);
    for line in raw
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let entry = line.strip_prefix("export ").map(str::trim).unwrap_or(line);
        if let Some((k, v)) = entry.split_once('=') {
            match k.trim() {
                CLIENT_TOKENS_ENV => clients = parse_val(v),
                WORKER_TOKENS_ENV => workers = parse_val(v),
                _ => {}
            }
        }
    }
    Ok(clients.zip(workers))
}

pub(crate) fn write_private_file(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        fs::create_dir_all(parent).with_context(|| format!("create dir {}", path.display()))?;
    }
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts
        .open(path)
        .with_context(|| format!("open {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .with_context(|| format!("chmod 0600 {}", path.display()))?;
    }
    file.write_all(bytes)
        .with_context(|| format!("write {}", path.display()))?;
    file.sync_all()
        .with_context(|| format!("sync {}", path.display()))?;
    Ok(())
}
