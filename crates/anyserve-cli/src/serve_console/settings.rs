use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use anyserve_core::runtime::api::{InterfacePolicy, LiveRuntimeSettings};
use serde::{Deserialize, Serialize};

use crate::serve_config::{InterfacePolicyDto, duration_ms, write_private_file};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RuntimeSettingsDto {
    pub(crate) default_max_attempts: u32,
    pub(crate) default_max_queue: usize,
    #[serde(default)]
    pub(crate) default_max_in_flight_per_key: Option<usize>,
    pub(crate) max_pending_jobs: usize,
    pub(crate) max_terminal_jobs: usize,
    pub(crate) terminal_retention_secs: u64,
    pub(crate) max_sessions: usize,
    pub(crate) heartbeat_interval_ms: u64,
    pub(crate) heartbeat_timeout_ms: u64,
    #[serde(default)]
    pub(crate) reconnect_grace_ms: Option<u64>,
    pub(crate) default_initial_backoff_ms: u64,
    pub(crate) default_max_backoff_ms: u64,
    pub(crate) consumer_stall_timeout_ms: u64,
    pub(crate) cancel_grace_ms: u64,
    #[serde(default)]
    pub(crate) interfaces: BTreeMap<String, InterfacePolicyDto>,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct SettingsLimitsMeta {
    pub(crate) max_attempts_limit: u32,
    pub(crate) priority_levels: u32,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct SettingsResponse {
    pub(crate) version: Option<u64>,
    pub(crate) editable: bool,
    pub(crate) persisted: bool,
    pub(crate) storage_path: Option<String>,
    pub(crate) modified: bool,
    pub(crate) settings: RuntimeSettingsDto,
    pub(crate) defaults: RuntimeSettingsDto,
    pub(crate) limits: SettingsLimitsMeta,
    pub(crate) server_toml: String,
}

impl From<&LiveRuntimeSettings> for RuntimeSettingsDto {
    fn from(s: &LiveRuntimeSettings) -> Self {
        Self {
            default_max_attempts: s.default_max_attempts,
            default_max_queue: s.default_max_queue,
            default_max_in_flight_per_key: s.default_max_in_flight_per_key,
            max_pending_jobs: s.max_pending_jobs,
            max_terminal_jobs: s.max_terminal_jobs,
            terminal_retention_secs: s.terminal_retention.as_secs(),
            max_sessions: s.max_sessions,
            heartbeat_interval_ms: duration_ms(s.heartbeat_interval),
            heartbeat_timeout_ms: duration_ms(s.heartbeat_timeout),
            reconnect_grace_ms: s.reconnect_grace.map(duration_ms),
            default_initial_backoff_ms: duration_ms(s.default_initial_backoff),
            default_max_backoff_ms: duration_ms(s.default_max_backoff),
            consumer_stall_timeout_ms: duration_ms(s.consumer_stall_timeout),
            cancel_grace_ms: duration_ms(s.cancel_grace),
            interfaces: s
                .interfaces
                .iter()
                .map(|(k, v)| (k.clone(), InterfacePolicyDto::from(v)))
                .collect(),
        }
    }
}

impl RuntimeSettingsDto {
    pub(crate) fn into_live(self) -> LiveRuntimeSettings {
        LiveRuntimeSettings {
            heartbeat_interval: Duration::from_millis(self.heartbeat_interval_ms),
            heartbeat_timeout: Duration::from_millis(self.heartbeat_timeout_ms),
            reconnect_grace: self.reconnect_grace_ms.map(Duration::from_millis),
            default_max_attempts: self.default_max_attempts,
            default_initial_backoff: Duration::from_millis(self.default_initial_backoff_ms),
            default_max_backoff: Duration::from_millis(self.default_max_backoff_ms),
            default_max_queue: self.default_max_queue,
            default_max_in_flight_per_key: self.default_max_in_flight_per_key,
            max_pending_jobs: self.max_pending_jobs,
            consumer_stall_timeout: Duration::from_millis(self.consumer_stall_timeout_ms),
            cancel_grace: Duration::from_millis(self.cancel_grace_ms),
            terminal_retention: Duration::from_secs(self.terminal_retention_secs),
            max_terminal_jobs: self.max_terminal_jobs,
            max_sessions: self.max_sessions,
            interfaces: self
                .interfaces
                .into_iter()
                .map(|(k, v)| (k, InterfacePolicy::from(v)))
                .collect(),
        }
    }
}

pub(crate) fn render_server_toml_snippet(s: &LiveRuntimeSettings) -> String {
    use std::fmt::Write;
    let quote = |raw: &str| serde_json::to_string(raw).unwrap_or_else(|_| format!("\"{raw}\""));
    let mut out = String::with_capacity(512);
    let _ = writeln!(
        out,
        "[runtime]\nmax_attempts = {}\nmax_queue = {}",
        s.default_max_attempts, s.default_max_queue
    );
    if let Some(cap) = s.default_max_in_flight_per_key {
        let _ = writeln!(out, "default_max_in_flight_per_key = {cap}");
    }
    let _ = writeln!(
        out,
        "max_pending_jobs = {}\nmax_terminal_jobs = {}\nterminal_retention_secs = {}\nmax_sessions = {}\nheartbeat_interval_ms = {}\nheartbeat_timeout_ms = {}",
        s.max_pending_jobs,
        s.max_terminal_jobs,
        s.terminal_retention.as_secs(),
        s.max_sessions,
        duration_ms(s.heartbeat_interval),
        duration_ms(s.heartbeat_timeout),
    );
    if let Some(grace) = s.reconnect_grace {
        let _ = writeln!(out, "reconnect_grace_ms = {}", duration_ms(grace));
    }
    let _ = writeln!(
        out,
        "default_initial_backoff_ms = {}\ndefault_max_backoff_ms = {}\nconsumer_stall_timeout_ms = {}\ncancel_grace_ms = {}",
        duration_ms(s.default_initial_backoff),
        duration_ms(s.default_max_backoff),
        duration_ms(s.consumer_stall_timeout),
        duration_ms(s.cancel_grace),
    );
    for (iface, p) in &s.interfaces {
        let key = quote(iface);
        if p.max_queue.is_some() || p.queue_timeout.is_some() || p.max_in_flight_per_key.is_some() {
            let _ = writeln!(out, "\n[runtime.interfaces.{key}]");
            if let Some(q) = p.max_queue {
                let _ = writeln!(out, "max_queue = {q}");
            }
            if let Some(qt) = p.queue_timeout {
                let _ = writeln!(out, "queue_timeout_ms = {}", duration_ms(qt));
            }
            if let Some(cap) = p.max_in_flight_per_key {
                let _ = writeln!(out, "max_in_flight_per_key = {cap}");
            }
        }
        for tier in &p.pool_tiers {
            let _ = writeln!(
                out,
                "\n[[runtime.interfaces.{key}.pool_tiers]]\npool = {}",
                quote(&tier.pool)
            );
            if !tier.spillover_after.is_zero() {
                let _ = writeln!(
                    out,
                    "spillover_after_ms = {}",
                    duration_ms(tier.spillover_after)
                );
            }
            if let Some(g) = tier.reconnect_grace {
                let _ = writeln!(out, "reconnect_grace_ms = {}", duration_ms(g));
            }
        }
    }
    out
}

#[derive(Clone, Debug, Default)]
pub(crate) struct SettingsStore {
    path: Option<PathBuf>,
}

impl SettingsStore {
    pub(crate) fn new(path: Option<PathBuf>) -> Self {
        Self { path }
    }
    pub(crate) fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }
    pub(crate) fn load_file(path: &Path) -> Result<Option<LiveRuntimeSettings>> {
        match std::fs::read_to_string(path) {
            Ok(raw) => Ok(Some(
                serde_json::from_str::<RuntimeSettingsDto>(&raw)
                    .with_context(|| format!("parse runtime settings {}", path.display()))?
                    .into_live(),
            )),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("read runtime settings {}", path.display())),
        }
    }
    pub(crate) fn save(&self, settings: &LiveRuntimeSettings) -> Result<bool> {
        let Some(path) = &self.path else {
            return Ok(false);
        };
        let encoded = serde_json::to_string_pretty(&RuntimeSettingsDto::from(settings))
            .context("serialize runtime settings")?;
        let tmp = path.with_extension(format!("json.tmp.{}", std::process::id()));
        write_private_file(&tmp, encoded.as_bytes())?;
        std::fs::rename(&tmp, path).with_context(|| format!("replace {}", path.display()))?;
        Ok(true)
    }
    pub(crate) fn remove(&self) -> Result<()> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        match std::fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e).with_context(|| format!("remove {}", path.display())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyserve_core::runtime::api::{PoolTier, RuntimeConfig};

    #[test]
    fn rendered_toml_round_trips_through_serve_config() {
        let mut live = LiveRuntimeSettings::from_config(&RuntimeConfig::default());
        live.default_max_attempts = 5;
        live.default_max_in_flight_per_key = Some(4);
        live.reconnect_grace = Some(Duration::from_secs(9));
        live.interfaces.insert(
            "vision.v1".into(),
            InterfacePolicy {
                max_queue: Some(500),
                queue_timeout: Some(Duration::from_secs(30)),
                max_in_flight_per_key: Some(2),
                pool_tiers: vec![PoolTier {
                    pool: "edge".into(),
                    spillover_after: Duration::from_secs(3),
                    reconnect_grace: Some(Duration::from_secs(5)),
                }],
            },
        );
        let path = crate::test_support::temporary_path("settings-rt").with_extension("toml");
        std::fs::write(&path, render_server_toml_snippet(&live)).unwrap();
        let parsed =
            crate::serve_config::ResolvedServeConfig::load(crate::serve_config::ServeOverrides {
                config: Some(path.clone()),
                ..Default::default()
            })
            .unwrap();
        let _ = std::fs::remove_file(path);
        assert_eq!(
            (
                parsed.runtime.default_max_attempts,
                parsed.runtime.default_max_in_flight_per_key,
                parsed.runtime.reconnect_grace
            ),
            (5, Some(4), Some(Duration::from_secs(9)))
        );
        assert!(parsed.runtime.interfaces.contains_key("vision.v1"));
    }
}
