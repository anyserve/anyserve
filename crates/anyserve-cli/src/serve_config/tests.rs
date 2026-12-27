use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use super::{ResolvedServeConfig, RuntimeMode, ServeOverrides};

fn load_toml(
    raw: &str,
    mut overrides: ServeOverrides,
    env: impl FnMut(&str) -> Option<String>,
) -> anyhow::Result<ResolvedServeConfig> {
    let path = crate::test_support::temporary_path("cfg").with_extension("toml");
    fs::write(&path, raw)?;
    overrides.config = Some(path.clone());
    let res = ResolvedServeConfig::load_with_env(overrides, env);
    let _ = fs::remove_file(path);
    res
}

#[test]
fn defaults_ephemeral_and_unknown_field_rejection() {
    let def = ResolvedServeConfig::load_with_env(ServeOverrides::default(), |_| None).unwrap();
    assert_eq!(def.runtime_mode(), RuntimeMode::MemoryPlusSqlite);
    assert!(def.runtime.journal.as_ref().unwrap().full_sync);
    assert!(def.grpc.enabled && def.grpc.port == 50_052 && def.console.is_none());

    let eph = ResolvedServeConfig::load_with_env(
        ServeOverrides {
            ephemeral: true,
            no_grpc: true,
            console_listen: Some("0.0.0.0:3001".into()),
            ..Default::default()
        },
        |_| None,
    )
    .unwrap();
    assert_eq!(eph.runtime_mode(), RuntimeMode::Memory);
    assert!(!eph.grpc.enabled && eph.console.unwrap().listen == "0.0.0.0:3001");

    assert!(load_toml("[unknown]\nfoo = 1\n", ServeOverrides::default(), |_| None).is_err());
    assert!(
        load_toml(
            "[journal]\nmax_bytes = 1024\n",
            ServeOverrides::default(),
            |_| None
        )
        .is_err()
    );
}

#[test]
fn auth_auto_token_persistence_redaction_and_scoped_tokens() {
    let dir = crate::test_support::temporary_path("auto-tok");
    let journal = dir.join("journal.sqlite");
    let first = ResolvedServeConfig::load_with_env(
        ServeOverrides {
            journal_path: Some(journal.clone()),
            auto_token: true,
            ..Default::default()
        },
        |_| None,
    )
    .unwrap();
    let auto1 = first.auto_tokens.as_ref().unwrap();
    assert!(!auto1.reused_existing && auto1.client_token.starts_with("as_c_"));
    let dbg = format!("{first:?}");
    assert!(!dbg.contains(&auto1.client_token) && !dbg.contains(&auto1.worker_token));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(auto1.persisted_path.as_ref().unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }

    let second = ResolvedServeConfig::load_with_env(
        ServeOverrides {
            journal_path: Some(journal),
            auto_token: true,
            ..Default::default()
        },
        |_| None,
    )
    .unwrap();
    let auto2 = second.auto_tokens.as_ref().unwrap();
    assert!(auto2.reused_existing && auto2.client_token == auto1.client_token);
    let _ = fs::remove_dir_all(&dir);

    let scoped = ResolvedServeConfig::load_with_env(ServeOverrides::default(), |k| match k {
        "ANYSERVE_SCOPED_TOKENS" => {
            Some(r#"[{"token":"t-a","role":"client","namespace":"ns-a"}]"#.into())
        }
        "ANYSERVE_TOKEN_SIGNING_KEY" => Some("secret-signing-key-123456".into()),
        "ANYSERVE_AUTH_REVOCATION_URL" => Some("http://auth/revocations".into()),
        _ => None,
    })
    .unwrap();
    assert!(scoped.auth.is_enabled());
    assert_eq!(
        scoped.auth_revocation.unwrap().url,
        "http://auth/revocations"
    );
}

#[test]
fn postgres_cloudflare_p2p_quotas_and_memory_limit_resolve() {
    let pg = load_toml(
        "[journal]\nbackend = \"postgres\"\nshard_count = 4\nshard_id = 1\n",
        ServeOverrides::default(),
        |k| (k == "ANYSERVE_DATABASE_URL").then(|| "postgres://u:p@h/db".into()),
    )
    .unwrap();
    assert_eq!(pg.runtime_mode(), RuntimeMode::MemoryPlusPostgres);
    assert_eq!(pg.runtime.journal.unwrap().postgres.unwrap().shard_count, 4);
    assert!(
        load_toml(
            "[journal]\nbackend = \"postgres\"\nfull_sync = false\n",
            ServeOverrides::default(),
            |_| Some("postgres://u:p@h/db".into())
        )
        .is_err()
    );

    let cf = load_toml(
        "[server]\ngrpc_enabled = false\n[console]\nlisten = \"0.0.0.0:3001\"\npublic_endpoint = \"wss://cf.example.com\"\n[journal]\nbackend = \"cloudflare\"\n",
        ServeOverrides::default(),
        |_| None,
    )
    .unwrap();
    assert_eq!(cf.runtime_mode(), RuntimeMode::MemoryPlusCloudflare);
    assert_eq!(cf.public_endpoint.as_deref(), Some("wss://cf.example.com"));
    assert!(
        load_toml(
            "[journal]\nbackend = \"cloudflare\"\nfull_sync = false\n",
            ServeOverrides::default(),
            |_| None
        )
        .is_err()
    );

    let tuned = load_toml(
        "[runtime.tenant_quotas]\nmax_sessions_per_namespace = 16\n[[runtime.tenant_quotas.prefix_overrides]]\nprefix = \"guest-\"\nmax_total_sessions = 40\n[runtime.interfaces.\"echo.v1\"]\nmax_queue = 50\n[p2p]\nmax_relay_clients = 128\n",
        ServeOverrides { memory_limit_mb: Some(128), p2p_relay: true, p2p_relay_url: Some("https://r.example.com/p2p".into()), ..Default::default() },
        |_| None,
    )
    .unwrap();
    assert_eq!(tuned.runtime.max_pending_bytes, 32 * 1024 * 1024);
    assert_eq!(tuned.runtime.tenant_quotas.prefix_overrides.len(), 1);
    assert_eq!(tuned.runtime.interfaces["echo.v1"].max_queue, Some(50));
    assert!(tuned.p2p.relay_enabled && tuned.p2p.max_relay_clients == 128);
    assert_eq!(tuned.runtime.heartbeat_interval, Duration::from_secs(5));
    assert_eq!(
        PathBuf::from(".anyserve/journal.sqlite"),
        tuned.runtime.journal.unwrap().path
    );
}
