#[cfg(any(feature = "embed-console", test))]
mod embedded_ui;
mod handlers;
mod metrics;
pub(crate) mod settings;
mod snapshot;
#[cfg(test)]
mod tests;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use anyhow::{Context, Result};
use anyserve_core::auth::AuthPolicy;
use anyserve_core::router::RuntimeRouter;
use axum::serve;
use tokio::sync::watch;

use crate::serve_config::{RuntimeMode, ServeConsoleConfig};
use snapshot::{AppState, ControlPlaneStatic, runtime_mode_summary};

#[derive(Clone, Debug, Default)]
pub struct ControlPlaneMetadata {
    pub grpc_enabled: bool,
    pub grpc_listen: String,
    pub grpc_tls_enabled: bool,
    pub public_endpoint: Option<String>,
    pub auth_portal_url: Option<String>,
    pub public_demo_namespace: Option<String>,
    pub p2p_relay_enabled: bool,
    pub p2p_relay_url: Option<String>,
    #[cfg(feature = "direct")]
    pub p2p_relay: Option<crate::p2p_relay::EmbeddedP2pRelay>,
    pub revocation_sync_ok: Option<Arc<AtomicBool>>,
    pub settings_path: Option<PathBuf>,
}

pub(crate) fn format_host_port(host: &str, port: u16) -> String {
    let host = host.trim();
    if host.contains(':') && !(host.starts_with('[') && host.ends_with(']')) {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

pub async fn run_server_with_router(
    listener: tokio::net::TcpListener,
    router: RuntimeRouter,
    config: ServeConsoleConfig,
    control_plane: ControlPlaneMetadata,
    runtime_mode: RuntimeMode,
    auth: Arc<AuthPolicy>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let console_listen = listener
        .local_addr()
        .map(|local| local.to_string())
        .unwrap_or(config.listen);

    #[cfg(feature = "direct")]
    let relay_for_shutdown = control_plane.p2p_relay.clone();
    let state = AppState {
        router,
        auth,
        revocation_sync_ok: control_plane.revocation_sync_ok,
        allowed_origins: Arc::new(
            config
                .allowed_origins
                .into_iter()
                .map(|o| o.trim().to_owned())
                .filter(|o| !o.is_empty())
                .collect(),
        ),
        mode: runtime_mode_summary(runtime_mode),
        control_plane: Arc::new(ControlPlaneStatic {
            grpc_enabled: control_plane.grpc_enabled,
            grpc_listen: control_plane.grpc_listen,
            grpc_tls_enabled: control_plane.grpc_tls_enabled,
            console_listen,
            public_endpoint: control_plane.public_endpoint,
            auth_portal_url: control_plane.auth_portal_url,
            public_demo_namespace: control_plane.public_demo_namespace,
            p2p_relay_enabled: control_plane.p2p_relay_enabled,
            p2p_relay_url: control_plane.p2p_relay_url,
        }),
        #[cfg(feature = "direct")]
        p2p_relay: control_plane.p2p_relay,
        settings: settings::SettingsStore::new(control_plane.settings_path),
    };

    serve(listener, handlers::router(state))
        .with_graceful_shutdown(async move {
            let _ = shutdown.changed().await;
            #[cfg(feature = "direct")]
            if let Some(relay) = relay_for_shutdown {
                relay.shutdown().await;
            }
        })
        .await
        .context("run console http server")
}
