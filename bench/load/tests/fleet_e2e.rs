use std::process::Stdio;
use std::time::Duration;

use anyserve_client::execution::v2::client_server::ClientServer;
use anyserve_core::auth::{AuthLayer, AuthPolicy, parse_signing_keys};
use anyserve_core::client_service::ClientGrpcService;
use anyserve_core::runtime::{
    Runtime,
    api::{JournalConfig, RuntimeConfig},
};
use anyserve_core::worker_service::WorkerGrpcService;
use serde_json::Value;
use tokio::net::TcpListener;
use tonic::codegen::tokio_stream::wrappers::TcpListenerStream;

#[tokio::test]
async fn demo_fleet_runs_durable_streaming_and_failover_end_to_end() {
    let dir = std::env::temp_dir().join(format!("anyserve-fleet-e2e-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let journal_path = dir.join("journal.sqlite");
    let health_path = dir.join("canary-health.json");
    let signing_key = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    let runtime = Runtime::start(RuntimeConfig {
        journal: Some(JournalConfig::new(journal_path)),
        ..Default::default()
    })
    .await
    .expect("start runtime");

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");

    let auth = AuthPolicy::default().with_signing_keys(parse_signing_keys(signing_key));
    let client = ClientServer::new(ClientGrpcService::new(runtime.clone()));
    let worker = WorkerGrpcService::server(runtime.clone());
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();

    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .layer(AuthLayer::new(auth))
            .add_service(client)
            .add_service(worker)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stop_rx.await;
            }),
    );

    let bin = env!("CARGO_BIN_EXE_anyserve-bench").to_owned();
    let endpoint = format!("http://{addr}");
    let health_arg = health_path.to_str().expect("utf8 health path").to_owned();
    let output = tokio::time::timeout(
        Duration::from_secs(30),
        tokio::task::spawn_blocking(move || {
            std::process::Command::new(bin)
                .args([
                    "fleet",
                    "--endpoint",
                    &endpoint,
                    "--namespace",
                    "demo-live",
                    "--signing-key-env",
                    "TEST_FLEET_SIGNING_KEY",
                    "--rounds",
                    "3",
                    "--interval",
                    "80ms",
                    "--failover-every",
                    "2",
                    "--health-file",
                    &health_arg,
                ])
                .env("TEST_FLEET_SIGNING_KEY", signing_key)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .output()
        }),
    )
    .await
    .expect("fleet binary timed out")
    .expect("join blocking fleet task")
    .expect("spawn fleet binary");

    assert!(
        output.status.success(),
        "fleet failed: status={}\nstdout={}\nstderr={}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let raw_health = std::fs::read_to_string(&health_path).expect("read health file");
    let health: Value = serde_json::from_str(&raw_health).expect("parse health json");
    assert_eq!(health["status"], "ok");
    assert_eq!(health["namespace"], "demo-live");
    assert_eq!(health["rounds_ok"], 3);
    assert_eq!(health["requests_ok"], 9);
    assert_eq!(health["errors"], 0);
    assert_eq!(health["failover_drills_ok"], 1);

    runtime.shutdown().await;
    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), server).await;
    let _ = std::fs::remove_dir_all(&dir);
}
