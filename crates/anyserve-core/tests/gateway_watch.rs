use std::sync::Arc;

use anyserve_client::ExecutionClient;
use anyserve_core::client_service::ClientGrpcService;
use anyserve_core::gateway_service::GatewayService;
use anyserve_core::relay::RedisRelay;
use anyserve_core::runtime::Runtime;
use anyserve_core::runtime::api::RuntimeConfig;
use anyserve_proto::v2::client_server::ClientServer;
use anyserve_proto::v2::{Durability, JobSpec};
use bytes::Bytes;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

struct ServerHandle {
    endpoint: String,
    stop: oneshot::Sender<()>,
}

async fn start_control_plane(runtime: Runtime) -> ServerHandle {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let service = ClientServer::new(ClientGrpcService::new(runtime));
    let (stop, signal) = oneshot::channel();
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = signal.await;
            })
            .await;
    });
    ServerHandle { endpoint, stop }
}

async fn start_gateway(gateway: GatewayService) -> ServerHandle {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let service = ClientServer::new(gateway);
    let (stop, signal) = oneshot::channel();
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = signal.await;
            })
            .await;
    });
    ServerHandle { endpoint, stop }
}

#[tokio::test]
#[ignore = "requires ANYSERVE_TEST_REDIS_URL"]
async fn gateway_watch_fanout_crosses_gateway_instances() {
    let redis_url = std::env::var("ANYSERVE_TEST_REDIS_URL").unwrap();
    let relay = Arc::new(RedisRelay::open(&redis_url, "anyserve-gateway-test", 64).unwrap());
    let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
    let control = start_control_plane(runtime.clone()).await;
    let gateway_a = start_gateway(
        GatewayService::with_relay(vec![control.endpoint.clone()], Some(Arc::clone(&relay)))
            .unwrap(),
    )
    .await;
    let gateway_b =
        start_gateway(GatewayService::with_relay(vec![control.endpoint], Some(relay)).unwrap())
            .await;

    let mut submit_client = ExecutionClient::connect(&gateway_a.endpoint).await.unwrap();
    let job = submit_client
        .submit(
            Some("cross-gateway-watch".to_string()),
            JobSpec {
                demand: Some(anyserve_proto::v2::Demand {
                    interface: "gateway.watch.v1".into(),
                    ..Default::default()
                }),
                policy: Some(anyserve_proto::v2::ExecutionPolicy {
                    durability: Durability::Ephemeral as i32,
                    ..Default::default()
                }),
                inputs: vec![anyserve_proto::v2::Object {
                    body: Some(anyserve_proto::v2::object::Body::Inline(
                        Bytes::from_static(b"x"),
                    )),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(job.created);

    let job_id = job.job.unwrap().job_id;
    let mut watch_client = ExecutionClient::connect(&gateway_b.endpoint).await.unwrap();
    let mut events = watch_client.watch(&job_id, 0).await.unwrap();
    let first = tokio::time::timeout(std::time::Duration::from_secs(5), events.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first.job_id, job_id);

    let _ = gateway_a.stop.send(());
    let _ = gateway_b.stop.send(());
    let _ = control.stop.send(());
    runtime.shutdown().await;
}
