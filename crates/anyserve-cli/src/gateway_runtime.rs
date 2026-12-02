use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::Arc;

use anyhow::{Context, Result};
use anyserve_core::auth::{AuthLayer, AuthPolicy};
use anyserve_core::gateway_service::GatewayService;
use anyserve_core::relay::RedisRelay;
use anyserve_proto::v2::{client_server::ClientServer, worker_server::WorkerServer};
use clap::Args;
use tonic::transport::Server;
use tonic_health::server::health_reporter;
use tracing::info;

#[derive(Args, Debug)]
pub(crate) struct GatewayArgs {
    #[arg(long, default_value = "127.0.0.1")]
    pub(crate) grpc_host: String,
    #[arg(long, default_value_t = 50052)]
    pub(crate) grpc_port: u16,
    /// Control-plane peer endpoint. Repeat to configure a stateless peer set.
    #[arg(long = "peer-endpoint", value_delimiter = ',')]
    pub(crate) peer_endpoints: Vec<String>,
    #[arg(long = "client-token", value_delimiter = ',')]
    pub(crate) client_tokens: Vec<String>,
    #[arg(long = "worker-token", value_delimiter = ',')]
    pub(crate) worker_tokens: Vec<String>,
    #[arg(long = "relay-redis-url")]
    pub(crate) relay_redis_url: Option<String>,
}

fn bind_addr(host: &str, port: u16) -> Result<SocketAddr> {
    (host, port)
        .to_socket_addrs()
        .with_context(|| format!("resolve gateway address {host}:{port}"))?
        .next()
        .ok_or_else(|| anyhow::anyhow!("no gateway address resolved"))
}

pub(crate) async fn run(args: GatewayArgs) -> Result<()> {
    let peers = if args.peer_endpoints.is_empty() {
        std::env::var("ANYSERVE_PEER_ENDPOINTS")
            .ok()
            .map(|value| value.split(',').map(str::to_owned).collect::<Vec<_>>())
            .filter(|peers| !peers.is_empty())
            .ok_or_else(|| {
                anyhow::anyhow!("gateway requires --peer-endpoint or ANYSERVE_PEER_ENDPOINTS")
            })?
    } else {
        args.peer_endpoints
    };
    let relay_url = args
        .relay_redis_url
        .or_else(|| std::env::var("ANYSERVE_RELAY_REDIS_URL").ok());
    let relay = relay_url
        .as_deref()
        .map(|url| RedisRelay::open(url, "anyserve-relay", 4096))
        .transpose()
        .context("open gateway Redis relay")?
        .map(Arc::new);
    let gateway = GatewayService::with_relay(peers, relay)
        .map_err(|status| anyhow::anyhow!(status.message().to_owned()))?;
    let auth = Arc::new(AuthPolicy::new(args.client_tokens, args.worker_tokens));
    let (mut health_reporter, health_service) = health_reporter();
    health_reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    health_reporter
        .set_serving::<ClientServer<GatewayService>>()
        .await;
    health_reporter
        .set_serving::<WorkerServer<GatewayService>>()
        .await;
    let listener =
        tokio::net::TcpListener::bind(bind_addr(&args.grpc_host, args.grpc_port)?).await?;
    let addr = listener.local_addr()?;
    info!(%addr, "stateless gateway started");
    let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
        .map_err(|error| anyhow::anyhow!("configure gateway listener: {error}"))?;
    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    Server::builder()
        .layer(AuthLayer::new(auth.as_ref().clone()))
        .add_service(health_service)
        .add_service(
            ClientServer::new(gateway.clone())
                .max_decoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
                .max_encoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE),
        )
        .add_service(
            WorkerServer::new(gateway)
                .max_decoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE)
                .max_encoding_message_size(anyserve_proto::MAX_MESSAGE_SIZE),
        )
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await
        .context("run stateless gateway")
}
