#![allow(
    clippy::result_large_err,
    reason = "tonic::Status is the transport error type"
)]
//! Stateless gRPC Gateway forwarding to one of the configured control-plane peers.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use anyserve_proto::v2::{
    self as pb, client_client::ClientClient, client_server::Client, worker_client::WorkerClient,
    worker_server::Worker,
};
use futures::Stream;
use tokio::sync::broadcast;
use tonic::transport::Channel;
use tonic::{Code, Request, Response, Status, Streaming};

use crate::grpc_forward::{self, ChannelPool};
use crate::relay::RedisRelay;

type EventStream = Pin<Box<dyn Stream<Item = Result<pb::ExecutionEvent, Status>> + Send>>;
type ServerStream = Pin<Box<dyn Stream<Item = Result<pb::ServerMessage, Status>> + Send>>;
type AttemptStream = Pin<Box<dyn Stream<Item = Result<pb::AttemptDown, Status>> + Send>>;

#[derive(Clone)]
pub struct GatewayService {
    endpoints: Arc<Vec<String>>,
    next_endpoint: Arc<AtomicUsize>,
    channels: ChannelPool,
    watch_hub: Arc<WatchFanoutHub>,
    relay: Option<Arc<RedisRelay>>,
}

struct WatchFanoutHub {
    streams: Mutex<HashMap<String, broadcast::Sender<Result<pb::ExecutionEvent, Status>>>>,
}

impl GatewayService {
    pub fn new(endpoints: Vec<String>) -> Result<Self, Status> {
        Self::with_relay(endpoints, None)
    }

    pub fn with_relay(
        endpoints: Vec<String>,
        relay: Option<Arc<RedisRelay>>,
    ) -> Result<Self, Status> {
        let endpoints = endpoints
            .into_iter()
            .map(|endpoint| endpoint.trim().trim_end_matches('/').to_owned())
            .filter(|endpoint| !endpoint.is_empty())
            .collect::<Vec<_>>();
        if endpoints.is_empty() {
            return Err(Status::invalid_argument(
                "gateway requires at least one peer endpoint",
            ));
        }
        Ok(Self {
            endpoints: Arc::new(endpoints),
            next_endpoint: Arc::new(AtomicUsize::new(0)),
            channels: ChannelPool::default(),
            watch_hub: Arc::new(WatchFanoutHub {
                streams: Mutex::new(HashMap::new()),
            }),
            relay,
        })
    }

    fn next_peer_endpoint(&self) -> String {
        let idx = self.next_endpoint.fetch_add(1, Ordering::Relaxed) % self.endpoints.len();
        self.endpoints[idx].clone()
    }

    async fn next_client(&self) -> Result<(String, ClientClient<Channel>), Status> {
        let endpoint = self.next_peer_endpoint();
        let channel = self
            .channels
            .get_or_connect(&endpoint, "gateway peer")
            .await?;
        Ok((endpoint, grpc_forward::client(channel)))
    }

    async fn next_worker(&self) -> Result<(String, WorkerClient<Channel>), Status> {
        let endpoint = self.next_peer_endpoint();
        let channel = self
            .channels
            .get_or_connect(&endpoint, "gateway peer")
            .await?;
        Ok((endpoint, grpc_forward::worker_client(channel)))
    }

    async fn call_unary<Req, Resp, F, Fut>(
        &self,
        request: Request<Req>,
        mut rpc: F,
    ) -> Result<Response<Resp>, Status>
    where
        Req: Clone,
        F: FnMut(ClientClient<Channel>, Request<Req>) -> Fut,
        Fut: std::future::Future<Output = Result<Response<Resp>, Status>>,
    {
        let count = self.endpoints.len();
        let start = self.next_endpoint.fetch_add(1, Ordering::Relaxed);
        let mut last = None;
        let mut request = Some(request);
        for offset in 0..count {
            let endpoint = &self.endpoints[(start + offset) % count];
            let channel = match self.channels.get_or_connect(endpoint, "gateway peer").await {
                Ok(channel) => channel,
                Err(status) => {
                    last = Some(status);
                    continue;
                }
            };
            let req = if offset + 1 == count {
                grpc_forward::strip_extensions(
                    request.take().expect("last attempt consumes request"),
                )
            } else {
                grpc_forward::clone_request(request.as_ref().expect("request present"))
            };
            match self
                .channels
                .finish(endpoint, rpc(grpc_forward::client(channel), req).await)
            {
                Ok(response) => return Ok(response),
                Err(status) if grpc_forward::is_transport_error(&status) => {
                    last = Some(if status.code() == Code::Unavailable {
                        status
                    } else {
                        Status::unavailable(status.message())
                    });
                }
                Err(status) => return Err(status),
            }
        }
        Err(last.unwrap_or_else(|| Status::unavailable("all gateway peers failed")))
    }

    async fn open_watch_fanout(
        &self,
        key: String,
        request: Request<pb::WatchRequest>,
    ) -> broadcast::Receiver<Result<pb::ExecutionEvent, Status>> {
        let (sender, receiver) = {
            let mut streams = self.watch_hub.streams.lock().expect("watch hub poisoned");
            if let Some(sender) = streams.get(&key) {
                (sender.clone(), sender.subscribe())
            } else {
                let (sender, receiver) = broadcast::channel(128);
                streams.insert(key.clone(), sender.clone());
                let gateway = self.clone();
                let hub = Arc::clone(&self.watch_hub);
                let publisher = sender.clone();
                let relay = self.relay.clone();
                tokio::spawn(async move {
                    let lock_token = match &relay {
                        Some(relay) => relay.try_acquire_lock(&key, 30_000).await.ok().flatten(),
                        None => None,
                    };
                    let result = async {
                        if let Some(relay) = relay.as_ref().filter(|_| lock_token.is_none()) {
                            let mut after = 0u64;
                            loop {
                                if publisher.receiver_count() == 0 {
                                    break;
                                }
                                let events = relay
                                    .read_proto_after(&key, after)
                                    .await
                                    .map_err(|error| Status::unavailable(error.to_string()))?
                                    .map_err(|error| match error {
                                        crate::relay::RelayReadError::CursorExpired { oldest } => {
                                            Status::out_of_range(format!(
                                                "gateway watch cursor expired at {oldest}"
                                            ))
                                        }
                                    })?;
                                if events.is_empty() {
                                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                                    continue;
                                }
                                for event in events {
                                    after = after.max(event.sequence);
                                    let finished = matches!(
                                        event.event,
                                        Some(pb::execution_event::Event::Finished(_))
                                    );
                                    let _ = publisher.send(Ok(event));
                                    if finished {
                                        return Ok::<(), Status>(());
                                    }
                                }
                            }
                            return Ok::<(), Status>(());
                        }
                        let (endpoint, mut client) = gateway.next_client().await?;
                        let response = gateway.channels.finish(
                            &endpoint,
                            client.watch(grpc_forward::strip_extensions(request)).await,
                        )?;
                        let mut events = response.into_inner();
                        while let Some(event) = events.message().await? {
                            if let Some(relay) = &relay {
                                let _ = relay.publish_proto(&key, &event).await;
                            }
                            let _ = publisher.send(Ok(event));
                        }
                        Ok::<(), Status>(())
                    }
                    .await;
                    if let Err(error) = result {
                        let _ = publisher.send(Err(error));
                    }
                    if let Ok(mut streams) = hub.streams.lock() {
                        streams.remove(&key);
                    }
                    if let (Some(relay), Some(token)) = (&relay, lock_token) {
                        let _ = relay.release_lock(&key, &token).await;
                    }
                });
                (sender, receiver)
            }
        };
        let _ = sender;
        receiver
    }
}

#[tonic::async_trait]
impl Client for GatewayService {
    type InvokeStream = EventStream;
    type WatchStream = EventStream;

    async fn submit(
        &self,
        request: Request<pb::SubmitRequest>,
    ) -> Result<Response<pb::SubmitResponse>, Status> {
        self.call_unary(request, |mut client, req| async move {
            client.submit(req).await
        })
        .await
    }

    async fn invoke(
        &self,
        request: Request<Streaming<pb::InvokeRequest>>,
    ) -> Result<Response<Self::InvokeStream>, Status> {
        let (endpoint, mut client) = self.next_client().await?;
        let response = self.channels.finish(
            &endpoint,
            client
                .invoke(grpc_forward::forward_stream(request, false))
                .await,
        )?;
        Ok(Response::new(Box::pin(response.into_inner())))
    }

    async fn watch(
        &self,
        request: Request<pb::WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        if request.get_ref().after_sequence == 0 {
            let key = request.get_ref().job_id.clone();
            let mut receiver = self.open_watch_fanout(key, request).await;
            let stream = async_stream::stream! {
                loop {
                    match receiver.recv().await {
                        Ok(item) => yield item,
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            yield Err(Status::out_of_range("gateway watch fanout cursor expired"));
                            break;
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            };
            return Ok(Response::new(Box::pin(stream)));
        }
        let (endpoint, mut client) = self.next_client().await?;
        let response = self.channels.finish(
            &endpoint,
            client.watch(grpc_forward::strip_extensions(request)).await,
        )?;
        Ok(Response::new(Box::pin(response.into_inner())))
    }

    async fn get_job(
        &self,
        request: Request<pb::GetJobRequest>,
    ) -> Result<Response<pb::Job>, Status> {
        self.call_unary(request, |mut client, req| async move {
            client.get_job(req).await
        })
        .await
    }

    async fn cancel(
        &self,
        request: Request<pb::CancelRequest>,
    ) -> Result<Response<pb::Job>, Status> {
        self.call_unary(request, |mut client, req| async move {
            client.cancel(req).await
        })
        .await
    }

    async fn list_jobs(
        &self,
        request: Request<pb::ListJobsRequest>,
    ) -> Result<Response<pb::ListJobsResponse>, Status> {
        self.call_unary(request, |mut client, req| async move {
            client.list_jobs(req).await
        })
        .await
    }
}

#[tonic::async_trait]
impl Worker for GatewayService {
    type SessionStream = ServerStream;
    type AttemptStream = AttemptStream;

    async fn session(
        &self,
        request: Request<Streaming<pb::WorkerMessage>>,
    ) -> Result<Response<Self::SessionStream>, Status> {
        let (endpoint, mut client) = self.next_worker().await?;
        let response = self.channels.finish(
            &endpoint,
            client
                .session(grpc_forward::forward_stream(request, false))
                .await,
        )?;
        Ok(Response::new(Box::pin(response.into_inner())))
    }

    async fn attempt(
        &self,
        request: Request<Streaming<pb::AttemptUp>>,
    ) -> Result<Response<Self::AttemptStream>, Status> {
        let (endpoint, mut client) = self.next_worker().await?;
        let response = self.channels.finish(
            &endpoint,
            client
                .attempt(grpc_forward::forward_stream(request, false))
                .await,
        )?;
        Ok(Response::new(Box::pin(response.into_inner())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client_service::ClientGrpcService;
    use crate::runtime::{Runtime, api::RuntimeConfig};
    use anyserve_proto::v2::client_server::ClientServer;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::Server;

    #[tokio::test]
    async fn unary_gateway_retries_all_unavailable_peers() {
        let gateway = GatewayService::new(vec![
            "http://127.0.0.1:1".into(),
            "http://127.0.0.1:2".into(),
        ])
        .unwrap();
        let error = gateway
            .get_job(Request::new(pb::GetJobRequest {
                job_id: "job".into(),
                include_outputs: false,
            }))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
    }

    #[tokio::test]
    async fn gateway_fails_over_to_live_peer_and_reuses_channel_for_unary_and_streaming() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let control_task = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(ClientServer::new(ClientGrpcService::new(runtime)))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });

        let gateway =
            GatewayService::new(vec!["http://127.0.0.1:1".into(), endpoint.clone()]).unwrap();
        let spec = pb::JobSpec {
            demand: Some(pb::Demand {
                interface: "gw.test.v1".into(),
                ..Default::default()
            }),
            policy: Some(pb::ExecutionPolicy {
                durability: pb::Durability::Ephemeral as i32,
                ..Default::default()
            }),
            ..Default::default()
        };

        let submitted = gateway
            .submit(Request::new(pb::SubmitRequest {
                job_id: "gw-job-1".into(),
                spec: Some(spec.clone()),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(submitted.created);

        let fetched = gateway
            .get_job(Request::new(pb::GetJobRequest {
                job_id: "gw-job-1".into(),
                include_outputs: false,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(fetched.job_id, "gw-job-1");

        // Verify direct `InboundForwardStream` over a real tonic gRPC gateway server.
        let single_gw = GatewayService::new(vec![endpoint]).unwrap();
        let gw_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gw_endpoint = format!("http://{}", gw_listener.local_addr().unwrap());
        let gw_task = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(ClientServer::new(single_gw))
                .serve_with_incoming(TcpListenerStream::new(gw_listener))
                .await;
        });

        let channel = tonic::transport::Endpoint::from_shared(gw_endpoint)
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = ClientClient::new(channel);
        let invoke_req = pb::InvokeRequest {
            msg: Some(pb::invoke_request::Msg::Start(pb::InvokeStart {
                spec: Some(spec),
                streaming_input: false,
            })),
        };
        let mut stream = client
            .invoke(tokio_stream::iter([invoke_req]))
            .await
            .unwrap()
            .into_inner();
        let first = stream.message().await.unwrap().unwrap();
        assert!(matches!(
            first.event,
            Some(pb::execution_event::Event::Accepted(_))
        ));

        gw_task.abort();
        control_task.abort();
    }
}
