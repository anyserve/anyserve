#![allow(
    clippy::result_large_err,
    reason = "tonic::Status is the transport error type"
)]
//! Stateless gRPC Gateway forwarding to configured control-plane peers.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ahash::AHashMap;
use anyserve_proto::v2::{
    self as pb, client_client::ClientClient, client_server::Client, worker_server::Worker,
};
use futures::Stream;
use parking_lot::Mutex;
use tokio::sync::broadcast;
use tonic::transport::Channel;
use tonic::{Code, Request, Response, Status, Streaming};

use crate::grpc_forward::{self, ChannelPool};
use crate::relay::{RedisRelay, RelayReadError};

type EventStream = Pin<Box<dyn Stream<Item = Result<pb::ExecutionEvent, Status>> + Send>>;
type ServerStream = Pin<Box<dyn Stream<Item = Result<pb::ServerMessage, Status>> + Send>>;
type AttemptStream = Pin<Box<dyn Stream<Item = Result<pb::AttemptDown, Status>> + Send>>;
type WatchMap = AHashMap<String, broadcast::Sender<Result<pb::ExecutionEvent, Status>>>;

#[derive(Clone)]
pub struct GatewayService {
    endpoints: Arc<Vec<String>>,
    next_endpoint: Arc<AtomicUsize>,
    channels: ChannelPool,
    watch_streams: Arc<Mutex<WatchMap>>,
    relay: Option<Arc<RedisRelay>>,
}

impl GatewayService {
    pub fn new(endpoints: Vec<String>) -> Result<Self, Status> {
        Self::with_relay(endpoints, None)
    }

    pub fn with_relay(
        endpoints: Vec<String>,
        relay: Option<Arc<RedisRelay>>,
    ) -> Result<Self, Status> {
        let endpoints: Vec<String> = endpoints
            .into_iter()
            .map(|e| e.trim().trim_end_matches('/').to_owned())
            .filter(|e| !e.is_empty())
            .collect();
        if endpoints.is_empty() {
            return Err(Status::invalid_argument(
                "gateway requires at least one peer endpoint",
            ));
        }
        Ok(Self {
            endpoints: Arc::new(endpoints),
            next_endpoint: Arc::new(AtomicUsize::new(0)),
            channels: ChannelPool::default(),
            watch_streams: Arc::new(Mutex::new(AHashMap::new())),
            relay,
        })
    }

    async fn next_channel(&self) -> Result<(String, Channel), Status> {
        let idx = self.next_endpoint.fetch_add(1, Ordering::Relaxed) % self.endpoints.len();
        let endpoint = self.endpoints[idx].clone();
        let channel = self
            .channels
            .get_or_connect(&endpoint, "gateway peer")
            .await?;
        Ok((endpoint, channel))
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
                grpc_forward::strip_extensions(request.take().expect("last attempt"))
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

    fn open_watch_fanout(
        &self,
        key: String,
        request: Request<pb::WatchRequest>,
    ) -> broadcast::Receiver<Result<pb::ExecutionEvent, Status>> {
        let mut streams = self.watch_streams.lock();
        if let Some(sender) = streams.get(&key) {
            return sender.subscribe();
        }
        let (sender, receiver) = broadcast::channel(128);
        streams.insert(key.clone(), sender.clone());
        let gateway = self.clone();
        let relay = self.relay.clone();
        tokio::spawn(async move {
            let lock_token = match &relay {
                Some(r) => r.try_acquire_lock(&key, 30_000).await.ok().flatten(),
                None => None,
            };
            let result = async {
                if let Some(relay) = relay.as_ref().filter(|_| lock_token.is_none()) {
                    let mut after = 0u64;
                    while sender.receiver_count() > 0 {
                        let events = relay
                            .read_proto_after(&key, after)
                            .await
                            .map_err(|e| Status::unavailable(e.to_string()))?
                            .map_err(|RelayReadError::CursorExpired { oldest }| {
                                Status::out_of_range(format!(
                                    "gateway watch cursor expired at {oldest}"
                                ))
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
                            let _ = sender.send(Ok(event));
                            if finished {
                                return Ok::<(), Status>(());
                            }
                        }
                    }
                    return Ok::<(), Status>(());
                }
                let (endpoint, channel) = gateway.next_channel().await?;
                let response = gateway.channels.finish(
                    &endpoint,
                    grpc_forward::client(channel)
                        .watch(grpc_forward::strip_extensions(request))
                        .await,
                )?;
                let mut events = response.into_inner();
                while let Some(event) = events.message().await? {
                    if let Some(relay) = &relay {
                        let _ = relay.publish_proto(&key, &event).await;
                    }
                    let _ = sender.send(Ok(event));
                }
                Ok::<(), Status>(())
            }
            .await;
            if let Err(error) = result {
                let _ = sender.send(Err(error));
            }
            gateway.watch_streams.lock().remove(&key);
            if let (Some(relay), Some(token)) = (&relay, lock_token) {
                let _ = relay.release_lock(&key, &token).await;
            }
        });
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
        self.call_unary(request, |mut c, r| async move { c.submit(r).await })
            .await
    }

    async fn invoke(
        &self,
        request: Request<Streaming<pb::InvokeRequest>>,
    ) -> Result<Response<Self::InvokeStream>, Status> {
        let (endpoint, channel) = self.next_channel().await?;
        let resp = self.channels.finish(
            &endpoint,
            grpc_forward::client(channel)
                .invoke(grpc_forward::forward_stream(request, false))
                .await,
        )?;
        Ok(Response::new(Box::pin(resp.into_inner())))
    }

    async fn watch(
        &self,
        request: Request<pb::WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        if request.get_ref().after_sequence == 0 {
            let key = request.get_ref().job_id.clone();
            let mut receiver = self.open_watch_fanout(key, request);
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
        let (endpoint, channel) = self.next_channel().await?;
        let resp = self.channels.finish(
            &endpoint,
            grpc_forward::client(channel)
                .watch(grpc_forward::strip_extensions(request))
                .await,
        )?;
        Ok(Response::new(Box::pin(resp.into_inner())))
    }

    async fn get_job(
        &self,
        request: Request<pb::GetJobRequest>,
    ) -> Result<Response<pb::Job>, Status> {
        self.call_unary(request, |mut c, r| async move { c.get_job(r).await })
            .await
    }

    async fn cancel(
        &self,
        request: Request<pb::CancelRequest>,
    ) -> Result<Response<pb::Job>, Status> {
        self.call_unary(request, |mut c, r| async move { c.cancel(r).await })
            .await
    }

    async fn list_jobs(
        &self,
        request: Request<pb::ListJobsRequest>,
    ) -> Result<Response<pb::ListJobsResponse>, Status> {
        self.call_unary(request, |mut c, r| async move { c.list_jobs(r).await })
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
        let (endpoint, channel) = self.next_channel().await?;
        let resp = self.channels.finish(
            &endpoint,
            grpc_forward::worker_client(channel)
                .session(grpc_forward::forward_stream(request, false))
                .await,
        )?;
        Ok(Response::new(Box::pin(resp.into_inner())))
    }

    async fn attempt(
        &self,
        request: Request<Streaming<pb::AttemptUp>>,
    ) -> Result<Response<Self::AttemptStream>, Status> {
        let (endpoint, channel) = self.next_channel().await?;
        let resp = self.channels.finish(
            &endpoint,
            grpc_forward::worker_client(channel)
                .attempt(grpc_forward::forward_stream(request, false))
                .await,
        )?;
        Ok(Response::new(Box::pin(resp.into_inner())))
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
    async fn gateway_fails_over_and_reports_unavailable_when_all_peers_down() {
        let dead = GatewayService::new(vec!["http://127.0.0.1:1".into()]).unwrap();
        assert_eq!(
            dead.get_job(Request::new(pb::GetJobRequest {
                job_id: "job".into(),
                include_outputs: false,
            }))
            .await
            .unwrap_err()
            .code(),
            Code::Unavailable
        );

        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(ClientServer::new(ClientGrpcService::new(runtime)))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });

        let gateway = GatewayService::new(vec!["http://127.0.0.1:1".into(), endpoint]).unwrap();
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
                spec: Some(spec),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(submitted.created);
        assert_eq!(
            gateway
                .get_job(Request::new(pb::GetJobRequest {
                    job_id: "gw-job-1".into(),
                    include_outputs: false,
                }))
                .await
                .unwrap()
                .into_inner()
                .job_id,
            "gw-job-1"
        );
        task.abort();
    }
}
