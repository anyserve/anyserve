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
use futures::{Stream, StreamExt};
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response, Status, Streaming};

use crate::relay::RedisRelay;

type EventStream = Pin<Box<dyn Stream<Item = Result<pb::ExecutionEvent, Status>> + Send>>;
type ServerStream = Pin<Box<dyn Stream<Item = Result<pb::ServerMessage, Status>> + Send>>;
type AttemptStream = Pin<Box<dyn Stream<Item = Result<pb::AttemptDown, Status>> + Send>>;

#[derive(Clone)]
pub struct GatewayService {
    endpoints: Arc<Vec<String>>,
    next_endpoint: Arc<AtomicUsize>,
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
            watch_hub: Arc::new(WatchFanoutHub {
                streams: Mutex::new(HashMap::new()),
            }),
            relay,
        })
    }

    async fn client_at(&self, index: usize) -> Result<ClientClient<Channel>, Status> {
        let endpoint = self.endpoints[index].clone();
        let channel = Endpoint::from_shared(endpoint)
            .map_err(|error| {
                Status::unavailable(format!("invalid gateway peer endpoint: {error}"))
            })?
            .connect()
            .await
            .map_err(|error| Status::unavailable(format!("connect gateway peer: {error}")))?;
        Ok(ClientClient::new(channel))
    }

    fn next_index(&self, offset: usize) -> usize {
        (self.next_endpoint.fetch_add(1, Ordering::Relaxed) + offset) % self.endpoints.len()
    }

    fn peer_count(&self) -> usize {
        self.endpoints.len()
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
                        let mut client = gateway.client_at(gateway.next_index(0)).await?;
                        let response = client.watch(request).await?;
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

    async fn worker(&self) -> Result<WorkerClient<Channel>, Status> {
        let index = self.next_endpoint.fetch_add(1, Ordering::Relaxed) % self.endpoints.len();
        let endpoint = self.endpoints[index].clone();
        let channel = Endpoint::from_shared(endpoint)
            .map_err(|error| {
                Status::unavailable(format!("invalid gateway peer endpoint: {error}"))
            })?
            .connect()
            .await
            .map_err(|error| Status::unavailable(format!("connect gateway peer: {error}")))?;
        Ok(WorkerClient::new(channel))
    }
}

fn cloned_request<T: Clone>(request: &Request<T>) -> Request<T> {
    let mut cloned = Request::new(request.get_ref().clone());
    *cloned.metadata_mut() = request.metadata().clone();
    cloned
}

fn forward_stream<T: Send + 'static>(request: Request<Streaming<T>>) -> Request<ReceiverStream<T>> {
    let (metadata, extensions, mut inbound) = request.into_parts();
    let (tx, rx) = mpsc::channel(64);
    tokio::spawn(async move {
        while let Ok(Some(item)) = inbound.message().await {
            if tx.send(item).await.is_err() {
                break;
            }
        }
    });
    Request::from_parts(metadata, extensions, ReceiverStream::new(rx))
}

#[tonic::async_trait]
impl Client for GatewayService {
    type InvokeStream = EventStream;
    type WatchStream = EventStream;

    async fn submit(
        &self,
        request: Request<pb::SubmitRequest>,
    ) -> Result<Response<pb::SubmitResponse>, Status> {
        let mut last = None;
        for offset in 0..self.peer_count() {
            let mut client = match self.client_at(self.next_index(offset)).await {
                Ok(client) => client,
                Err(status) => {
                    last = Some(status);
                    continue;
                }
            };
            match client.submit(cloned_request(&request)).await {
                Ok(response) => return Ok(response),
                Err(status) if status.code() == tonic::Code::Unavailable => last = Some(status),
                Err(status) => return Err(status),
            }
        }
        Err(last.unwrap_or_else(|| Status::unavailable("all gateway peers failed")))
    }

    async fn invoke(
        &self,
        request: Request<Streaming<pb::InvokeRequest>>,
    ) -> Result<Response<Self::InvokeStream>, Status> {
        let mut client = self.client_at(self.next_index(0)).await?;
        let response = client.invoke(forward_stream(request)).await?;
        Ok(Response::new(Box::pin(
            response.into_inner().map(|item| item),
        )))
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
        let mut client = self.client_at(self.next_index(0)).await?;
        let response = client.watch(request).await?;
        Ok(Response::new(Box::pin(
            response.into_inner().map(|item| item),
        )))
    }

    async fn get_job(
        &self,
        request: Request<pb::GetJobRequest>,
    ) -> Result<Response<pb::Job>, Status> {
        let mut last = None;
        for offset in 0..self.peer_count() {
            let mut client = match self.client_at(self.next_index(offset)).await {
                Ok(client) => client,
                Err(status) => {
                    last = Some(status);
                    continue;
                }
            };
            match client.get_job(cloned_request(&request)).await {
                Ok(response) => return Ok(response),
                Err(status) if status.code() == tonic::Code::Unavailable => last = Some(status),
                Err(status) => return Err(status),
            }
        }
        Err(last.unwrap_or_else(|| Status::unavailable("all gateway peers failed")))
    }

    async fn cancel(
        &self,
        request: Request<pb::CancelRequest>,
    ) -> Result<Response<pb::Job>, Status> {
        let mut last = None;
        for offset in 0..self.peer_count() {
            let mut client = match self.client_at(self.next_index(offset)).await {
                Ok(client) => client,
                Err(status) => {
                    last = Some(status);
                    continue;
                }
            };
            match client.cancel(cloned_request(&request)).await {
                Ok(response) => return Ok(response),
                Err(status) if status.code() == tonic::Code::Unavailable => last = Some(status),
                Err(status) => return Err(status),
            }
        }
        Err(last.unwrap_or_else(|| Status::unavailable("all gateway peers failed")))
    }

    async fn list_jobs(
        &self,
        request: Request<pb::ListJobsRequest>,
    ) -> Result<Response<pb::ListJobsResponse>, Status> {
        let mut last = None;
        for offset in 0..self.peer_count() {
            let mut client = match self.client_at(self.next_index(offset)).await {
                Ok(client) => client,
                Err(status) => {
                    last = Some(status);
                    continue;
                }
            };
            match client.list_jobs(cloned_request(&request)).await {
                Ok(response) => return Ok(response),
                Err(status) if status.code() == tonic::Code::Unavailable => last = Some(status),
                Err(status) => return Err(status),
            }
        }
        Err(last.unwrap_or_else(|| Status::unavailable("all gateway peers failed")))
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
        let mut client = self.worker().await?;
        let response = client.session(forward_stream(request)).await?;
        Ok(Response::new(Box::pin(
            response.into_inner().map(|item| item),
        )))
    }

    async fn attempt(
        &self,
        request: Request<Streaming<pb::AttemptUp>>,
    ) -> Result<Response<Self::AttemptStream>, Status> {
        let mut client = self.worker().await?;
        let response = client.attempt(forward_stream(request)).await?;
        Ok(Response::new(Box::pin(
            response.into_inner().map(|item| item),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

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
}
