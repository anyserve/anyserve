use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::sync::mpsc;
use tokio_stream::{Stream, StreamExt};
use tonic::{Status, Streaming};

use super::v2;

/// Unified streaming handle supporting both HTTP/2 gRPC and WebSocket framed streams.
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "RpcStream wraps tonic::Streaming directly without extra allocation"
)]
pub enum RpcStream<T> {
    Grpc(Streaming<T>),
    Ws(mpsc::Receiver<Result<T, Status>>),
}

impl<T> RpcStream<T> {
    pub async fn message(&mut self) -> Result<Option<T>, Status> {
        match self {
            Self::Grpc(stream) => stream.message().await,
            Self::Ws(rx) => rx.recv().await.transpose(),
        }
    }
}

impl<T> Stream for RpcStream<T> {
    type Item = Result<T, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.get_mut() {
            Self::Grpc(stream) => Pin::new(stream).poll_next(cx),
            Self::Ws(rx) => rx.poll_recv(cx),
        }
    }
}

/// Execution events whose terminal event is returned only after response EOF,
/// so breaking on `Finished` safely releases HTTP/2 trailers without `RST_STREAM`.
#[derive(Debug)]
pub struct ExecutionEvents {
    stream: RpcStream<v2::ExecutionEvent>,
    terminal: Option<v2::ExecutionEvent>,
    ended: bool,
}

impl ExecutionEvents {
    pub(crate) fn new(stream: RpcStream<v2::ExecutionEvent>) -> Self {
        Self {
            stream,
            terminal: None,
            ended: false,
        }
    }

    pub async fn message(&mut self) -> Result<Option<v2::ExecutionEvent>, Status> {
        self.next().await.transpose()
    }
}

impl Stream for ExecutionEvents {
    type Item = Result<v2::ExecutionEvent, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.ended {
            return Poll::Ready(None);
        }
        loop {
            match Pin::new(&mut this.stream).poll_next(cx) {
                Poll::Ready(Some(Ok(event))) => {
                    if this.terminal.is_some() {
                        this.ended = true;
                        this.terminal = None;
                        return Poll::Ready(Some(Err(Status::internal(
                            "event received after Finished",
                        ))));
                    }
                    if matches!(event.event, Some(v2::execution_event::Event::Finished(_))) {
                        this.terminal = Some(event);
                    } else {
                        return Poll::Ready(Some(Ok(event)));
                    }
                }
                Poll::Ready(Some(Err(status))) => {
                    this.ended = true;
                    this.terminal = None;
                    return Poll::Ready(Some(Err(status)));
                }
                Poll::Ready(None) => {
                    this.ended = true;
                    return Poll::Ready(this.terminal.take().map(Ok));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::sync::{Notify, mpsc};
    use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
    use tonic::{Request, Response};

    use super::*;
    use crate::execution::ExecutionClient;

    #[derive(Clone, Default)]
    struct MockEventsService {
        live: bool,
        gate: Option<Arc<Notify>>,
        trailer_error: bool,
        dropped: Arc<Notify>,
    }

    fn ev(kind: v2::execution_event::Event) -> v2::ExecutionEvent {
        v2::ExecutionEvent {
            job_id: "test".into(),
            event: Some(kind),
            ..Default::default()
        }
    }

    impl MockEventsService {
        fn stream(&self) -> ReceiverStream<Result<v2::ExecutionEvent, Status>> {
            let (tx, rx) = mpsc::channel(3);
            let _ = tx.try_send(Ok(ev(v2::execution_event::Event::Accepted(
                v2::Accepted {},
            ))));
            if self.live {
                let dropped = self.dropped.clone();
                tokio::spawn(async move {
                    while tx
                        .send(Ok(ev(v2::execution_event::Event::Output(
                            v2::Output::default(),
                        ))))
                        .await
                        .is_ok()
                    {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    dropped.notify_one();
                });
            } else {
                let _ = tx.try_send(Ok(ev(v2::execution_event::Event::Finished(
                    v2::ExecutionFinished {
                        state: v2::JobState::Succeeded as i32,
                        ..Default::default()
                    },
                ))));
                if let Some(gate) = self.gate.clone() {
                    let trailer_error = self.trailer_error;
                    tokio::spawn(async move {
                        gate.notified().await;
                        if trailer_error {
                            let _ = tx.send(Err(Status::unavailable("trailer failure"))).await;
                        }
                    });
                }
            }
            ReceiverStream::new(rx)
        }
    }

    #[tonic::async_trait]
    impl v2::client_server::Client for MockEventsService {
        type InvokeStream = ReceiverStream<Result<v2::ExecutionEvent, Status>>;
        type WatchStream = Self::InvokeStream;
        async fn invoke(
            &self,
            req: Request<Streaming<v2::InvokeRequest>>,
        ) -> Result<Response<Self::InvokeStream>, Status> {
            let mut input = req.into_inner();
            assert!(input.message().await?.is_some());
            tokio::spawn(async move { while let Ok(Some(_)) = input.message().await {} });
            Ok(Response::new(self.stream()))
        }
        async fn watch(
            &self,
            _: Request<v2::WatchRequest>,
        ) -> Result<Response<Self::WatchStream>, Status> {
            Ok(Response::new(self.stream()))
        }
        async fn submit(
            &self,
            _: Request<v2::SubmitRequest>,
        ) -> Result<Response<v2::SubmitResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn get_job(
            &self,
            _: Request<v2::GetJobRequest>,
        ) -> Result<Response<v2::Job>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn cancel(&self, _: Request<v2::CancelRequest>) -> Result<Response<v2::Job>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn list_jobs(
            &self,
            _: Request<v2::ListJobsRequest>,
        ) -> Result<Response<v2::ListJobsResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
    }

    async fn start(svc: MockEventsService) -> (ExecutionClient, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(v2::client_server::ClientServer::new(svc))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        (
            ExecutionClient::connect_with_token(&url, None)
                .await
                .unwrap(),
            task,
        )
    }

    #[tokio::test]
    async fn finished_drains_eof_propagates_trailer_errors_and_drops_live_streams() {
        // 1. Finished waits for response EOF before returning.
        let gate = Arc::new(Notify::new());
        let (mut client, srv) = start(MockEventsService {
            gate: Some(gate.clone()),
            ..Default::default()
        })
        .await;
        let mut events = client.invoke(Default::default()).await.unwrap();
        assert!(matches!(
            events.message().await.unwrap().unwrap().event,
            Some(v2::execution_event::Event::Accepted(_))
        ));
        let next = events.message();
        tokio::pin!(next);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut next)
                .await
                .is_err()
        );
        gate.notify_one();
        assert!(matches!(
            next.await.unwrap().unwrap().event,
            Some(v2::execution_event::Event::Finished(_))
        ));
        srv.abort();

        // 2. Trailer error supersedes buffered Finished.
        let gate = Arc::new(Notify::new());
        let (mut client, srv) = start(MockEventsService {
            gate: Some(gate.clone()),
            trailer_error: true,
            ..Default::default()
        })
        .await;
        let mut events = client.watch("test", 0).await.unwrap();
        events.message().await.unwrap().unwrap();
        gate.notify_one();
        assert_eq!(
            events.message().await.unwrap_err().code(),
            tonic::Code::Unavailable
        );
        assert!(events.message().await.unwrap().is_none());
        srv.abort();

        // 3. Dropping a live stream cancels server producer promptly.
        let dropped = Arc::new(Notify::new());
        let (mut client, srv) = start(MockEventsService {
            live: true,
            dropped: dropped.clone(),
            ..Default::default()
        })
        .await;
        let inv = client.invoke_stream(Default::default()).await.unwrap();
        let mut events = inv.events;
        events.message().await.unwrap().unwrap();
        drop(inv.input);
        drop(events);
        tokio::time::timeout(Duration::from_secs(2), dropped.notified())
            .await
            .expect("live stream not cancelled on drop");
        srv.abort();

        // 4. Repeated Finished + drop stays healthy past h2's 1024 reset threshold (both message & Stream readers).
        let (mut client, srv) = start(MockEventsService::default()).await;
        for i in 0..1100 {
            let mut events = if i % 2 == 0 {
                client.invoke(Default::default()).await.unwrap()
            } else {
                client.watch("test", 0).await.unwrap()
            };
            while let Some(ev) = if i % 4 < 2 {
                events.message().await.unwrap()
            } else {
                events.next().await.transpose().unwrap()
            } {
                if matches!(ev.event, Some(v2::execution_event::Event::Finished(_))) {
                    break;
                }
            }
        }
        srv.abort();
    }
}
