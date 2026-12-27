#![allow(
    clippy::result_large_err,
    reason = "HTTP+WS transport preserves typed tonic statuses"
)]
//! HTTP unary + WebSocket streaming transport for `ws://` and `wss://` endpoints.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use anyserve_proto::wire::{
    GRPC_CODE_HEADER, NAMESPACE_HEADER, OCTET_STREAM_CONTENT_TYPE, PROTOBUF_CONTENT_TYPE,
    RPC_CLIENT_EXECUTE_PATH, WS_CLIENT_INVOKE_PATH, WS_CLIENT_WATCH_PATH, WS_ERR_TAG,
    WS_MAX_FRAME_SIZE, WS_MSG_TAG, WS_WORKER_ATTEMPT_PATH, WS_WORKER_SESSION_PATH,
    http_status_to_grpc_code,
};
use futures::{SinkExt, StreamExt};
use prost::Message as ProstMessage;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};
use tonic::{Code, Status};

use crate::BearerAuth;
use crate::execution::{ExecutionEvents, Invocation, RpcStream, v2};

const STREAM_CHANNEL_CAPACITY: usize = 64;
const OUTBOUND_BURST: usize = 64;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const CLOSE_TIMEOUT: Duration = Duration::from_millis(250);

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[derive(Debug)]
pub(crate) enum ExecuteError {
    Retryable(Status),
    Fatal(Status),
}

#[derive(Clone, Default)]
pub(crate) struct WsHeaders {
    auth: Option<http::HeaderValue>,
    namespace: Option<http::HeaderValue>,
}

impl WsHeaders {
    pub(crate) fn from_auth(auth: &BearerAuth) -> Result<Self> {
        let parse = |val: Option<&str>, label: &str| {
            val.map(|v| http::HeaderValue::from_str(v).with_context(|| format!("invalid {label}")))
                .transpose()
        };
        Ok(Self {
            auth: parse(auth.authorization_header(), "authorization")?,
            namespace: parse(auth.namespace_header(), "namespace")?,
        })
    }

    fn apply(&self, headers: &mut http::HeaderMap) {
        if let Some(auth) = &self.auth {
            headers.insert(http::header::AUTHORIZATION, auth.clone());
        }
        if let Some(ns) = &self.namespace {
            headers.insert(
                http::header::HeaderName::from_static(NAMESPACE_HEADER),
                ns.clone(),
            );
        }
    }
}

pub(crate) struct WsEndpoint {
    ws_base: String,
    headers: WsHeaders,
}

impl WsEndpoint {
    pub(crate) fn new(ws_endpoint: &str, headers: WsHeaders) -> Self {
        Self {
            ws_base: ws_endpoint.trim_end_matches('/').to_owned(),
            headers,
        }
    }
}

struct HttpWsInner {
    http_base: String,
    ws: WsEndpoint,
    http: reqwest::Client,
}

#[derive(Clone)]
pub(crate) struct HttpWsClient {
    inner: Arc<HttpWsInner>,
}

impl HttpWsClient {
    pub(crate) fn new(
        ws_endpoint: &str,
        headers: WsHeaders,
        http: reqwest::Client,
    ) -> Result<Self> {
        let ws = WsEndpoint::new(ws_endpoint, headers);
        let http_base = ws_to_http_base(&ws.ws_base)?;
        Ok(Self {
            inner: Arc::new(HttpWsInner {
                http_base,
                ws,
                http,
            }),
        })
    }

    async fn post_proto<Req: ProstMessage>(
        &self,
        path: &str,
        req: &Req,
    ) -> Result<reqwest::Response, reqwest::Error> {
        self.inner
            .http
            .post(format!("{}{path}", self.inner.http_base))
            .body(req.encode_to_vec())
            .send()
            .await
    }

    pub(crate) async fn unary<Req, Resp>(&self, path: &str, req: &Req) -> Result<Resp, Status>
    where
        Req: ProstMessage,
        Resp: ProstMessage + Default,
    {
        let resp = self
            .post_proto(path, req)
            .await
            .map_err(map_reqwest_error)?;
        let status = resp.status();
        let code = (!status.is_success()).then(|| explicit_grpc_code(resp.headers()));
        let body = resp.bytes().await.map_err(map_reqwest_error)?;
        if let Some(code) = code {
            return Err(status_from_code_and_body(status, code, &body));
        }
        Resp::decode(body)
            .map_err(|err| Status::internal(format!("decode protobuf response from {path}: {err}")))
    }

    pub(crate) async fn execute(
        &self,
        start: &v2::InvokeStart,
    ) -> Result<v2::ExecutionEvent, ExecuteError> {
        let resp = self
            .post_proto(RPC_CLIENT_EXECUTE_PATH, start)
            .await
            .map_err(|err| {
                let connect = err.is_connect();
                let status = map_reqwest_error(err);
                if connect {
                    ExecuteError::Retryable(status)
                } else {
                    ExecuteError::Fatal(status)
                }
            })?;
        let status = resp.status();
        let explicit_code = explicit_grpc_code(resp.headers());
        let is_proto = is_protobuf_content_type(resp.headers());
        let body = resp
            .bytes()
            .await
            .map_err(|err| ExecuteError::Fatal(map_reqwest_error(err)))?;
        if !status.is_success() {
            let grpc = status_from_code_and_body(status, explicit_code, &body);
            let retryable = explicit_code == Some(Code::Unavailable)
                && !grpc
                    .message()
                    .contains("execution ended without a terminal event");
            return Err(if retryable {
                ExecuteError::Retryable(grpc)
            } else {
                ExecuteError::Fatal(grpc)
            });
        }
        if !is_proto || body.is_empty() {
            return Err(ExecuteError::Fatal(Status::internal(
                "unexpected empty or non-protobuf response from /rpc/v2/client/execute",
            )));
        }
        let event = v2::ExecutionEvent::decode(body).map_err(|err| {
            ExecuteError::Fatal(Status::internal(format!(
                "decode protobuf response from /rpc/v2/client/execute: {err}"
            )))
        })?;
        if !matches!(event.event, Some(v2::execution_event::Event::Finished(_))) {
            return Err(ExecuteError::Fatal(Status::internal(
                "response from /rpc/v2/client/execute missing terminal Finished event",
            )));
        }
        Ok(event)
    }

    pub(crate) async fn invoke(&self, start: v2::InvokeRequest) -> Result<ExecutionEvents, Status> {
        let rx = open_ws_stream::<_, v2::InvokeRequest, _>(
            &self.inner.ws,
            WS_CLIENT_INVOKE_PATH,
            &start,
            None,
            false,
        )
        .await?;
        Ok(ExecutionEvents::new(RpcStream::Ws(rx)))
    }

    pub(crate) async fn invoke_stream(
        &self,
        start: v2::InvokeRequest,
        send_queue: usize,
    ) -> Result<Invocation, Status> {
        let (input, input_rx) = mpsc::channel(send_queue);
        let rx = open_ws_stream(
            &self.inner.ws,
            WS_CLIENT_INVOKE_PATH,
            &start,
            Some(input_rx),
            false,
        )
        .await?;
        Ok(Invocation {
            input,
            events: ExecutionEvents::new(RpcStream::Ws(rx)),
        })
    }

    pub(crate) async fn watch(&self, req: v2::WatchRequest) -> Result<ExecutionEvents, Status> {
        let rx = open_ws_stream::<_, v2::WatchRequest, _>(
            &self.inner.ws,
            WS_CLIENT_WATCH_PATH,
            &req,
            None,
            false,
        )
        .await?;
        Ok(ExecutionEvents::new(RpcStream::Ws(rx)))
    }
}

pub(crate) fn build_http_client(ws_headers: &WsHeaders) -> Result<reqwest::Client> {
    let mut headers = http::HeaderMap::new();
    headers.insert(
        reqwest::header::CONTENT_TYPE,
        http::HeaderValue::from_static(PROTOBUF_CONTENT_TYPE),
    );
    ws_headers.apply(&mut headers);
    reqwest::Client::builder()
        .default_headers(headers)
        .connect_timeout(CONNECT_TIMEOUT)
        .tcp_nodelay(true)
        .tcp_keepalive(Some(Duration::from_secs(20)))
        .tcp_keepalive_interval(Some(Duration::from_secs(20)))
        .build()
        .context("build anyserve HTTP client")
}

/// Fails fast when the endpoint is unreachable; skipped when proxy env vars are set.
pub(crate) async fn probe_tcp(endpoint: &str) -> Result<()> {
    const PROXY_VARS: [&str; 6] = [
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
    ];
    if PROXY_VARS
        .iter()
        .any(|k| std::env::var(k).is_ok_and(|v| !v.trim().is_empty()))
    {
        return Ok(());
    }
    let uri: http::Uri = endpoint
        .parse()
        .with_context(|| format!("parse anyserve endpoint '{endpoint}'"))?;
    let authority = uri
        .authority()
        .ok_or_else(|| anyhow!("anyserve endpoint '{endpoint}' is missing an authority"))?;
    let default_port = if uri
        .scheme_str()
        .is_some_and(|s| s.eq_ignore_ascii_case("wss") || s.eq_ignore_ascii_case("https"))
    {
        443
    } else {
        80
    };
    let addr = format!(
        "{}:{}",
        authority.host(),
        authority.port_u16().unwrap_or(default_port)
    );
    tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&addr))
        .await
        .with_context(|| format!("connect timeout probing '{endpoint}'"))?
        .with_context(|| format!("connect anyserve endpoint '{endpoint}'"))?;
    Ok(())
}

pub(crate) async fn open_worker_session(
    ws: &WsEndpoint,
    hello: &v2::Hello,
    send_queue: usize,
) -> Result<
    (
        mpsc::Sender<v2::WorkerMessage>,
        mpsc::Receiver<Result<v2::ServerMessage, Status>>,
    ),
    Status,
> {
    let (tx, rx) = mpsc::channel(send_queue);
    let init = v2::WorkerMessage {
        msg: Some(v2::worker_message::Msg::Hello(hello.clone())),
    };
    let down = open_ws_stream(ws, WS_WORKER_SESSION_PATH, &init, Some(rx), true).await?;
    Ok((tx, down))
}

pub(crate) async fn open_worker_attempt(
    ws: &WsEndpoint,
    open: v2::AttemptOpen,
    send_queue: usize,
) -> Result<
    (
        mpsc::Sender<v2::AttemptUp>,
        mpsc::Receiver<Result<v2::AttemptDown, Status>>,
    ),
    Status,
> {
    let (tx, rx) = mpsc::channel(send_queue);
    let init = v2::AttemptUp {
        msg: Some(v2::attempt_up::Msg::Open(open)),
    };
    let down = open_ws_stream(ws, WS_WORKER_ATTEMPT_PATH, &init, Some(rx), false).await?;
    Ok((tx, down))
}

fn ws_to_http_base(ws_base: &str) -> Result<String> {
    if ws_base
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case("wss://"))
    {
        Ok(format!("https://{}", &ws_base[6..]))
    } else if ws_base
        .get(..5)
        .is_some_and(|p| p.eq_ignore_ascii_case("ws://"))
    {
        Ok(format!("http://{}", &ws_base[5..]))
    } else {
        Err(anyhow!(
            "expected ws:// or wss:// endpoint, got '{ws_base}'"
        ))
    }
}

async fn open_ws_stream<Init, Up, Down>(
    ws_ep: &WsEndpoint,
    path: &str,
    initial: &Init,
    outbound: Option<mpsc::Receiver<Up>>,
    close_on_outbound_end: bool,
) -> Result<mpsc::Receiver<Result<Down, Status>>, Status>
where
    Init: ProstMessage,
    Up: ProstMessage + Send + 'static,
    Down: ProstMessage + Default + Send + 'static,
{
    let mut request = format!("{}{path}", ws_ep.ws_base)
        .into_client_request()
        .map_err(|err| Status::invalid_argument(format!("invalid websocket URL: {err}")))?;
    ws_ep.headers.apply(request.headers_mut());
    let cfg = WebSocketConfig {
        max_frame_size: Some(WS_MAX_FRAME_SIZE),
        max_message_size: Some(anyserve_proto::MAX_MESSAGE_SIZE),
        ..WebSocketConfig::default()
    };
    let (mut ws, _) = tokio::time::timeout(
        CONNECT_TIMEOUT,
        connect_async_with_config(request, Some(cfg), true),
    )
    .await
    .map_err(|_| Status::unavailable(format!("websocket connect timeout to {path}")))?
    .map_err(map_ws_connect_error)?;

    ws.send(Message::Binary(initial.encode_to_vec()))
        .await
        .map_err(|err| {
            Status::unavailable(format!("send initial websocket frame to {path}: {err}"))
        })?;
    let (down_tx, down_rx) = mpsc::channel(STREAM_CHANNEL_CAPACITY);
    tokio::spawn(run_ws_pump::<Up, Down>(
        ws,
        outbound,
        down_tx,
        close_on_outbound_end,
    ));
    Ok(down_rx)
}

async fn run_ws_pump<Up, Down>(
    ws: WsStream,
    mut outbound: Option<mpsc::Receiver<Up>>,
    down_tx: mpsc::Sender<Result<Down, Status>>,
    close_on_outbound_end: bool,
) where
    Up: ProstMessage + Send + 'static,
    Down: ProstMessage + Default + Send + 'static,
{
    let (mut ws_tx, mut ws_rx) = ws.split();
    let mut send_close = false;
    loop {
        tokio::select! {
            _ = down_tx.closed() => { send_close = true; break; }
            maybe_up = async {
                match outbound.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            }, if outbound.is_some() => {
                let ended = match maybe_up {
                    Some(first) => match send_outbound_burst(&mut ws_tx, first, &mut outbound).await {
                        Ok(ended) => ended,
                        Err(err) => {
                            let _ = down_tx.send(Err(map_ws_stream_error(err))).await;
                            break;
                        }
                    },
                    None => true,
                };
                if ended {
                    outbound = None;
                    if close_on_outbound_end {
                        send_close = true;
                        break;
                    }
                }
            }
            maybe_frame = ws_rx.next() => match maybe_frame {
                Some(Ok(Message::Binary(data))) => match decode_envelope::<Down>(bytes::Bytes::from(data)) {
                    Ok(msg) => if down_tx.send(Ok(msg)).await.is_err() { send_close = true; break; },
                    Err(status) => { let _ = down_tx.send(Err(status)).await; break; }
                },
                Some(Ok(Message::Ping(_))) => { let _ = ws_tx.flush().await; }
                Some(Ok(Message::Pong(_) | Message::Frame(_))) => {}
                Some(Ok(Message::Close(_))) | None => break,
                Some(Ok(Message::Text(_))) => {
                    let _ = down_tx.send(Err(Status::internal("unexpected text websocket frame"))).await;
                    send_close = true;
                    break;
                }
                Some(Err(err)) => {
                    let _ = down_tx.send(Err(map_ws_stream_error(err))).await;
                    break;
                }
            }
        }
    }
    if send_close {
        let _ = tokio::time::timeout(CLOSE_TIMEOUT, async {
            let _ = ws_tx.send(Message::Close(None)).await;
            let _ = ws_tx.close().await;
        })
        .await;
    }
}

async fn send_outbound_burst<Up: ProstMessage>(
    ws_tx: &mut futures::stream::SplitSink<WsStream, Message>,
    first: Up,
    outbound: &mut Option<mpsc::Receiver<Up>>,
) -> Result<bool, tungstenite::Error> {
    ws_tx.feed(Message::Binary(first.encode_to_vec())).await?;
    let mut ended = false;
    if let Some(rx) = outbound.as_mut() {
        for _ in 1..OUTBOUND_BURST {
            match rx.try_recv() {
                Ok(next) => ws_tx.feed(Message::Binary(next.encode_to_vec())).await?,
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    ended = true;
                    break;
                }
            }
        }
    }
    ws_tx.flush().await?;
    Ok(ended)
}

fn decode_envelope<T: ProstMessage + Default>(data: bytes::Bytes) -> Result<T, Status> {
    let Some(&tag) = data.first() else {
        return Err(Status::internal("empty websocket binary frame"));
    };
    let payload = data.slice(1..);
    match tag {
        WS_MSG_TAG => T::decode(payload)
            .map_err(|err| Status::internal(format!("decode websocket protobuf frame: {err}"))),
        WS_ERR_TAG => {
            let Some((&code_byte, msg_bytes)) = payload.split_first() else {
                return Err(Status::internal("truncated websocket error frame"));
            };
            let code = if code_byte == 0 {
                Code::Unknown
            } else {
                Code::from_i32(i32::from(code_byte))
            };
            Err(Status::new(
                code,
                String::from_utf8_lossy(msg_bytes).into_owned(),
            ))
        }
        other => Err(Status::internal(format!(
            "unknown websocket frame tag: {other:#x}"
        ))),
    }
}

fn explicit_grpc_code(headers: &http::HeaderMap) -> Option<Code> {
    headers
        .get(GRPC_CODE_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| raw.trim().parse::<i32>().ok())
        .filter(|&c| c > 0)
        .map(Code::from_i32)
}

fn is_protobuf_content_type(headers: &http::HeaderMap) -> bool {
    headers
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|raw| raw.split(';').next().unwrap_or("").trim())
        .is_some_and(|ct| {
            ct.eq_ignore_ascii_case(PROTOBUF_CONTENT_TYPE)
                || ct.eq_ignore_ascii_case(OCTET_STREAM_CONTENT_TYPE)
        })
}

fn status_from_code_and_body(
    status: http::StatusCode,
    explicit_code: Option<Code>,
    body: &[u8],
) -> Status {
    let code =
        explicit_code.unwrap_or_else(|| Code::from_i32(http_status_to_grpc_code(status.as_u16())));
    let msg = if body.is_empty() {
        status
            .canonical_reason()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("HTTP {}", status.as_u16()))
    } else {
        String::from_utf8_lossy(body).into_owned()
    };
    Status::new(code, msg)
}

#[cfg(test)]
pub(crate) fn status_from_http_parts(
    status: http::StatusCode,
    headers: &http::HeaderMap,
    body: &[u8],
) -> Status {
    status_from_code_and_body(status, explicit_grpc_code(headers), body)
}

fn map_reqwest_error(err: reqwest::Error) -> Status {
    if err.is_builder() {
        Status::invalid_argument(err.to_string())
    } else if err.is_connect() || err.is_timeout() || err.is_request() || err.is_body() {
        Status::unavailable(err.to_string())
    } else {
        Status::internal(err.to_string())
    }
}

fn map_ws_connect_error(err: tungstenite::Error) -> Status {
    match err {
        tungstenite::Error::Http(resp) => status_from_code_and_body(
            resp.status(),
            explicit_grpc_code(resp.headers()),
            resp.body().as_deref().unwrap_or(&[]),
        ),
        tungstenite::Error::Url(e) => Status::invalid_argument(e.to_string()),
        tungstenite::Error::Io(_)
        | tungstenite::Error::Tls(_)
        | tungstenite::Error::ConnectionClosed
        | tungstenite::Error::AlreadyClosed
        | tungstenite::Error::HttpFormat(_)
        | tungstenite::Error::Protocol(_) => Status::unavailable(err.to_string()),
        other => Status::internal(other.to_string()),
    }
}

fn map_ws_stream_error(err: tungstenite::Error) -> Status {
    match err {
        tungstenite::Error::Io(_)
        | tungstenite::Error::Tls(_)
        | tungstenite::Error::ConnectionClosed
        | tungstenite::Error::AlreadyClosed
        | tungstenite::Error::Protocol(
            tungstenite::error::ProtocolError::ResetWithoutClosingHandshake,
        ) => Status::unavailable(format!("websocket stream error: {err}")),
        tungstenite::Error::Capacity(e) => Status::resource_exhausted(e.to_string()),
        other => Status::internal(format!("websocket stream error: {other}")),
    }
}

#[cfg(test)]
mod tests;
