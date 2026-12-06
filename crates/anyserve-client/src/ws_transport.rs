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
    /// Pre-admission failure safe to fail over to another endpoint (TCP connect
    /// refused or explicit server `x-anyserve-grpc-code: 14` standby/unavailable).
    Retryable(Status),
    /// Mid-flight or terminal failure that must NOT be retried across endpoints.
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
            val.map(|v| {
                http::HeaderValue::from_str(v).with_context(|| format!("invalid {label} header"))
            })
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
        let explicit_code = (!status.is_success()).then(|| explicit_grpc_code(resp.headers()));
        let body = resp.bytes().await.map_err(map_reqwest_error)?;
        if let Some(code) = explicit_code {
            return Err(status_from_code_and_body(status, code, &body));
        }
        Resp::decode(body)
            .map_err(|err| Status::internal(format!("decode protobuf response from {path}: {err}")))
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

    pub(crate) async fn execute(
        &self,
        start: &v2::InvokeStart,
    ) -> Result<v2::ExecutionEvent, ExecuteError> {
        let resp = self
            .post_proto(RPC_CLIENT_EXECUTE_PATH, start)
            .await
            .map_err(|err| {
                let is_connect = err.is_connect();
                let status = map_reqwest_error(err);
                if is_connect {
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
            let grpc_status = status_from_code_and_body(status, explicit_code, &body);
            let retryable = explicit_code == Some(Code::Unavailable)
                && !grpc_status
                    .message()
                    .contains("execution ended without a terminal event");
            return Err(if retryable {
                ExecuteError::Retryable(grpc_status)
            } else {
                ExecuteError::Fatal(grpc_status)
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
                "response from /rpc/v2/client/execute did not contain a terminal Finished event",
            )));
        }
        Ok(event)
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
    let mut default_headers = http::HeaderMap::new();
    default_headers.insert(
        reqwest::header::CONTENT_TYPE,
        http::HeaderValue::from_static(PROTOBUF_CONTENT_TYPE),
    );
    ws_headers.apply(&mut default_headers);
    reqwest::Client::builder()
        .default_headers(default_headers)
        .connect_timeout(CONNECT_TIMEOUT)
        .tcp_nodelay(true)
        .tcp_keepalive(Some(Duration::from_secs(20)))
        .tcp_keepalive_interval(Some(Duration::from_secs(20)))
        .build()
        .context("build anyserve HTTP client")
}

/// Whether reqwest will route through a proxy, so a direct TCP dial proves nothing.
fn has_proxy_env() -> bool {
    const VARS: [&str; 6] = [
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
    ];
    VARS.iter()
        .any(|key| std::env::var(key).is_ok_and(|val| !val.trim().is_empty()))
}

/// Fails fast when the endpoint is unreachable; skipped behind a proxy.
pub(crate) async fn probe_tcp(endpoint: &str) -> Result<()> {
    if has_proxy_env() {
        return Ok(());
    }
    let uri: http::Uri = endpoint
        .parse()
        .with_context(|| format!("parse anyserve endpoint '{endpoint}'"))?;
    let authority = uri
        .authority()
        .ok_or_else(|| anyhow!("anyserve endpoint '{endpoint}' is missing an authority"))?;
    let default_port = match uri.scheme_str() {
        Some(s) if s.eq_ignore_ascii_case("wss") || s.eq_ignore_ascii_case("https") => 443,
        _ => 80,
    };
    let port = authority.port_u16().unwrap_or(default_port);
    let addr = format!("{}:{port}", authority.host());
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
    let (control_tx, control_rx) = mpsc::channel(send_queue);
    let initial = v2::WorkerMessage {
        msg: Some(v2::worker_message::Msg::Hello(hello.clone())),
    };
    let messages_rx = open_ws_stream::<v2::WorkerMessage, v2::WorkerMessage, v2::ServerMessage>(
        ws,
        WS_WORKER_SESSION_PATH,
        &initial,
        Some(control_rx),
        true,
    )
    .await?;
    Ok((control_tx, messages_rx))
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
    let (send_tx, send_rx) = mpsc::channel(send_queue);
    let initial = v2::AttemptUp {
        msg: Some(v2::attempt_up::Msg::Open(open)),
    };
    let events_rx = open_ws_stream::<v2::AttemptUp, v2::AttemptUp, v2::AttemptDown>(
        ws,
        WS_WORKER_ATTEMPT_PATH,
        &initial,
        Some(send_rx),
        false,
    )
    .await?;
    Ok((send_tx, events_rx))
}

fn ws_to_http_base(ws_base: &str) -> Result<String> {
    let lower = ws_base.to_ascii_lowercase();
    if let Some(rest) = lower.strip_prefix("wss://") {
        let suffix = &ws_base[ws_base.len() - rest.len()..];
        Ok(format!("https://{suffix}"))
    } else if let Some(rest) = lower.strip_prefix("ws://") {
        let suffix = &ws_base[ws_base.len() - rest.len()..];
        Ok(format!("http://{suffix}"))
    } else {
        Err(anyhow!(
            "expected ws:// or wss:// endpoint, got '{ws_base}'"
        ))
    }
}

fn ws_config() -> WebSocketConfig {
    WebSocketConfig {
        max_frame_size: Some(WS_MAX_FRAME_SIZE),
        max_message_size: Some(anyserve_proto::MAX_MESSAGE_SIZE),
        ..WebSocketConfig::default()
    }
}

async fn connect_ws(ws: &WsEndpoint, path: &str) -> Result<WsStream, Status> {
    let url = format!("{}{path}", ws.ws_base);
    let mut request = url
        .into_client_request()
        .map_err(|err| Status::invalid_argument(format!("invalid websocket URL: {err}")))?;
    ws.headers.apply(request.headers_mut());
    let (stream, _resp) = tokio::time::timeout(
        CONNECT_TIMEOUT,
        connect_async_with_config(request, Some(ws_config()), true),
    )
    .await
    .map_err(|_| Status::unavailable(format!("websocket connect timeout to {path}")))?
    .map_err(map_ws_connect_error)?;
    Ok(stream)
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
    let mut ws = connect_ws(ws_ep, path).await?;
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
            _ = down_tx.closed() => {
                send_close = true;
                break;
            }
            maybe_up = recv_optional(&mut outbound), if outbound.is_some() => {
                let ended = match maybe_up {
                    Some(msg) => match send_outbound_burst(&mut ws_tx, msg, &mut outbound).await {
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
            maybe_frame = ws_rx.next() => {
                match maybe_frame {
                    Some(Ok(Message::Binary(data))) => {
                        match decode_envelope::<Down>(bytes::Bytes::from(data)) {
                            Ok(msg) => {
                                if down_tx.send(Ok(msg)).await.is_err() {
                                    send_close = true;
                                    break;
                                }
                            }
                            Err(status) => {
                                let _ = down_tx.send(Err(status)).await;
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Ping(_))) => {
                        // tungstenite queues the Pong reply automatically on read;
                        // flushing pushes it out promptly without duplicating it.
                        let _ = ws_tx.flush().await;
                    }
                    Some(Ok(Message::Pong(_))) | Some(Ok(Message::Frame(_))) => {}
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(Message::Text(_))) => {
                        let _ = down_tx
                            .send(Err(Status::internal("unexpected text websocket frame")))
                            .await;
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
    }
    if send_close {
        let _ = tokio::time::timeout(CLOSE_TIMEOUT, async {
            let _ = ws_tx.send(Message::Close(None)).await;
            let _ = ws_tx.close().await;
        })
        .await;
    }
}

async fn recv_optional<T>(rx: &mut Option<mpsc::Receiver<T>>) -> Option<T> {
    match rx.as_mut() {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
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
            let message = String::from_utf8_lossy(msg_bytes).into_owned();
            Err(Status::new(code, message))
        }
        other => Err(Status::internal(format!(
            "unknown websocket frame tag: {other:#x}"
        ))),
    }
}

fn explicit_grpc_code(headers: &http::HeaderMap) -> Option<Code> {
    headers
        .get(GRPC_CODE_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|raw| raw.trim().parse::<i32>().ok())
        .filter(|&code| code > 0)
        .map(Code::from_i32)
}

fn is_protobuf_content_type(headers: &http::HeaderMap) -> bool {
    headers
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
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
    let message = if body.is_empty() {
        status
            .canonical_reason()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("HTTP {}", status.as_u16()))
    } else {
        String::from_utf8_lossy(body).into_owned()
    };
    Status::new(code, message)
}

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
        tungstenite::Error::Http(response) => status_from_http_parts(
            response.status(),
            response.headers(),
            response.body().as_deref().unwrap_or(&[]),
        ),
        tungstenite::Error::Url(err) => Status::invalid_argument(err.to_string()),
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
        tungstenite::Error::Capacity(err) => Status::resource_exhausted(err.to_string()),
        other => Status::internal(format!("websocket stream error: {other}")),
    }
}

#[cfg(test)]
mod tests;
