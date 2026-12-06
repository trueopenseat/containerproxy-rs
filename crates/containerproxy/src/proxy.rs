use crate::connections::Connections;
use crate::error::{Error, Result};
use crate::heartbeat::{HeartbeatConfig, Heartbeats};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::{HeaderMap, HeaderName, HeaderValue, Request, Response, StatusCode, Uri};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Empty};
use hyper::body::Incoming;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::MissedTickBehavior;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::Role;

/// The client that forwards requests into containers.
pub type HttpClient = Client<HttpConnector, Incoming>;

/// The body of a response the proxy hands back.
pub type ProxyBody = BoxBody<Bytes, hyper::Error>;

pub fn http_client() -> HttpClient {
    Client::builder(TokioExecutor::new()).build_http()
}

/// What forwarding needs from the engine.
#[derive(Clone)]
pub struct ProxyContext {
    pub http: HttpClient,
    pub heartbeats: Arc<Heartbeats>,
    pub heartbeat: HeartbeatConfig,
    /// What is open into each instance right now.
    pub connections: Arc<Connections>,
}

/// Headers that belong to one connection and must not be forwarded.
const HOP_BY_HOP: [&str; 8] = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
];

fn strip_hop_by_hop(headers: &mut HeaderMap) {
    for name in HOP_BY_HOP {
        headers.remove(name);
    }
}

fn is_websocket_upgrade<B>(request: &Request<B>) -> bool {
    let header = |name: HeaderName| {
        request
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_ascii_lowercase()
    };
    header(http::header::UPGRADE).contains("websocket")
        && header(http::header::CONNECTION).contains("upgrade")
}

/// Forward one request into the instance's container and count it as a
/// heartbeat. `path_and_query` is what the container sees, for example
/// `/` or `/sub/path?x=1`.
///
/// A WebSocket upgrade is tunnelled: the proxy writes the upgrade request
/// itself, then speaks WebSocket on both sides so that it can ping the browser
/// and count the pong.
pub async fn forward(
    context: &ProxyContext,
    proxy_id: &str,
    target: &str,
    path_and_query: &str,
    request: Request<Incoming>,
) -> Result<Response<ProxyBody>> {
    if is_websocket_upgrade(&request) {
        return tunnel(context, proxy_id, target, path_and_query, request).await;
    }

    let uri: Uri = format!("{target}{path_and_query}")
        .parse()
        .map_err(|_| Error::Backend(format!("{target}{path_and_query} is not an address")))?;
    let authority = uri
        .authority()
        .map(|authority| authority.as_str().to_string())
        .unwrap_or_default();

    let (mut parts, body) = request.into_parts();
    strip_hop_by_hop(&mut parts.headers);
    let host = HeaderValue::from_str(&authority)
        .map_err(|_| Error::Backend(format!("{authority} is not a host header")))?;
    parts.headers.insert(http::header::HOST, host);
    parts.headers.insert(
        HeaderName::from_static("x-forwarded-proto"),
        HeaderValue::from_static("http"),
    );
    parts.uri = uri;

    // The request counts as one open connection while it is being forwarded.
    let _connection = context.connections.guard(proxy_id);
    context.heartbeats.touch(proxy_id);
    let response = context
        .http
        .request(Request::from_parts(parts, body))
        .await
        .map_err(|error| Error::Backend(error.to_string()))?;
    let (mut parts, body) = response.into_parts();
    strip_hop_by_hop(&mut parts.headers);
    Ok(Response::from_parts(parts, body.boxed()))
}

fn empty_body() -> ProxyBody {
    Empty::<Bytes>::new()
        .map_err(|never| match never {})
        .boxed()
}

async fn tunnel(
    context: &ProxyContext,
    proxy_id: &str,
    target: &str,
    path_and_query: &str,
    mut request: Request<Incoming>,
) -> Result<Response<ProxyBody>> {
    let target_uri: Uri = target
        .parse()
        .map_err(|_| Error::Backend(format!("{target} is not an address")))?;
    let authority = target_uri
        .authority()
        .ok_or_else(|| Error::Backend(format!("{target} has no host")))?;
    let host = authority.host().to_string();
    let port = authority.port_u16().unwrap_or(80);

    let upgrade = hyper::upgrade::on(&mut request);
    let (parts, _body) = request.into_parts();

    let mut head = format!("{} {path_and_query} HTTP/1.1\r\n", parts.method);
    for (name, value) in parts.headers.iter() {
        if name == http::header::HOST {
            continue;
        }
        if let Ok(text) = value.to_str() {
            head.push_str(&format!("{name}: {text}\r\n"));
        }
    }
    head.push_str(&format!("host: {host}:{port}\r\n\r\n"));

    let mut stream = TcpStream::connect((host.as_str(), port))
        .await
        .map_err(|error| Error::Backend(format!("cannot reach {host}:{port}: {error}")))?;
    stream
        .write_all(head.as_bytes())
        .await
        .map_err(|error| Error::Backend(format!("cannot send the upgrade: {error}")))?;

    let (status_line, headers_text, leftover) = read_head(&mut stream).await?;
    if !status_line.contains(" 101 ") {
        return Err(Error::Backend(format!(
            "the target refused the upgrade: {status_line}"
        )));
    }

    let mut builder = Response::builder().status(StatusCode::SWITCHING_PROTOCOLS);
    for line in headers_text.lines() {
        if let Some((name, value)) = line.split_once(':')
            && let (Ok(name), Ok(value)) = (
                name.trim().parse::<HeaderName>(),
                HeaderValue::from_str(value.trim()),
            )
        {
            builder = builder.header(name, value);
        }
    }
    let response = builder
        .body(empty_body())
        .map_err(|error| Error::Backend(error.to_string()))?;

    context.heartbeats.touch(proxy_id);
    // The tunnel counts as one open connection for as long as it lives.
    let connection = context.connections.guard(proxy_id);
    let context = context.clone();
    let proxy_id = proxy_id.to_string();
    tokio::spawn(async move {
        let _connection = connection;
        let Ok(upgraded) = upgrade.await else {
            return;
        };
        let browser =
            WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, None).await;
        let upstream =
            WebSocketStream::from_raw_socket(Prefixed::new(leftover, stream), Role::Client, None)
                .await;
        pump(context, proxy_id, browser, upstream).await;
    });

    Ok(response)
}

/// Read a response head from the target, and give back what came after it.
async fn read_head(stream: &mut TcpStream) -> Result<(String, String, Vec<u8>)> {
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 1024];
    loop {
        let read = stream
            .read(&mut chunk)
            .await
            .map_err(|error| Error::Backend(format!("cannot read the answer: {error}")))?;
        if read == 0 {
            return Err(Error::Backend(
                "the target closed before it answered".to_string(),
            ));
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = find(&buffer, b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buffer[..position]).to_string();
            let leftover = buffer[position + 4..].to_vec();
            let (status, rest) = head.split_once("\r\n").unwrap_or((head.as_str(), ""));
            return Ok((status.to_string(), rest.to_string(), leftover));
        }
        if buffer.len() > 64 * 1024 {
            return Err(Error::Backend(
                "the target sent too large a head".to_string(),
            ));
        }
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

/// A stream that starts with bytes already read from the socket.
struct Prefixed {
    prefix: Vec<u8>,
    position: usize,
    inner: TcpStream,
}

impl Prefixed {
    fn new(prefix: Vec<u8>, inner: TcpStream) -> Self {
        Self {
            prefix,
            position: 0,
            inner,
        }
    }
}

impl AsyncRead for Prefixed {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if this.position < this.prefix.len() {
            let available = &this.prefix[this.position..];
            let take = available.len().min(buffer.remaining());
            buffer.put_slice(&available[..take]);
            this.position += take;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut this.inner).poll_read(context, buffer)
    }
}

impl AsyncWrite for Prefixed {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(context, bytes)
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(context)
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(context)
    }
}

/// Move frames between the browser and the container, and keep the instance
/// alive while the browser is attached: a pong answers a ping, and traffic from
/// the browser counts as a heartbeat.
async fn pump<B, U>(
    context: ProxyContext,
    proxy_id: String,
    mut browser: WebSocketStream<B>,
    mut upstream: WebSocketStream<U>,
) where
    B: AsyncRead + AsyncWrite + Unpin,
    U: AsyncRead + AsyncWrite + Unpin,
{
    let mut ticker = tokio::time::interval(context.heartbeat.rate);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut wrote = false;
    loop {
        tokio::select! {
            message = browser.next() => match message {
                Some(Ok(Message::Pong(_))) => context.heartbeats.touch(&proxy_id),
                Some(Ok(Message::Close(frame))) => {
                    let _ = upstream.send(Message::Close(frame)).await;
                    break;
                }
                Some(Ok(message)) => {
                    context.heartbeats.touch(&proxy_id);
                    wrote = true;
                    if upstream.send(message).await.is_err() {
                        break;
                    }
                }
                Some(Err(_)) | None => break,
            },
            message = upstream.next() => match message {
                Some(Ok(Message::Close(frame))) => {
                    let _ = browser.send(Message::Close(frame)).await;
                    break;
                }
                Some(Ok(message)) => {
                    if browser.send(message).await.is_err() {
                        break;
                    }
                }
                Some(Err(_)) | None => break,
            },
            _ = ticker.tick() => {
                if !wrote && browser.send(Message::Ping(Bytes::new())).await.is_err() {
                    break;
                }
                wrote = false;
            }
        }
    }
}
