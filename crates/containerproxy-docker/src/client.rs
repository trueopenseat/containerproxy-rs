use crate::api::{CreateRequest, CreateResponse, ErrorResponse, Inspect, VersionResponse};
use bytes::Bytes;
use containerproxy::error::{Error, Result};
use http::{Method, Request, StatusCode, Uri};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::{Connected, Connection, HttpConnector};
use hyper_util::rt::TokioIo;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpStream, UnixStream};
use tokio::sync::OnceCell;

/// Where the Docker daemon listens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DockerHost {
    /// A Unix socket, as on a Linux host.
    Unix(PathBuf),
    /// A base URL, for example `http://127.0.0.1:2375`.
    Tcp(String),
}

impl DockerHost {
    /// Read `DOCKER_HOST`: `unix:///run/docker.sock` or `tcp://host:port`.
    pub fn from_env() -> Option<Self> {
        let value = std::env::var("DOCKER_HOST").ok()?;
        if let Some(path) = value.strip_prefix("unix://") {
            return Some(Self::Unix(PathBuf::from(path)));
        }
        if let Some(address) = value.strip_prefix("tcp://") {
            return Some(Self::Tcp(format!("http://{address}")));
        }
        None
    }
}

/// Either kind of connection to the daemon.
enum Stream {
    Tcp(TcpStream),
    Unix(UnixStream),
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_read(context, buffer),
            Self::Unix(stream) => Pin::new(stream).poll_read(context, buffer),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_write(context, bytes),
            Self::Unix(stream) => Pin::new(stream).poll_write(context, bytes),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_flush(context),
            Self::Unix(stream) => Pin::new(stream).poll_flush(context),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_shutdown(context),
            Self::Unix(stream) => Pin::new(stream).poll_shutdown(context),
        }
    }
}

/// The connection handed to the HTTP client. `TokioIo` adapts the stream to
/// hyper's traits; the `Connection` impl tells the client there is nothing
/// special to know about it.
struct Io(TokioIo<Stream>);

impl hyper::rt::Read for Io {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_read(context, buffer)
    }
}

impl hyper::rt::Write for Io {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write(context, bytes)
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(context)
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_shutdown(context)
    }
}

impl Connection for Io {
    fn connected(&self) -> Connected {
        Connected::new()
    }
}

#[derive(Clone)]
struct UnixConnector {
    path: Arc<PathBuf>,
}

impl tower_service::Service<Uri> for UnixConnector {
    type Response = Io;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = std::io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _uri: Uri) -> Self::Future {
        let path = Arc::clone(&self.path);
        Box::pin(async move {
            let stream = UnixStream::connect(path.as_path()).await?;
            Ok(Io(TokioIo::new(Stream::Unix(stream))))
        })
    }
}

#[derive(Clone)]
enum Connector {
    Tcp(HttpConnector),
    Unix(UnixConnector),
}

impl tower_service::Service<Uri> for Connector {
    type Response = Io;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = std::io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self {
            Self::Tcp(connector) => connector
                .poll_ready(context)
                .map(|ready| ready.map_err(std::io::Error::other)),
            Self::Unix(connector) => connector.poll_ready(context),
        }
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        match self {
            Self::Tcp(connector) => {
                let future = connector.call(uri);
                Box::pin(async move {
                    let io = future.await.map_err(std::io::Error::other)?;
                    Ok(Io(TokioIo::new(Stream::Tcp(io.into_inner()))))
                })
            }
            Self::Unix(connector) => connector.call(uri),
        }
    }
}

/// A small client for the parts of the Docker Engine API the backend uses.
///
/// Which version of the API the paths carry is asked of the daemon once, on
/// the first request: a daemon refuses a version it no longer serves, and the
/// newest version it serves is the one this client speaks. A daemon that
/// does not answer `/version` gets the version of the configuration.
#[derive(Clone)]
pub struct DockerClient {
    http: Client<Connector, Full<Bytes>>,
    base: String,
    /// The version to use when the daemon does not say which it serves.
    configured: String,
    version: Arc<OnceCell<String>>,
}

impl DockerClient {
    pub fn new(host: &DockerHost, api_version: &str) -> Self {
        let (connector, base) = match host {
            DockerHost::Unix(path) => (
                Connector::Unix(UnixConnector {
                    path: Arc::new(path.clone()),
                }),
                "http://localhost".to_string(),
            ),
            DockerHost::Tcp(url) => (Connector::Tcp(HttpConnector::new()), url.clone()),
        };
        Self {
            http: Client::builder(hyper_util::rt::TokioExecutor::new()).build(connector),
            base,
            configured: api_version.to_string(),
            version: Arc::new(OnceCell::new()),
        }
    }

    fn url(&self, version: &str, path: &str) -> Result<Uri> {
        format!("{}/{version}{path}", self.base)
            .parse()
            .map_err(|_| Error::Backend(format!("{path} is not a Docker API path")))
    }

    /// The prefix of the paths of the API, asked of the daemon once.
    async fn version(&self) -> String {
        if let Some(version) = self.version.get() {
            return version.clone();
        }
        let asked = self.ask_version().await;
        self.version.get_or_init(|| async { asked }).await.clone()
    }

    /// Ask the daemon which version of the API it serves.
    async fn ask_version(&self) -> String {
        let fallback = self.configured.clone();
        let Ok((status, bytes)) = self.send_unversioned(Method::GET, "/version").await else {
            return fallback;
        };
        if !status.is_success() {
            return fallback;
        }
        serde_json::from_slice::<VersionResponse>(&bytes)
            .ok()
            .and_then(|version| version.api_version)
            .filter(|version| {
                !version.is_empty()
                    && version
                        .chars()
                        .all(|character| character.is_ascii_digit() || character == '.')
            })
            .map(|version| format!("v{version}"))
            .unwrap_or(fallback)
    }

    /// A request to a path that carries no version, which is how `/version`
    /// itself is asked for.
    async fn send_unversioned(&self, method: Method, path: &str) -> Result<(StatusCode, Bytes)> {
        let uri = format!("{}{path}", self.base)
            .parse()
            .map_err(|_| Error::Backend(format!("{path} is not a Docker API path")))?;
        self.request(method, uri, None).await
    }

    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> Result<(StatusCode, Bytes)> {
        let version = self.version().await;
        let uri = self.url(&version, path)?;
        self.request(method, uri, body).await
    }

    async fn request(
        &self,
        method: Method,
        uri: Uri,
        body: Option<Vec<u8>>,
    ) -> Result<(StatusCode, Bytes)> {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(body.unwrap_or_default())))
            .map_err(|error| Error::Backend(error.to_string()))?;
        let response = self.http.request(request).await.map_err(|error| {
            Error::Backend(format!("the Docker daemon is unreachable: {error}"))
        })?;
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .map_err(|error| Error::Backend(error.to_string()))?
            .to_bytes();
        Ok((status, bytes))
    }

    fn refuse(status: StatusCode, bytes: &Bytes, what: &str) -> Error {
        let message = serde_json::from_slice::<ErrorResponse>(bytes)
            .map(|error| error.message)
            .unwrap_or_else(|_| String::from_utf8_lossy(bytes).to_string());
        Error::Backend(format!("{what}: {status}: {message}"))
    }

    pub async fn ping(&self) -> Result<()> {
        let (status, bytes) = self.send(Method::GET, "/_ping", None).await?;
        if status.is_success() {
            Ok(())
        } else {
            Err(Self::refuse(status, &bytes, "the Docker daemon refused"))
        }
    }

    pub async fn create(&self, name: &str, request: &CreateRequest) -> Result<String> {
        let body =
            serde_json::to_vec(request).map_err(|error| Error::Backend(error.to_string()))?;
        let path = format!("/containers/create?name={name}");
        let (status, bytes) = self.send(Method::POST, &path, Some(body)).await?;
        if !status.is_success() {
            return Err(Self::refuse(status, &bytes, "cannot create the container"));
        }
        let created: CreateResponse =
            serde_json::from_slice(&bytes).map_err(|error| Error::Backend(error.to_string()))?;
        Ok(created.id)
    }

    pub async fn start(&self, id: &str) -> Result<()> {
        let (status, bytes) = self
            .send(Method::POST, &format!("/containers/{id}/start"), None)
            .await?;
        if status.is_success() {
            Ok(())
        } else {
            Err(Self::refuse(status, &bytes, "cannot start the container"))
        }
    }

    pub async fn inspect(&self, id: &str) -> Result<Option<Inspect>> {
        let (status, bytes) = self
            .send(Method::GET, &format!("/containers/{id}/json"), None)
            .await?;
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(Self::refuse(status, &bytes, "cannot inspect the container"));
        }
        let inspect =
            serde_json::from_slice(&bytes).map_err(|error| Error::Backend(error.to_string()))?;
        Ok(Some(inspect))
    }

    pub async fn remove(&self, id: &str) -> Result<()> {
        let (status, bytes) = self
            .send(
                Method::DELETE,
                &format!("/containers/{id}?force=true&v=true"),
                None,
            )
            .await?;
        if status.is_success() || status == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(Self::refuse(status, &bytes, "cannot remove the container"))
        }
    }

    pub async fn pause(&self, id: &str) -> Result<()> {
        let (status, bytes) = self
            .send(Method::POST, &format!("/containers/{id}/pause"), None)
            .await?;
        if status.is_success() {
            Ok(())
        } else {
            Err(Self::refuse(status, &bytes, "cannot pause the container"))
        }
    }

    pub async fn unpause(&self, id: &str) -> Result<()> {
        let (status, bytes) = self
            .send(Method::POST, &format!("/containers/{id}/unpause"), None)
            .await?;
        if status.is_success() {
            Ok(())
        } else {
            Err(Self::refuse(status, &bytes, "cannot resume the container"))
        }
    }
}
