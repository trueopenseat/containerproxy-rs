//! An in-process stand-in for a container runtime, and a minimal gateway in
//! front of the engine. Together they let a server be tested end to end without
//! containers: the backend starts a real HTTP and WebSocket upstream on a
//! loopback port, and the gateway forwards into it through the engine.

pub mod gateway;

use containerproxy::backend::{BackendCapabilities, BoxFuture, ContainerBackend, StartRequest};
use containerproxy::error::{Error, Result};
use containerproxy::model::{Container, RuntimeValue, RuntimeValueKind};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

/// How the fake containers behave.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Behaviour {
    /// The container answers at once.
    #[default]
    Ready,
    /// The port is open but nothing ever answers.
    NeverAnswers,
    /// The backend reports the container as gone.
    Unhealthy,
}

struct Running {
    shutdowns: Vec<oneshot::Sender<()>>,
    ports: Vec<u16>,
    paused: Arc<AtomicBool>,
    values: Vec<RuntimeValue>,
    _listeners: Vec<TcpListener>,
}

#[derive(Default)]
struct State {
    started: Vec<String>,
    stopped: Vec<String>,
    running: HashMap<String, Running>,
}

/// A container backend that runs its "containers" in the test process.
pub struct TestBackend {
    behaviour: Behaviour,
    state: Mutex<State>,
    /// Whether the runtime answers nothing at all, as one that is briefly
    /// unreachable does.
    unreachable: AtomicBool,
}

impl Default for TestBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl TestBackend {
    pub fn new() -> Self {
        Self::with_behaviour(Behaviour::Ready)
    }

    pub fn with_behaviour(behaviour: Behaviour) -> Self {
        Self {
            behaviour,
            state: Mutex::new(State::default()),
            unreachable: AtomicBool::new(false),
        }
    }

    /// The instances that were started, in order.
    pub fn started(&self) -> Vec<String> {
        self.lock().started.clone()
    }

    /// The instances that were stopped, in order.
    pub fn stopped(&self) -> Vec<String> {
        self.lock().stopped.clone()
    }

    /// How many instances are running right now.
    pub fn running(&self) -> usize {
        self.lock().running.len()
    }

    /// The port the instance's upstream listens on. For a shared container
    /// this is the port of the first slot.
    pub fn port(&self, proxy_id: &str) -> Option<u16> {
        self.ports(proxy_id).first().copied()
    }

    /// The ports of every slot of the instance.
    pub fn ports(&self, proxy_id: &str) -> Vec<u16> {
        self.lock()
            .running
            .get(proxy_id)
            .map(|running| running.ports.clone())
            .unwrap_or_default()
    }

    /// Make the runtime answer nothing, or answer again. A backend that
    /// cannot say whether a container is there is not a backend that says it
    /// is gone.
    pub fn set_unreachable(&self, unreachable: bool) {
        self.unreachable.store(unreachable, Ordering::SeqCst);
    }

    /// Take the instance's containers away as a runtime that lost them
    /// would: the engine still holds the instance, and the backend reports it
    /// as gone.
    pub fn crash(&self, proxy_id: &str) {
        self.lock().running.remove(proxy_id);
    }

    /// The environment variables the instance's containers were started with.
    pub fn environment(&self, proxy_id: &str) -> Vec<(String, String)> {
        self.lock()
            .running
            .get(proxy_id)
            .map(|running| {
                running
                    .values
                    .iter()
                    .filter(|value| value.kind == RuntimeValueKind::Env)
                    .map(|value| (value.key.clone(), value.value.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

impl ContainerBackend for TestBackend {
    fn name(&self) -> &'static str {
        "test"
    }

    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities { pause: true }
    }

    fn start<'a>(&'a self, request: StartRequest<'a>) -> BoxFuture<'a, Result<Vec<Container>>> {
        Box::pin(async move {
            let spec = request.spec;
            let proxy_id = request.proxy_id;
            let paused = Arc::new(AtomicBool::new(false));
            let mut shutdowns = Vec::new();
            let mut ports = Vec::new();
            let mut listeners = Vec::new();
            let mut containers = Vec::new();
            // What the definition asks for, then what the engine adds: the
            // backends of the real runtimes put them together this way.
            let mut runtime_values: Vec<RuntimeValue> = spec
                .env
                .iter()
                .map(|(key, value)| RuntimeValue {
                    key: key.clone(),
                    value: value.clone(),
                    kind: RuntimeValueKind::Env,
                })
                .collect();
            runtime_values.extend(request.runtime_values());

            // One upstream per slot, as a shared container runs one
            // application per user.
            for index in 0..request.slots.max(1) {
                let listener = TcpListener::bind("127.0.0.1:0")
                    .await
                    .map_err(|error| Error::Backend(error.to_string()))?;
                let port = listener
                    .local_addr()
                    .map_err(|error| Error::Backend(error.to_string()))?
                    .port();
                let (shutdown, shutdown_receiver) = oneshot::channel();
                match self.behaviour {
                    Behaviour::Ready => {
                        // A container of its own answers under its own name; a
                        // shared one tells its slots apart.
                        let name = if request.slots > 1 {
                            format!("{proxy_id}/{index}")
                        } else {
                            proxy_id.to_string()
                        };
                        tokio::spawn(upstream::serve(
                            listener,
                            name,
                            Arc::clone(&paused),
                            shutdown_receiver,
                        ));
                    }
                    Behaviour::NeverAnswers | Behaviour::Unhealthy => {
                        listeners.push(listener);
                    }
                }
                shutdowns.push(shutdown);
                ports.push(port);
                containers.push(Container {
                    id: format!("{proxy_id}-{index}"),
                    name: spec.id.clone(),
                    target_uri: Some(format!("http://127.0.0.1:{port}")),
                    runtime_values: runtime_values.clone(),
                });
            }

            self.lock().running.insert(
                proxy_id.to_string(),
                Running {
                    shutdowns,
                    ports,
                    paused,
                    values: runtime_values.clone(),
                    _listeners: listeners,
                },
            );
            self.lock().started.push(proxy_id.to_string());
            Ok(containers)
        })
    }

    fn stop<'a>(&'a self, proxy_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if let Some(mut running) = self.lock().running.remove(proxy_id) {
                for shutdown in running.shutdowns.drain(..) {
                    let _ = shutdown.send(());
                }
            }
            self.lock().stopped.push(proxy_id.to_string());
            Ok(())
        })
    }

    fn healthy<'a>(&'a self, proxy_id: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            if self.unreachable.load(Ordering::SeqCst) {
                return Err(Error::Backend("the runtime is unreachable".to_string()));
            }
            let running = self.lock().running.contains_key(proxy_id);
            Ok(running && self.behaviour != Behaviour::Unhealthy)
        })
    }

    fn pause<'a>(&'a self, proxy_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let state = self.lock();
            let running = state
                .running
                .get(proxy_id)
                .ok_or_else(|| Error::UnknownProxy(proxy_id.to_string()))?;
            running.paused.store(true, Ordering::SeqCst);
            Ok(())
        })
    }

    fn resume<'a>(&'a self, proxy_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let state = self.lock();
            let running = state
                .running
                .get(proxy_id)
                .ok_or_else(|| Error::UnknownProxy(proxy_id.to_string()))?;
            running.paused.store(false, Ordering::SeqCst);
            Ok(())
        })
    }
}

pub(crate) mod upstream {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD as BASE64;
    use bytes::Bytes;
    use futures_util::{SinkExt, StreamExt};
    use http::{HeaderName, HeaderValue, Request, Response, StatusCode};
    use http_body_util::combinators::BoxBody;
    use http_body_util::{BodyExt, Empty, Full};
    use hyper::body::Incoming;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use sha1::{Digest, Sha1};
    use std::convert::Infallible;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio_tungstenite::WebSocketStream;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::protocol::Role;

    type Body = BoxBody<Bytes, hyper::Error>;

    fn full(text: impl Into<Bytes>) -> Body {
        Full::new(text.into())
            .map_err(|never| match never {})
            .boxed()
    }

    fn empty() -> Body {
        Empty::<Bytes>::new()
            .map_err(|never| match never {})
            .boxed()
    }

    fn ok(body: Body) -> Response<Body> {
        Response::builder()
            .status(StatusCode::OK)
            .body(body)
            .expect("response")
    }

    fn is_upgrade<B>(request: &Request<B>) -> bool {
        request
            .headers()
            .get(http::header::UPGRADE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.eq_ignore_ascii_case("websocket"))
    }

    fn accept_key(key: &str) -> String {
        let mut hasher = Sha1::new();
        hasher.update(key.as_bytes());
        hasher.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
        BASE64.encode(hasher.finalize())
    }

    pub async fn serve(
        listener: TcpListener,
        proxy_id: String,
        paused: Arc<AtomicBool>,
        mut shutdown: oneshot::Receiver<()>,
    ) {
        loop {
            tokio::select! {
                _ = &mut shutdown => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break };
                    let proxy_id = proxy_id.clone();
                    let paused = Arc::clone(&paused);
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let service = service_fn(move |request| {
                            handle(request, proxy_id.clone(), Arc::clone(&paused))
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, service)
                            .with_upgrades()
                            .await;
                    });
                }
            }
        }
    }

    async fn handle(
        mut request: Request<Incoming>,
        proxy_id: String,
        paused: Arc<AtomicBool>,
    ) -> Result<Response<Body>, Infallible> {
        let path = request.uri().path().to_string();
        let query = request.uri().query().unwrap_or_default().to_string();

        if paused.load(Ordering::SeqCst) {
            return Ok(Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .body(full("paused"))
                .expect("response"));
        }

        if path == "/ws" && is_upgrade(&request) {
            let key = request
                .headers()
                .get("sec-websocket-key")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_string();
            let upgrade = hyper::upgrade::on(&mut request);
            tokio::spawn(async move {
                let Ok(upgraded) = upgrade.await else {
                    return;
                };
                let mut socket =
                    WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, None)
                        .await;
                while let Some(Ok(message)) = socket.next().await {
                    let reply = match message {
                        Message::Text(text) => Message::Text(text),
                        Message::Binary(binary) => Message::Binary(binary),
                        Message::Close(frame) => {
                            let _ = socket.send(Message::Close(frame)).await;
                            break;
                        }
                        other => other,
                    };
                    if socket.send(reply).await.is_err() {
                        break;
                    }
                }
            });
            return Ok(Response::builder()
                .status(StatusCode::SWITCHING_PROTOCOLS)
                .header(
                    HeaderName::from_static("upgrade"),
                    HeaderValue::from_static("websocket"),
                )
                .header(
                    HeaderName::from_static("connection"),
                    HeaderValue::from_static("Upgrade"),
                )
                .header(
                    HeaderName::from_static("sec-websocket-accept"),
                    HeaderValue::from_str(&accept_key(&key)).expect("header value"),
                )
                .body(empty())
                .expect("response"));
        }

        let response = match (request.method().as_str(), path.as_str()) {
            ("GET", "/") => ok(full(format!("hello from {proxy_id}\n"))),
            ("GET", "/echo") => ok(full(format!("{path}?{query}\n"))),
            ("POST", "/echo") => {
                let body = request
                    .into_body()
                    .collect()
                    .await
                    .map(|collected| collected.to_bytes())
                    .unwrap_or_default();
                ok(full(body))
            }
            ("GET", "/slow") => {
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                ok(full("slow\n"))
            }
            _ => Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(full("not found\n"))
                .expect("response"),
        };
        Ok(response)
    }
}
