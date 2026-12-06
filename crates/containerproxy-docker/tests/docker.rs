use bytes::Bytes;
use containerproxy::backend::{ContainerBackend, StartRequest};
use containerproxy::dispatcher::OnePerUser;
use containerproxy::engine::{Engine, EngineConfig};
use containerproxy::model::ProxySpec;
use containerproxy::readiness::Readiness;
use containerproxy_docker::{DockerBackend, DockerConfig, DockerHost};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Call {
    method: String,
    path: String,
    body: String,
}

/// A stand-in for the Docker daemon: it answers the calls the backend makes and
/// records them.
struct Daemon {
    calls: Mutex<Vec<Call>>,
    running: Mutex<bool>,
    published_port: Mutex<String>,
    refuse_create: Mutex<bool>,
}

fn json(status: StatusCode, body: &str) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("response")
}

fn empty(status: StatusCode) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .body(Full::new(Bytes::new()))
        .expect("response")
}

async fn handle(
    state: Arc<Daemon>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let method = request.method().as_str().to_string();
    let path = request.uri().path().to_string();
    let query = request.uri().query().unwrap_or_default().to_string();
    let body = request
        .into_body()
        .collect()
        .await
        .map(|collected| collected.to_bytes())
        .unwrap_or_default();
    let full = if query.is_empty() {
        path.clone()
    } else {
        format!("{path}?{query}")
    };
    state.calls.lock().expect("lock").push(Call {
        method: method.clone(),
        path: full.clone(),
        body: String::from_utf8_lossy(&body).to_string(),
    });

    let response = match (method.as_str(), full.as_str()) {
        ("GET", "/v1.43/_ping") => Response::builder()
            .status(StatusCode::OK)
            .body(Full::new(Bytes::from_static(b"OK")))
            .expect("response"),
        ("POST", request) if request.starts_with("/v1.43/containers/create") => {
            if *state.refuse_create.lock().expect("lock") {
                json(StatusCode::CONFLICT, r#"{"message":"no such image"}"#)
            } else {
                json(StatusCode::CREATED, r#"{"Id":"cid-1"}"#)
            }
        }
        ("POST", request) if request.ends_with("/start") => empty(StatusCode::NO_CONTENT),
        ("POST", request) if request.ends_with("/pause") => empty(StatusCode::NO_CONTENT),
        ("POST", request) if request.ends_with("/unpause") => empty(StatusCode::NO_CONTENT),
        ("GET", request) if request.ends_with("/json") => {
            let running = *state.running.lock().expect("lock");
            let port = state.published_port.lock().expect("lock").clone();
            json(
                StatusCode::OK,
                &format!(
                    r#"{{"State":{{"Running":{running}}},"NetworkSettings":{{"Ports":{{"3838/tcp":[{{"HostIp":"0.0.0.0","HostPort":"{port}"}}]}}}}}}"#
                ),
            )
        }
        ("DELETE", _) => empty(StatusCode::NO_CONTENT),
        _ => json(StatusCode::NOT_FOUND, r#"{"message":"page not found"}"#),
    };
    Ok(response)
}

async fn fake_daemon() -> (String, Arc<Daemon>, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let daemon = Arc::new(Daemon {
        calls: Mutex::new(Vec::new()),
        running: Mutex::new(true),
        published_port: Mutex::new("32768".to_string()),
        refuse_create: Mutex::new(false),
    });
    let (stop, mut stopped) = oneshot::channel();
    let state = Arc::clone(&daemon);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stopped => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break };
                    let state = Arc::clone(&state);
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let service = service_fn(move |request| handle(Arc::clone(&state), request));
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, service)
                            .await;
                    });
                }
            }
        }
    });
    (format!("http://{addr}"), daemon, stop)
}

fn backend(url: &str) -> DockerBackend {
    DockerBackend::new(DockerConfig {
        host: DockerHost::Tcp(url.to_string()),
        api_version: "v1.43".to_string(),
        published_host: "127.0.0.1".to_string(),
        network: None,
    })
}

fn spec() -> ProxySpec {
    ProxySpec {
        id: "demo".to_string(),
        container_image: "image".to_string(),
        container_port: Some(3838),
        env: BTreeMap::from([("FOO".to_string(), "bar".to_string())]),
        ..ProxySpec::default()
    }
}

#[tokio::test]
async fn starting_an_instance_creates_starts_and_inspects_a_container() {
    let (url, daemon, _stop) = fake_daemon().await;
    let backend = backend(&url);
    let spec = spec();

    let containers = backend
        .start(StartRequest {
            spec: &spec,
            proxy_id: "p1",
            user_id: "alice",
            instance: "default",
        })
        .await
        .expect("started");

    assert_eq!(containers.len(), 1);
    assert_eq!(containers[0].id, "cid-1");
    assert_eq!(
        containers[0].target_uri.as_deref(),
        Some("http://127.0.0.1:32768")
    );
    assert_eq!(backend.container_ids("p1"), vec!["cid-1".to_string()]);

    let calls = daemon.calls.lock().expect("lock").clone();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0].method, "POST");
    assert_eq!(calls[0].path, "/v1.43/containers/create?name=p1");
    assert!(
        calls[0].body.contains(r#""Image":"image""#),
        "{}",
        calls[0].body
    );
    assert!(calls[0].body.contains("FOO=bar"), "{}", calls[0].body);
    assert!(
        calls[0].body.contains("SHINYPROXY_PROXY_ID=p1"),
        "{}",
        calls[0].body
    );
    assert!(
        calls[0].body.contains("SHINYPROXY_USERNAME=alice"),
        "{}",
        calls[0].body
    );
    assert!(
        calls[0]
            .body
            .contains(r#""PortBindings":{"3838/tcp":[{"HostIp":"0.0.0.0","HostPort":""}]}"#),
        "{}",
        calls[0].body
    );
    assert_eq!(calls[1].path, "/v1.43/containers/cid-1/start");
    assert_eq!(calls[2].path, "/v1.43/containers/cid-1/json");
}

#[tokio::test]
async fn a_named_host_port_is_published_as_given() {
    let (url, daemon, _stop) = fake_daemon().await;
    let backend = backend(&url);
    let mut spec = spec();
    spec.host_port = Some(8080);

    backend
        .start(StartRequest {
            spec: &spec,
            proxy_id: "p1",
            user_id: "alice",
            instance: "default",
        })
        .await
        .expect("started");

    let calls = daemon.calls.lock().expect("lock").clone();
    assert!(
        calls[0].body.contains(r#""HostPort":"8080""#),
        "{}",
        calls[0].body
    );
}

#[tokio::test]
async fn stopping_an_instance_removes_its_container() {
    let (url, daemon, _stop) = fake_daemon().await;
    let backend = backend(&url);
    let spec = spec();
    backend
        .start(StartRequest {
            spec: &spec,
            proxy_id: "p1",
            user_id: "alice",
            instance: "default",
        })
        .await
        .expect("started");

    backend.stop("p1").await.expect("stopped");
    assert!(backend.container_ids("p1").is_empty());

    let calls = daemon.calls.lock().expect("lock").clone();
    let last = calls.last().expect("a call");
    assert_eq!(last.method, "DELETE");
    assert_eq!(last.path, "/v1.43/containers/cid-1?force=true&v=true");
}

#[tokio::test]
async fn health_follows_the_daemon() {
    let (url, daemon, _stop) = fake_daemon().await;
    let backend = backend(&url);
    let spec = spec();
    backend
        .start(StartRequest {
            spec: &spec,
            proxy_id: "p1",
            user_id: "alice",
            instance: "default",
        })
        .await
        .expect("started");

    assert!(backend.healthy("p1").await.expect("healthy"));
    *daemon.running.lock().expect("lock") = false;
    assert!(!backend.healthy("p1").await.expect("healthy"));
}

#[tokio::test]
async fn pausing_and_resuming_reach_the_daemon() {
    let (url, daemon, _stop) = fake_daemon().await;
    let backend = backend(&url);
    let spec = spec();
    backend
        .start(StartRequest {
            spec: &spec,
            proxy_id: "p1",
            user_id: "alice",
            instance: "default",
        })
        .await
        .expect("started");

    backend.pause("p1").await.expect("paused");
    backend.resume("p1").await.expect("resumed");

    let calls = daemon.calls.lock().expect("lock").clone();
    assert_eq!(calls[3].path, "/v1.43/containers/cid-1/pause");
    assert_eq!(calls[4].path, "/v1.43/containers/cid-1/unpause");
}

#[tokio::test]
async fn a_definition_without_a_container_port_is_refused() {
    let (url, daemon, _stop) = fake_daemon().await;
    let backend = backend(&url);
    let mut spec = spec();
    spec.container_port = None;

    let result = backend
        .start(StartRequest {
            spec: &spec,
            proxy_id: "p1",
            user_id: "alice",
            instance: "default",
        })
        .await;
    assert!(result.is_err());
    assert!(
        daemon.calls.lock().expect("lock").is_empty(),
        "nothing was sent"
    );
}

#[tokio::test]
async fn a_daemon_error_becomes_a_backend_error() {
    let (url, daemon, _stop) = fake_daemon().await;
    *daemon.refuse_create.lock().expect("lock") = true;
    let backend = backend(&url);
    let spec = spec();

    let error = backend
        .start(StartRequest {
            spec: &spec,
            proxy_id: "p1",
            user_id: "alice",
            instance: "default",
        })
        .await
        .expect_err("refused");
    assert!(
        error.to_string().contains("no such image"),
        "the daemon's message is kept: {error}"
    );
}

#[tokio::test]
async fn the_engine_removes_a_container_that_never_answers() {
    let (url, daemon, _stop) = fake_daemon().await;
    let backend = Arc::new(backend(&url));
    let engine = Engine::new(
        backend,
        Arc::new(OnePerUser {
            default_max_instances: 1,
            max_total_instances: None,
        }),
        EngineConfig {
            readiness: Readiness {
                budget: Duration::from_millis(400),
                request_timeout: Duration::from_millis(100),
                fast_attempts: 2,
                fast_timeout: Duration::from_millis(50),
            },
            ..EngineConfig::default()
        },
    );

    // Nothing listens on the published port, so readiness never succeeds.
    let result = engine.start(&spec(), "alice", "default").await;
    assert!(result.is_err());
    assert!(engine.list().is_empty());

    let calls = daemon.calls.lock().expect("lock").clone();
    assert!(
        calls
            .iter()
            .any(|call| call.method == "DELETE" && call.path.contains("/containers/cid-1")),
        "the container was removed: {calls:?}"
    );
}
