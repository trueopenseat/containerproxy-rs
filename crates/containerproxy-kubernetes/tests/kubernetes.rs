use bytes::Bytes;
use containerproxy::backend::{ContainerBackend, StartRequest};
use containerproxy::dispatcher::OnePerUser;
use containerproxy::engine::{Engine, EngineConfig};
use containerproxy::model::ProxySpec;
use containerproxy::readiness::Readiness;
use containerproxy_kubernetes::{KubernetesBackend, KubernetesConfig};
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
    authorization: Option<String>,
}

/// A stand-in for the Kubernetes API server: it answers the calls the backend
/// makes and records them.
struct Api {
    calls: Mutex<Vec<Call>>,
    phase: Mutex<String>,
    exists: Mutex<bool>,
    refuse_pod: Mutex<bool>,
    refuse_service: Mutex<bool>,
}

fn json(status: StatusCode, body: &str) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("response")
}

async fn handle(
    state: Arc<Api>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let method = request.method().as_str().to_string();
    let path = request.uri().path().to_string();
    let authorization = request
        .headers()
        .get(http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let body = request
        .into_body()
        .collect()
        .await
        .map(|collected| collected.to_bytes())
        .unwrap_or_default();
    state.calls.lock().expect("lock").push(Call {
        method: method.clone(),
        path: path.clone(),
        body: String::from_utf8_lossy(&body).to_string(),
        authorization,
    });

    let response = match (method.as_str(), path.as_str()) {
        ("GET", "/version") => json(StatusCode::OK, r#"{"major":"1","minor":"30"}"#),
        ("POST", "/api/v1/namespaces/team/pods") => {
            if *state.refuse_pod.lock().expect("lock") {
                json(
                    StatusCode::CONFLICT,
                    r#"{"kind":"Status","reason":"AlreadyExists","message":"pods already exists","code":409}"#,
                )
            } else {
                json(StatusCode::CREATED, r#"{"kind":"Pod"}"#)
            }
        }
        ("POST", "/api/v1/namespaces/team/services") => {
            if *state.refuse_service.lock().expect("lock") {
                json(
                    StatusCode::FORBIDDEN,
                    r#"{"kind":"Status","reason":"Forbidden","message":"services is forbidden","code":403}"#,
                )
            } else {
                json(StatusCode::CREATED, r#"{"kind":"Service"}"#)
            }
        }
        ("GET", path) if path.starts_with("/api/v1/namespaces/team/pods/") => {
            if *state.exists.lock().expect("lock") {
                let phase = state.phase.lock().expect("lock").clone();
                json(
                    StatusCode::OK,
                    &format!(
                        r#"{{"kind":"Pod","status":{{"phase":"{phase}","containerStatuses":[{{"ready":true}}]}}}}"#
                    ),
                )
            } else {
                json(
                    StatusCode::NOT_FOUND,
                    r#"{"kind":"Status","reason":"NotFound","message":"pods not found","code":404}"#,
                )
            }
        }
        ("DELETE", _) => json(StatusCode::OK, r#"{"kind":"Status","status":"Success"}"#),
        _ => json(
            StatusCode::NOT_FOUND,
            r#"{"kind":"Status","reason":"NotFound","message":"the server could not find the requested resource","code":404}"#,
        ),
    };
    Ok(response)
}

async fn fake_api() -> (String, Arc<Api>, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let api = Arc::new(Api {
        calls: Mutex::new(Vec::new()),
        phase: Mutex::new("Running".to_string()),
        exists: Mutex::new(true),
        refuse_pod: Mutex::new(false),
        refuse_service: Mutex::new(false),
    });
    let (stop, mut stopped) = oneshot::channel();
    let state = Arc::clone(&api);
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
    (format!("http://{address}"), api, stop)
}

fn config(url: &str) -> KubernetesConfig {
    KubernetesConfig {
        base_url: url.to_string(),
        namespace: "team".to_string(),
        service_domain: "svc.cluster.local".to_string(),
        ..KubernetesConfig::default()
    }
}

fn backend(url: &str) -> KubernetesBackend {
    KubernetesBackend::new(config(url)).expect("a backend")
}

fn spec() -> ProxySpec {
    ProxySpec {
        id: "demo".to_string(),
        container_image: "registry.example/demo:1".to_string(),
        container_port: Some(3838),
        env: BTreeMap::from([("FOO".to_string(), "bar".to_string())]),
        ..ProxySpec::default()
    }
}

fn request(spec: &ProxySpec) -> StartRequest<'_> {
    StartRequest::private(spec, "p1", "alice", "default")
}

fn shared_request(spec: &ProxySpec, slots: u32) -> StartRequest<'_> {
    StartRequest::shared(spec, "s1", slots)
}

fn calls(api: &Api) -> Vec<Call> {
    api.calls.lock().expect("lock").clone()
}

fn is_dns_1123(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name.chars().all(|character| {
            character.is_ascii_lowercase() || character.is_ascii_digit() || character == '-'
        })
        && name.starts_with(|character: char| character.is_ascii_alphanumeric())
        && name.ends_with(|character: char| character.is_ascii_alphanumeric())
}

#[tokio::test]
async fn starting_an_instance_creates_a_pod_and_a_service() {
    let (url, api, _stop) = fake_api().await;
    let backend = backend(&url);
    let spec = spec();

    let containers = backend.start(request(&spec)).await.expect("started");

    let name = KubernetesBackend::resource_name("p1");
    assert_eq!(containers.len(), 1);
    assert_eq!(containers[0].id, name);
    assert_eq!(
        containers[0].target_uri.as_deref(),
        Some(format!("http://{name}.team.svc.cluster.local:3838").as_str())
    );

    let calls = calls(&api);
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].method, "POST");
    assert_eq!(calls[0].path, "/api/v1/namespaces/team/pods");
    let pod = &calls[0].body;
    assert!(pod.contains(r#""kind":"Pod""#), "{pod}");
    assert!(pod.contains(r#""namespace":"team""#), "{pod}");
    assert!(
        pod.contains(r#""image":"registry.example/demo:1""#),
        "{pod}"
    );
    assert!(pod.contains(r#""containerPort":3838"#), "{pod}");
    assert!(pod.contains(r#""restartPolicy":"Never""#), "{pod}");
    assert!(pod.contains(r#"{"name":"FOO","value":"bar"}"#), "{pod}");
    assert!(
        pod.contains(r#"{"name":"SHINYPROXY_USERNAME","value":"alice"}"#),
        "{pod}"
    );
    assert!(pod.contains(r#""containerproxy.instance-name":"#), "{pod}");

    assert_eq!(calls[1].path, "/api/v1/namespaces/team/services");
    let service = &calls[1].body;
    assert!(service.contains(r#""kind":"Service""#), "{service}");
    assert!(
        service.contains(&format!(
            r#""selector":{{"containerproxy.instance-name":"{name}"}}"#
        )),
        "{service}"
    );
    assert!(
        service.contains(r#""ports":[{"port":3838,"targetPort":3838}]"#),
        "{service}"
    );
}

#[tokio::test]
async fn a_shared_pod_has_one_port_per_slot() {
    let (url, api, _stop) = fake_api().await;
    let backend = backend(&url);
    let spec = spec();

    let containers = backend
        .start(shared_request(&spec, 3))
        .await
        .expect("started");

    let name = KubernetesBackend::resource_name("s1");
    let targets: Vec<String> = containers
        .iter()
        .filter_map(|container| container.target_uri.clone())
        .collect();
    assert_eq!(
        targets,
        vec![
            format!("http://{name}.team.svc.cluster.local:3838"),
            format!("http://{name}.team.svc.cluster.local:3839"),
            format!("http://{name}.team.svc.cluster.local:3840"),
        ]
    );

    let calls = calls(&api);
    let pod = &calls[0].body;
    for port in [3838, 3839, 3840] {
        assert!(
            pod.contains(&format!("{{\"containerPort\":{port}}}")),
            "port {port} is exposed: {pod}"
        );
    }
    assert!(
        pod.contains(r#"{"name":"CONTAINERPROXY_SLOTS","value":"3"}"#),
        "{pod}"
    );
    assert!(
        !pod.contains("SHINYPROXY_USERNAME"),
        "a pod without an owner carries nobody's name: {pod}"
    );

    let service = &calls[1].body;
    assert!(
        service.contains(
            r#""ports":[{"port":3838,"targetPort":3838},{"port":3839,"targetPort":3839},{"port":3840,"targetPort":3840}]"#
        ),
        "{service}"
    );
}

#[tokio::test]
async fn slots_that_do_not_fit_above_the_port_are_refused() {
    let (url, api, _stop) = fake_api().await;
    let backend = backend(&url);
    let mut spec = spec();
    spec.container_port = Some(65_535);

    let error = backend
        .start(shared_request(&spec, 2))
        .await
        .expect_err("refused");
    assert!(error.to_string().contains("do not fit"), "{error}");
    assert!(calls(&api).is_empty(), "nothing was sent");
}

#[tokio::test]
async fn the_name_of_an_instance_is_valid_and_stable() {
    for id in [
        "p1",
        "Alice",
        "alice",
        "Alice's App!!",
        "_leading",
        "trailing-",
        "a".repeat(200).as_str(),
        "",
        "ünïcode",
    ] {
        let name = KubernetesBackend::resource_name(id);
        assert!(is_dns_1123(&name), "{id:?} gave {name:?}");
        assert_eq!(
            name,
            KubernetesBackend::resource_name(id),
            "{id:?} is stable"
        );
    }
    assert_ne!(
        KubernetesBackend::resource_name("Alice"),
        KubernetesBackend::resource_name("alice"),
        "two ids that differ only in case stay apart"
    );
    assert_ne!(
        KubernetesBackend::resource_name("a-b"),
        KubernetesBackend::resource_name("a_b"),
        "two ids that rewrite to the same letters stay apart"
    );
}

#[tokio::test]
async fn a_token_is_sent_when_there_is_one() {
    let (url, api, _stop) = fake_api().await;
    let mut settings = config(&url);
    settings.token = Some("secret".to_string());
    let with_token = KubernetesBackend::new(settings).expect("a backend");
    let spec = spec();

    with_token.start(request(&spec)).await.expect("started");
    assert_eq!(
        calls(&api)[0].authorization.as_deref(),
        Some("Bearer secret")
    );

    let (url, api, _stop) = fake_api().await;
    let without_token = backend(&url);
    without_token.start(request(&spec)).await.expect("started");
    assert_eq!(calls(&api)[0].authorization, None);
}

#[tokio::test]
async fn stopping_an_instance_deletes_the_service_and_the_pod() {
    let (url, api, _stop) = fake_api().await;
    let backend = backend(&url);
    let spec = spec();
    backend.start(request(&spec)).await.expect("started");

    backend.stop("p1").await.expect("stopped");

    let name = KubernetesBackend::resource_name("p1");
    let calls = calls(&api);
    assert_eq!(calls[2].method, "DELETE");
    assert_eq!(
        calls[2].path,
        format!("/api/v1/namespaces/team/services/{name}")
    );
    assert_eq!(calls[3].method, "DELETE");
    assert_eq!(
        calls[3].path,
        format!("/api/v1/namespaces/team/pods/{name}")
    );
}

#[tokio::test]
async fn a_pod_that_is_gone_counts_as_gone_when_stopping() {
    let (url, _api, _stop) = fake_api().await;
    let backend = backend(&url);
    backend.stop("never-started").await.expect("stopped");
}

#[tokio::test]
async fn health_follows_the_phase_of_the_pod() {
    let (url, api, _stop) = fake_api().await;
    let backend = backend(&url);

    for (phase, expected) in [
        ("Pending", true),
        ("Running", true),
        ("Failed", false),
        ("Succeeded", false),
    ] {
        *api.phase.lock().expect("lock") = phase.to_string();
        assert_eq!(
            backend.healthy("p1").await.expect("healthy"),
            expected,
            "phase {phase}"
        );
    }

    *api.exists.lock().expect("lock") = false;
    assert!(!backend.healthy("p1").await.expect("healthy"));
}

#[tokio::test]
async fn volumes_become_host_paths_and_mounts() {
    let (url, api, _stop) = fake_api().await;
    let backend = backend(&url);
    let mut spec = spec();
    spec.volumes = vec![
        "/data:/srv/data".to_string(),
        "/logs:/var/log:ro".to_string(),
    ];

    backend.start(request(&spec)).await.expect("started");

    let pod = calls(&api)[0].body.clone();
    assert!(
        pod.contains(r#"{"name":"vol-0","hostPath":{"path":"/data"}}"#),
        "{pod}"
    );
    assert!(
        pod.contains(r#"{"name":"vol-0","mountPath":"/srv/data","readOnly":false}"#),
        "{pod}"
    );
    assert!(
        pod.contains(r#"{"name":"vol-1","mountPath":"/var/log","readOnly":true}"#),
        "{pod}"
    );
}

#[tokio::test]
async fn a_volume_that_is_not_source_and_target_is_refused() {
    let (url, api, _stop) = fake_api().await;
    let backend = backend(&url);
    let mut spec = spec();
    spec.volumes = vec!["/data".to_string()];

    let error = backend.start(request(&spec)).await.expect_err("refused");
    assert!(error.to_string().contains("/data"), "{error}");
    assert!(calls(&api).is_empty(), "nothing was sent");
}

#[tokio::test]
async fn a_definition_without_a_container_port_is_refused() {
    let (url, api, _stop) = fake_api().await;
    let backend = backend(&url);
    let mut spec = spec();
    spec.container_port = None;

    assert!(backend.start(request(&spec)).await.is_err());
    assert!(calls(&api).is_empty(), "nothing was sent");
}

#[tokio::test]
async fn an_api_error_keeps_the_message_of_the_server() {
    let (url, api, _stop) = fake_api().await;
    *api.refuse_pod.lock().expect("lock") = true;
    let backend = backend(&url);
    let spec = spec();

    let error = backend.start(request(&spec)).await.expect_err("refused");
    let message = error.to_string();
    assert!(message.contains("pods already exists"), "{message}");
    assert!(message.contains("AlreadyExists"), "{message}");
}

#[tokio::test]
async fn a_service_that_cannot_be_created_leaves_no_pod() {
    let (url, api, _stop) = fake_api().await;
    *api.refuse_service.lock().expect("lock") = true;
    let backend = backend(&url);
    let spec = spec();

    assert!(backend.start(request(&spec)).await.is_err());

    let name = KubernetesBackend::resource_name("p1");
    let calls = calls(&api);
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2].method, "DELETE");
    assert_eq!(
        calls[2].path,
        format!("/api/v1/namespaces/team/pods/{name}")
    );
}

#[tokio::test]
async fn pausing_is_not_supported() {
    let (url, _api, _stop) = fake_api().await;
    let backend = backend(&url);
    assert!(!backend.capabilities().pause);
    assert!(backend.pause("p1").await.is_err());
    assert!(backend.resume("p1").await.is_err());
}

#[tokio::test]
async fn the_engine_removes_an_instance_that_never_answers() {
    let (url, api, _stop) = fake_api().await;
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

    // Nothing answers on the service name, so readiness never succeeds.
    let result = engine.start(&spec(), "alice", "default").await;
    assert!(result.is_err());
    assert!(engine.list().is_empty());

    // The engine names the instance itself, so the name of the pod is read
    // back from the request that created it.
    let calls = calls(&api);
    let created: serde_json::Value =
        serde_json::from_str(&calls[0].body).expect("the pod that was created");
    let name = created["metadata"]["name"].as_str().expect("a name");
    assert!(
        calls
            .iter()
            .any(|call| call.method == "DELETE" && call.path.ends_with(&format!("/pods/{name}"))),
        "the pod was deleted: {calls:?}"
    );
    assert!(
        calls.iter().any(
            |call| call.method == "DELETE" && call.path.ends_with(&format!("/services/{name}"))
        ),
        "the service was deleted: {calls:?}"
    );
}
