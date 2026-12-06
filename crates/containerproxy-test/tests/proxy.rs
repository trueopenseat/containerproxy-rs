use bytes::Bytes;
use containerproxy::dispatcher::OnePerUser;
use containerproxy::engine::{Engine, EngineConfig};
use containerproxy::heartbeat::HeartbeatConfig;
use containerproxy::model::ProxySpec;
use containerproxy::readiness::Readiness;
use containerproxy_test::{TestBackend, gateway};
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use std::sync::Arc;
use std::time::Duration;
use tokio_tungstenite::tungstenite::Message;

fn spec() -> ProxySpec {
    ProxySpec {
        id: "demo".to_string(),
        display_name: None,
        container_image: "image".to_string(),
        max_instances: None,
        heartbeat_timeout: None,
        max_lifetime: None,
    }
}

fn config(rate: Duration, timeout: Duration) -> EngineConfig {
    EngineConfig {
        heartbeat: HeartbeatConfig::new(rate, timeout),
        readiness: Readiness {
            budget: Duration::from_millis(600),
            request_timeout: Duration::from_millis(100),
            fast_attempts: 2,
            fast_timeout: Duration::from_millis(50),
        },
        ..EngineConfig::default()
    }
}

async fn engine_and_gateway(
    rate: Duration,
    timeout: Duration,
) -> (Engine, gateway::Gateway, String) {
    let backend = Arc::new(TestBackend::new());
    let engine = Engine::new(
        backend,
        Arc::new(OnePerUser {
            default_max_instances: 1,
            max_total_instances: None,
        }),
        config(rate, timeout),
    );
    let gateway = gateway::serve(engine.clone()).await.expect("gateway");
    let proxy = engine.start(&spec(), "alice", "default").await.expect("up");
    (engine, gateway, proxy.id)
}

#[tokio::test]
async fn a_request_reaches_the_container() {
    let (_engine, gateway, id) =
        engine_and_gateway(Duration::from_secs(10), Duration::from_secs(60)).await;
    let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build_http();
    let uri = format!("http://{}/proxy/{id}/", gateway.addr)
        .parse()
        .expect("uri");

    let response = client.get(uri).await.expect("response");
    assert_eq!(response.status(), 200);
    let body = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    assert_eq!(String::from_utf8_lossy(&body), format!("hello from {id}\n"));
}

#[tokio::test]
async fn the_path_and_the_query_reach_the_container() {
    let (_engine, gateway, id) =
        engine_and_gateway(Duration::from_secs(10), Duration::from_secs(60)).await;
    let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build_http();
    let uri = format!("http://{}/proxy/{id}/echo?x=1&y=2", gateway.addr)
        .parse()
        .expect("uri");

    let body = client
        .get(uri)
        .await
        .expect("response")
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    assert_eq!(String::from_utf8_lossy(&body), "/echo?x=1&y=2\n");
}

#[tokio::test]
async fn a_request_body_reaches_the_container() {
    let (_engine, gateway, id) =
        engine_and_gateway(Duration::from_secs(10), Duration::from_secs(60)).await;
    let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build_http();
    let uri: http::Uri = format!("http://{}/proxy/{id}/echo", gateway.addr)
        .parse()
        .expect("uri");

    let request = hyper::Request::builder()
        .method("POST")
        .uri(uri)
        .body(Full::new(Bytes::from_static(b"a payload")))
        .expect("request");
    let body = client
        .request(request)
        .await
        .expect("response")
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    assert_eq!(String::from_utf8_lossy(&body), "a payload");
}

#[tokio::test]
async fn a_proxied_request_counts_as_a_heartbeat() {
    let (engine, gateway, id) =
        engine_and_gateway(Duration::from_millis(50), Duration::from_millis(400)).await;
    let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build_http();
    let uri = format!("http://{}/proxy/{id}/", gateway.addr)
        .parse()
        .expect("uri");

    tokio::time::sleep(Duration::from_millis(150)).await;
    let before = engine.heartbeats().last(&id).expect("a heartbeat");
    client.get(uri).await.expect("response");
    let after = engine.heartbeats().last(&id).expect("a heartbeat");
    assert!(after > before, "the request refreshed the heartbeat");
}

#[tokio::test]
async fn a_websocket_is_tunnelled_and_echoed() {
    let (engine, gateway, id) =
        engine_and_gateway(Duration::from_millis(50), Duration::from_secs(60)).await;
    let url = format!("ws://{}/proxy/{id}/ws", gateway.addr);

    let (mut socket, response) = tokio_tungstenite::connect_async(&url)
        .await
        .expect("connected");
    assert_eq!(response.status(), 101);

    let before = engine.heartbeats().last(&id).expect("a heartbeat");
    socket
        .send(Message::Text("hello".into()))
        .await
        .expect("sent");
    // The proxy may ping an idle browser first; the echo is the first text frame.
    let reply = loop {
        let message = socket.next().await.expect("a message").expect("no error");
        if let Message::Text(text) = message {
            break text;
        }
    };
    assert_eq!(reply.as_str(), "hello");
    let after = engine.heartbeats().last(&id).expect("a heartbeat");
    assert!(after > before, "traffic from the browser is a heartbeat");
}

#[tokio::test]
async fn an_idle_websocket_is_pinged_and_the_pong_counts() {
    let (engine, gateway, id) =
        engine_and_gateway(Duration::from_millis(60), Duration::from_secs(60)).await;
    let url = format!("ws://{}/proxy/{id}/ws", gateway.addr);
    let (mut socket, _response) = tokio_tungstenite::connect_async(&url)
        .await
        .expect("connected");

    let before = engine.heartbeats().last(&id).expect("a heartbeat");
    let message = tokio::time::timeout(Duration::from_millis(600), socket.next())
        .await
        .expect("a frame arrives")
        .expect("a message")
        .expect("no error");
    assert!(
        matches!(message, Message::Ping(_)),
        "the proxy pinged the idle browser: {message:?}"
    );
    socket.flush().await.expect("the pong is sent");

    tokio::time::sleep(Duration::from_millis(100)).await;
    let after = engine.heartbeats().last(&id).expect("a heartbeat");
    assert!(after > before, "the pong refreshed the heartbeat");
}
