use containerproxy::backend::ContainerBackend;
use containerproxy::dispatcher::OnePerUser;
use containerproxy::engine::{Engine, EngineConfig};
use containerproxy::events::Statistics;
use containerproxy::heartbeat::{HeartbeatConfig, ReleaseStrategy};
use containerproxy::model::{LoadBalancing, ProxySpec, ProxyStatus};
use containerproxy::readiness::Readiness;
use containerproxy_test::{Behaviour, TestBackend};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn spec(id: &str) -> ProxySpec {
    ProxySpec {
        id: id.to_string(),
        container_image: "image".to_string(),
        ..ProxySpec::default()
    }
}

fn engine(backend: Arc<TestBackend>, config: EngineConfig) -> Engine {
    Engine::new(
        backend,
        Arc::new(OnePerUser {
            default_max_instances: 1,
            max_total_instances: None,
        }),
        config,
    )
}

fn quick() -> EngineConfig {
    EngineConfig {
        readiness: Readiness {
            budget: Duration::from_millis(600),
            request_timeout: Duration::from_millis(100),
            fast_attempts: 2,
            fast_timeout: Duration::from_millis(50),
        },
        ..EngineConfig::default()
    }
}

#[tokio::test]
async fn an_instance_becomes_up_and_can_be_stopped() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(Arc::clone(&backend), quick());

    let proxy = engine
        .start(&spec("demo"), "alice", "default")
        .await
        .expect("up");
    assert_eq!(proxy.status, ProxyStatus::Up);
    assert_eq!(proxy.user_id, "alice");
    assert_eq!(backend.started(), vec![proxy.id.clone()]);
    assert_eq!(backend.running(), 1);
    assert!(engine.target(&proxy.id).is_some());

    engine.stop(&proxy.id, "test").await.expect("stopped");
    assert!(engine.get(&proxy.id).is_none());
    assert_eq!(backend.running(), 0);
    assert_eq!(backend.stopped(), vec![proxy.id]);
}

#[tokio::test]
async fn a_second_instance_of_one_app_for_one_user_is_refused() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(Arc::clone(&backend), quick());

    let first = engine
        .start(&spec("demo"), "alice", "default")
        .await
        .expect("up");
    let refused = engine.request_start(&spec("demo"), "alice", "second");
    assert!(refused.is_err());

    // Another user, and another app for the same user, are both fine.
    engine
        .start(&spec("demo"), "bob", "default")
        .await
        .expect("up");
    engine
        .start(&spec("other"), "alice", "default")
        .await
        .expect("up");
    assert_eq!(backend.running(), 3);
    assert!(engine.get(&first.id).is_some());
}

#[tokio::test]
async fn an_instance_that_never_answers_fails_and_leaves_nothing_behind() {
    let backend = Arc::new(TestBackend::with_behaviour(Behaviour::NeverAnswers));
    let engine = engine(Arc::clone(&backend), quick());

    let result = engine.start(&spec("demo"), "alice", "default").await;
    assert!(result.is_err());
    assert!(engine.list().is_empty());
    assert_eq!(backend.running(), 0, "the backend is told to clean up");
}

#[tokio::test]
async fn a_container_that_is_gone_fails_fast() {
    let backend = Arc::new(TestBackend::with_behaviour(Behaviour::Unhealthy));
    let engine = engine(Arc::clone(&backend), quick());

    let started = Instant::now();
    let result = engine.start(&spec("demo"), "alice", "default").await;
    assert!(result.is_err());
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "the wait ended before the budget: {:?}",
        started.elapsed()
    );
    assert!(engine.list().is_empty());
}

#[tokio::test]
async fn an_idle_instance_is_released() {
    let backend = Arc::new(TestBackend::new());
    let mut config = quick();
    config.heartbeat = HeartbeatConfig::new(Duration::from_millis(10), Duration::from_millis(50));
    let engine = engine(Arc::clone(&backend), config);

    let proxy = engine
        .start(&spec("demo"), "alice", "default")
        .await
        .expect("up");
    assert_eq!(engine.release_idle().await, 0, "a fresh instance is in use");

    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(engine.release_idle().await, 1);
    assert!(engine.get(&proxy.id).is_none());
    assert_eq!(backend.running(), 0);
}

#[tokio::test]
async fn a_heartbeat_keeps_an_instance_alive() {
    let backend = Arc::new(TestBackend::new());
    let mut config = quick();
    config.heartbeat = HeartbeatConfig::new(Duration::from_millis(10), Duration::from_millis(80));
    let engine = engine(Arc::clone(&backend), config);

    let proxy = engine
        .start(&spec("demo"), "alice", "default")
        .await
        .expect("up");
    tokio::time::sleep(Duration::from_millis(50)).await;
    engine.heartbeat(&proxy.id);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(engine.release_idle().await, 0, "the heartbeat was recent");
    assert!(engine.get(&proxy.id).is_some());
}

#[tokio::test]
async fn an_instance_that_lives_too_long_is_released() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(Arc::clone(&backend), quick());

    let mut definition = spec("demo");
    definition.max_lifetime = Some(Duration::from_millis(50));
    let proxy = engine
        .start(&definition, "alice", "default")
        .await
        .expect("up");

    assert_eq!(engine.enforce_max_lifetime().await, 0);
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(engine.enforce_max_lifetime().await, 1);
    assert!(engine.get(&proxy.id).is_none());
}

#[tokio::test]
async fn an_idle_instance_is_paused_when_that_is_the_strategy() {
    let backend = Arc::new(TestBackend::new());
    let mut config = quick();
    config.heartbeat = HeartbeatConfig::new(Duration::from_millis(10), Duration::from_millis(50));
    config.release_strategy = ReleaseStrategy::Pause;
    let engine = engine(Arc::clone(&backend), config);

    let proxy = engine
        .start(&spec("demo"), "alice", "default")
        .await
        .expect("up");
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(engine.release_idle().await, 1);
    assert_eq!(
        engine.get(&proxy.id).map(|proxy| proxy.status),
        Some(ProxyStatus::Paused)
    );
    assert_eq!(backend.running(), 1, "a paused container is not stopped");

    engine.resume(&proxy.id).await.expect("resumed");
    assert_eq!(
        engine.get(&proxy.id).map(|proxy| proxy.status),
        Some(ProxyStatus::Up)
    );
}

#[tokio::test]
async fn events_are_counted() {
    let backend = Arc::new(TestBackend::new());
    let statistics = Arc::new(Statistics::default());
    let engine = engine(Arc::clone(&backend), quick()).with_events(statistics.clone());

    let proxy = engine
        .start(&spec("demo"), "alice", "default")
        .await
        .expect("up");
    engine.stop(&proxy.id, "test").await.expect("stopped");

    let counts = statistics.counts();
    assert_eq!(counts.start_requested, 1);
    assert_eq!(counts.up, 1);
    assert_eq!(counts.stop_requested, 1);
    assert_eq!(counts.stopped, 1);
    assert_eq!(counts.failed, 0);
}

#[tokio::test]
async fn shutdown_stops_every_instance() {
    let backend = Arc::new(TestBackend::new());
    let dispatcher = Arc::new(OnePerUser {
        default_max_instances: 5,
        max_total_instances: None,
    });
    let engine = Engine::new(
        Arc::clone(&backend) as Arc<dyn ContainerBackend>,
        dispatcher,
        quick(),
    );

    engine
        .start(&spec("demo"), "alice", "one")
        .await
        .expect("up");
    engine
        .start(&spec("demo"), "alice", "two")
        .await
        .expect("up");
    assert_eq!(engine.shutdown().await, 2);
    assert!(engine.list().is_empty());
    assert_eq!(backend.running(), 0);
}

#[tokio::test]
async fn the_maintenance_task_releases_an_idle_instance() {
    let backend = Arc::new(TestBackend::new());
    let mut config = quick();
    config.heartbeat = HeartbeatConfig::new(Duration::from_millis(20), Duration::from_millis(40));
    config.max_lifetime_check_interval = Duration::from_millis(10_000);
    let engine = engine(Arc::clone(&backend), config);
    let maintenance = engine.spawn_maintenance();

    let proxy = engine
        .start(&spec("demo"), "alice", "default")
        .await
        .expect("up");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(engine.get(&proxy.id).is_none(), "the task released it");
    maintenance.abort();
}

#[tokio::test]
async fn an_instance_whose_container_died_is_released_and_counted() {
    let backend = Arc::new(TestBackend::new());
    let statistics = Arc::new(Statistics::default());
    let engine = engine(Arc::clone(&backend), quick()).with_events(statistics.clone());

    let proxy = engine
        .start(&spec("demo"), "alice", "default")
        .await
        .expect("up");
    assert_eq!(
        engine.release_crashed().await,
        0,
        "a healthy instance stays"
    );

    backend.crash(&proxy.id);
    assert_eq!(engine.release_crashed().await, 1);
    assert!(engine.get(&proxy.id).is_none());
    assert_eq!(backend.running(), 0);

    let counts = statistics.counts();
    assert_eq!(counts.crashed, 1);
    assert_eq!(counts.stopped, 1);
}

#[tokio::test]
async fn a_runtime_that_cannot_be_reached_is_not_a_crash() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(Arc::clone(&backend), quick());

    let proxy = engine
        .start(&spec("demo"), "alice", "default")
        .await
        .expect("up");
    backend.set_unreachable(true);
    assert_eq!(
        engine.release_crashed().await,
        0,
        "a question the runtime does not answer is not a crash"
    );
    assert!(engine.get(&proxy.id).is_some());

    backend.set_unreachable(false);
    backend.crash(&proxy.id);
    assert_eq!(engine.release_crashed().await, 1);
}

#[tokio::test]
async fn a_paused_instance_is_left_alone() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(Arc::clone(&backend), quick());

    let proxy = engine
        .start(&spec("demo"), "alice", "default")
        .await
        .expect("up");
    engine.pause(&proxy.id).await.expect("paused");
    backend.crash(&proxy.id);

    assert_eq!(engine.release_crashed().await, 0);
    assert!(engine.get(&proxy.id).is_some());
}

#[tokio::test]
async fn a_shared_container_that_died_takes_its_slots_with_it() {
    let backend = Arc::new(TestBackend::new());
    let statistics = Arc::new(Statistics::default());
    let engine = engine(Arc::clone(&backend), quick()).with_events(statistics.clone());

    let mut definition = spec("demo");
    definition.slots = Some(2);
    let alice = engine
        .start(&definition, "alice", "default")
        .await
        .expect("up");
    engine
        .start(&definition, "bob", "default")
        .await
        .expect("up");
    let container_id = alice.shared.clone().expect("a slot").container_id;

    backend.crash(&container_id);
    assert_eq!(engine.release_crashed().await, 1);
    assert!(engine.list().is_empty());
    assert!(engine.shared().is_empty());

    let counts = statistics.counts();
    assert_eq!(counts.shared_crashed, 1);
    assert_eq!(counts.crashed, 2);
}

#[tokio::test]
async fn the_maintenance_task_releases_an_instance_that_died() {
    let backend = Arc::new(TestBackend::new());
    let mut config = quick();
    config.heartbeat = HeartbeatConfig::new(Duration::from_millis(20), Duration::from_secs(60));
    config.max_lifetime_check_interval = Duration::from_millis(10_000);
    let engine = engine(Arc::clone(&backend), config);
    let maintenance = engine.spawn_maintenance();

    let proxy = engine
        .start(&spec("demo"), "alice", "default")
        .await
        .expect("up");
    backend.crash(&proxy.id);
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert!(engine.get(&proxy.id).is_none(), "the task released it");
    maintenance.abort();
}
fn single(id: &str) -> ProxySpec {
    ProxySpec {
        id: id.to_string(),
        container_image: "image".to_string(),
        single: true,
        ..ProxySpec::default()
    }
}

/// Ask for the one container of a definition that serves everybody, and wait
/// until it answers.
async fn up_single(engine: &Engine, id: &str) -> String {
    let proxy_id = engine
        .request_start(&single(id), "alice", "default")
        .expect("an instance");
    engine
        .wait_for_status(&proxy_id, ProxyStatus::Up, Duration::from_millis(2000))
        .await
        .expect("up");
    proxy_id
}

#[tokio::test]
async fn one_container_serves_everybody() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(Arc::clone(&backend), quick());

    assert_eq!(engine.ensure_singles(&[single("board")]), 1);
    let first = up_single(&engine, "board").await;
    assert!(engine.is_single(&first));
    assert_eq!(
        engine.get(&first).map(|proxy| proxy.user_id),
        Some(String::new()),
        "it belongs to nobody"
    );

    let second = engine
        .request_start(&single("board"), "bob", "default")
        .expect("an instance");
    assert_eq!(second, first, "everybody is sent to the same container");
    assert_eq!(
        backend.started().len(),
        1,
        "a second container is never started"
    );
    assert_eq!(engine.ensure_singles(&[single("board")]), 0);
    assert_eq!(engine.list().len(), 1);
}

#[tokio::test]
async fn a_single_container_is_not_released_for_being_idle() {
    let backend = Arc::new(TestBackend::new());
    let mut config = quick();
    config.heartbeat = HeartbeatConfig::new(Duration::from_millis(10), Duration::from_millis(50));
    let engine = engine(Arc::clone(&backend), config);

    let id = up_single(&engine, "board").await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(engine.release_idle().await, 0);
    assert!(engine.get(&id).is_some());
    assert_eq!(backend.running(), 1);
}

#[tokio::test]
async fn a_single_container_is_not_released_for_living_too_long() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(Arc::clone(&backend), quick());

    let mut definition = single("board");
    definition.max_lifetime = Some(Duration::from_millis(20));
    let id = engine
        .request_start(&definition, "alice", "default")
        .expect("an instance");
    engine
        .wait_for_status(&id, ProxyStatus::Up, Duration::from_millis(2000))
        .await
        .expect("up");
    tokio::time::sleep(Duration::from_millis(80)).await;

    assert_eq!(engine.enforce_max_lifetime().await, 0);
    assert!(engine.get(&id).is_some());
}

#[tokio::test]
async fn a_single_container_that_died_comes_back() {
    let backend = Arc::new(TestBackend::new());
    let statistics = Arc::new(Statistics::default());
    let engine = engine(Arc::clone(&backend), quick()).with_events(statistics.clone());

    let first = up_single(&engine, "board").await;
    backend.crash(&first);
    assert_eq!(engine.release_crashed().await, 1);
    assert!(engine.get(&first).is_none());

    let again = up_single(&engine, "board").await;
    assert_ne!(again, first, "a new container took its place");
    assert_eq!(backend.running(), 1);
    assert_eq!(statistics.counts().crashed, 1);
}
fn pool(id: &str, replicas: u32, how: LoadBalancing) -> ProxySpec {
    ProxySpec {
        id: id.to_string(),
        container_image: "image".to_string(),
        single: true,
        replicas: Some(replicas),
        load_balancing: how,
        ..ProxySpec::default()
    }
}

/// Start a pool and wait until every container of it answers.
async fn up_pool(engine: &Engine, definition: &ProxySpec) -> Vec<String> {
    let started = engine.ensure_singles(std::slice::from_ref(definition));
    assert_eq!(started as u32, definition.replicas.unwrap_or(1));
    let mut ids: Vec<String> = engine.list().into_iter().map(|proxy| proxy.id).collect();
    ids.sort();
    for id in &ids {
        engine
            .wait_for_status(id, ProxyStatus::Up, Duration::from_millis(2000))
            .await
            .expect("up");
    }
    ids
}

#[tokio::test]
async fn a_pool_starts_its_replicas_and_hands_them_out_in_turn() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(Arc::clone(&backend), quick());
    let definition = pool("board", 3, LoadBalancing::RoundRobin);

    let ids = up_pool(&engine, &definition).await;
    assert_eq!(ids.len(), 3);

    let mut handed = Vec::new();
    for _ in 0..6 {
        handed.push(
            engine
                .request_start(&definition, "alice", "default")
                .expect("an instance"),
        );
    }
    let distinct: std::collections::BTreeSet<&String> = handed.iter().collect();
    assert_eq!(distinct.len(), 3, "every replica is used: {handed:?}");
    assert_eq!(backend.started().len(), 3, "no fourth container");
}

#[tokio::test]
async fn sticky_hands_out_the_same_instance_to_everybody() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(Arc::clone(&backend), quick());
    let definition = pool("board", 3, LoadBalancing::Sticky);

    up_pool(&engine, &definition).await;
    let first = engine
        .request_start(&definition, "alice", "default")
        .expect("an instance");
    let second = engine
        .request_start(&definition, "bob", "default")
        .expect("an instance");
    assert_eq!(first, second);
}

#[tokio::test]
async fn least_connections_hands_out_the_instance_nobody_uses() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(Arc::clone(&backend), quick());
    let definition = pool("board", 2, LoadBalancing::LeastConnections);

    let ids = up_pool(&engine, &definition).await;
    let busy = engine.connections().guard(&ids[0]);
    let _also_busy = engine.connections().guard(&ids[0]);

    let picked = engine
        .request_start(&definition, "alice", "default")
        .expect("an instance");
    assert_eq!(picked, ids[1], "the instance with no connection");
    drop(busy);
}

#[tokio::test]
async fn a_pool_starts_again_what_crashed() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(Arc::clone(&backend), quick());
    let definition = pool("board", 2, LoadBalancing::RoundRobin);

    let ids = up_pool(&engine, &definition).await;
    backend.crash(&ids[0]);
    assert_eq!(engine.release_crashed().await, 1);

    let alive: Vec<String> = engine.list().into_iter().map(|proxy| proxy.id).collect();
    assert_eq!(alive.len(), 2, "the pool is full again: {alive:?}");
    assert!(!alive.contains(&ids[0]));
}

#[tokio::test]
async fn the_instances_of_one_user_are_chosen_in_turn() {
    let backend = Arc::new(TestBackend::new());
    let dispatcher = Arc::new(OnePerUser {
        default_max_instances: 5,
        max_total_instances: None,
    });
    let engine = Engine::new(
        Arc::clone(&backend) as Arc<dyn ContainerBackend>,
        dispatcher,
        quick(),
    );

    let mut definition = spec("demo");
    definition.load_balancing = LoadBalancing::RoundRobin;
    engine.start(&definition, "alice", "one").await.expect("up");
    engine.start(&definition, "alice", "two").await.expect("up");

    let picks: std::collections::BTreeSet<String> = (0..4)
        .map(|_| engine.select("demo", "alice").expect("an instance"))
        .collect();
    assert_eq!(picks.len(), 2, "both instances are used: {picks:?}");
    assert!(engine.select("demo", "bob").is_none(), "bob has none");
}
