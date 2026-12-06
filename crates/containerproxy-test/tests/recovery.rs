//! What a server does with the instances a previous run left behind.

use containerproxy::backend::ContainerBackend;
use containerproxy::dispatcher::OnePerUser;
use containerproxy::engine::{Engine, EngineConfig};
use containerproxy::model::{ProxySpec, ProxyStatus};
use containerproxy::readiness::Readiness;
use containerproxy::store::{MemoryStore, StateStore};
use containerproxy_test::TestBackend;
use std::sync::Arc;
use std::time::Duration;

fn spec() -> ProxySpec {
    ProxySpec {
        id: "demo".to_string(),
        container_image: "image".to_string(),
        ..ProxySpec::default()
    }
}

fn shared_spec() -> ProxySpec {
    ProxySpec {
        slots: Some(2),
        ..spec()
    }
}

fn engine(backend: Arc<TestBackend>, store: Arc<MemoryStore>) -> Engine {
    Engine::new(
        backend,
        Arc::new(OnePerUser {
            default_max_instances: 1,
            max_total_instances: None,
        }),
        EngineConfig {
            readiness: Readiness {
                budget: Duration::from_millis(600),
                request_timeout: Duration::from_millis(100),
                fast_attempts: 2,
                fast_timeout: Duration::from_millis(50),
            },
            ..EngineConfig::default()
        },
    )
    .with_store(store)
}

#[tokio::test]
async fn an_instance_is_taken_up_again_after_a_restart() {
    let backend = Arc::new(TestBackend::new());
    let store = Arc::new(MemoryStore::new());

    let first = engine(backend.clone(), store.clone());
    let proxy = first.start(&spec(), "alice", "default").await.expect("up");
    drop(first);

    let second = engine(backend.clone(), store.clone());
    assert!(second.list().is_empty(), "nothing is known before recovery");

    let report = second.recover(&[spec()]).await;
    assert_eq!(report.adopted, vec![proxy.id.clone()]);
    assert!(report.gone.is_empty());

    let adopted = second.get(&proxy.id).expect("the instance is back");
    assert_eq!(adopted.status, ProxyStatus::Up);
    assert_eq!(adopted.user_id, "alice");
    assert!(second.target(&proxy.id).is_some());
}

#[tokio::test]
async fn an_instance_whose_container_is_gone_is_forgotten() {
    let backend = Arc::new(TestBackend::new());
    let store = Arc::new(MemoryStore::new());

    let first = engine(backend.clone(), store.clone());
    let proxy = first.start(&spec(), "alice", "default").await.expect("up");
    drop(first);

    // The container dies while the server is down.
    backend
        .stop(&proxy.id)
        .await
        .expect("the container is gone");

    let second = engine(backend.clone(), store.clone());
    let report = second.recover(&[spec()]).await;
    assert_eq!(report.gone, vec![proxy.id.clone()]);
    assert!(report.adopted.is_empty());
    assert!(second.list().is_empty());
    assert!(
        store.load().expect("loaded").is_empty(),
        "and it is forgotten"
    );
}

#[tokio::test]
async fn an_instance_of_an_unknown_definition_is_left_alone() {
    let backend = Arc::new(TestBackend::new());
    let store = Arc::new(MemoryStore::new());

    let first = engine(backend.clone(), store.clone());
    let proxy = first.start(&spec(), "alice", "default").await.expect("up");
    drop(first);

    let second = engine(backend.clone(), store.clone());
    let report = second.recover(&[]).await;
    assert_eq!(report.unknown, vec![proxy.id.clone()]);
    assert!(second.list().is_empty());
    assert_eq!(
        store.load().expect("loaded").len(),
        1,
        "the record stays for an operator to look at"
    );
    assert_eq!(backend.running(), 1, "and so does the container");
}

#[tokio::test]
async fn a_shared_container_and_its_slots_are_taken_up_again() {
    let backend = Arc::new(TestBackend::new());
    let store = Arc::new(MemoryStore::new());

    let first = engine(backend.clone(), store.clone());
    let alice = first
        .start(&shared_spec(), "alice", "default")
        .await
        .expect("up");
    let bob = first
        .start(&shared_spec(), "bob", "default")
        .await
        .expect("up");
    let container_id = alice.shared.clone().expect("a slot").container_id;
    drop(first);

    let second = engine(backend.clone(), store.clone());
    let report = second.recover(&[shared_spec()]).await;
    assert_eq!(report.adopted_shared, vec![container_id]);
    let mut adopted = report.adopted.clone();
    adopted.sort();
    let mut expected = vec![alice.id.clone(), bob.id.clone()];
    expected.sort();
    assert_eq!(adopted, expected);

    let shared = second.shared();
    assert_eq!(shared.len(), 1);
    assert_eq!(shared[0].claimed_slots().count(), 2);
    for proxy in [alice, bob] {
        let back = second.get(&proxy.id).expect("the instance is back");
        assert_eq!(back.status, ProxyStatus::Up);
        assert!(second.target(&proxy.id).is_some());
    }
}

#[tokio::test]
async fn stopping_an_adopted_instance_removes_it_from_the_store() {
    let backend = Arc::new(TestBackend::new());
    let store = Arc::new(MemoryStore::new());

    let first = engine(backend.clone(), store.clone());
    let proxy = first.start(&spec(), "alice", "default").await.expect("up");
    drop(first);

    let second = engine(backend.clone(), store.clone());
    second.recover(&[spec()]).await;
    second.stop(&proxy.id, "test").await.expect("stopped");

    assert!(store.load().expect("loaded").is_empty());
    assert_eq!(backend.running(), 0);
}

#[tokio::test]
async fn a_container_of_an_unknown_definition_can_be_stopped() {
    let backend = Arc::new(TestBackend::new());
    let store = Arc::new(MemoryStore::new());

    let first = engine(backend.clone(), store.clone());
    let proxy = first.start(&spec(), "alice", "default").await.expect("up");
    drop(first);

    let second = engine(backend.clone(), store.clone());
    let report = second.recover(&[]).await;
    assert_eq!(report.unknown, vec![proxy.id.clone()]);

    second.stop_unknown(&proxy.id).await.expect("stopped");
    assert!(
        store.load().expect("loaded").is_empty(),
        "the record is forgotten"
    );
    assert_eq!(backend.running(), 0, "and the container is gone");

    assert!(
        second.stop_unknown(&proxy.id).await.is_err(),
        "there is nothing left to stop"
    );
}

#[tokio::test]
async fn an_instance_this_server_knows_is_not_an_unknown_one() {
    let backend = Arc::new(TestBackend::new());
    let store = Arc::new(MemoryStore::new());
    let engine = engine(backend.clone(), store.clone());
    let proxy = engine.start(&spec(), "alice", "default").await.expect("up");

    let error = engine.stop_unknown(&proxy.id).await.expect_err("refused");
    assert_eq!(
        error,
        containerproxy::error::Error::NotOrphan(proxy.id.clone())
    );
    assert!(engine.get(&proxy.id).is_some(), "and it keeps running");
}

#[tokio::test]
async fn stopping_an_unknown_shared_container_forgets_its_slots_too() {
    let backend = Arc::new(TestBackend::new());
    let store = Arc::new(MemoryStore::new());

    let first = engine(backend.clone(), store.clone());
    let alice = first
        .start(&shared_spec(), "alice", "default")
        .await
        .expect("up");
    first
        .start(&shared_spec(), "bob", "default")
        .await
        .expect("up");
    let container_id = alice.shared.clone().expect("a slot").container_id;
    drop(first);

    let second = engine(backend.clone(), store.clone());
    second.recover(&[]).await;
    second.stop_unknown(&container_id).await.expect("stopped");

    assert!(store.load().expect("loaded").is_empty());
    assert!(store.load_shared().expect("loaded").is_empty());
    assert_eq!(backend.running(), 0);
}
