//! Containers that serve several users: one slot per user, containers
//! started ahead of time, and what happens when a slot is given back.

use containerproxy::backend::{BoxFuture, ContainerBackend, StartRequest};
use containerproxy::dispatcher::OnePerUser;
use containerproxy::engine::{Engine, EngineConfig};
use containerproxy::error::Result;
use containerproxy::model::{Container, ProxySpec, ProxyStatus};
use containerproxy::readiness::Readiness;
use containerproxy_test::{Behaviour, TestBackend};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn shared_spec(slots: u32, pre_initialise: Option<u32>) -> ProxySpec {
    ProxySpec {
        id: "demo".to_string(),
        container_image: "image".to_string(),
        slots: Some(slots),
        pre_initialise,
        ..ProxySpec::default()
    }
}

fn engine(backend: Arc<dyn ContainerBackend>) -> Engine {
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
}

async fn wait_shared_up(engine: &Engine, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let shared = engine.shared();
        if shared.len() >= count && shared.iter().all(|c| c.status == ProxyStatus::Up) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the shared containers did not come up: {shared:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn two_users_share_one_container() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(backend.clone());

    let alice = engine
        .start(&shared_spec(2, None), "alice", "default")
        .await
        .expect("alice is up");
    let bob = engine
        .start(&shared_spec(2, None), "bob", "default")
        .await
        .expect("bob is up");

    assert_eq!(backend.started().len(), 1, "one container was started");
    let shared = engine.shared();
    assert_eq!(shared.len(), 1);
    assert_eq!(shared[0].claimed_slots().count(), 2);
    assert_eq!(shared[0].free_slots().count(), 0);

    let alice_slot = alice.shared.as_ref().expect("alice holds a slot");
    let bob_slot = bob.shared.as_ref().expect("bob holds a slot");
    assert_eq!(alice_slot.container_id, bob_slot.container_id);
    assert_ne!(alice_slot.slot, bob_slot.slot);

    let alice_target = engine.target(&alice.id).expect("alice has an address");
    let bob_target = engine.target(&bob.id).expect("bob has an address");
    assert_ne!(alice_target, bob_target, "each slot has its own address");
}

#[tokio::test]
async fn a_user_beyond_the_slots_gets_a_second_container() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(backend.clone());
    let spec = shared_spec(2, None);

    engine.start(&spec, "alice", "default").await.expect("up");
    engine.start(&spec, "bob", "default").await.expect("up");
    engine.start(&spec, "carol", "default").await.expect("up");

    assert_eq!(backend.started().len(), 2);
    assert_eq!(engine.shared().len(), 2);
    assert_eq!(engine.list().len(), 3);
}

#[tokio::test]
async fn the_container_stays_while_somebody_still_holds_a_slot() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(backend.clone());
    let spec = shared_spec(2, None);

    let alice = engine.start(&spec, "alice", "default").await.expect("up");
    let bob = engine.start(&spec, "bob", "default").await.expect("up");

    engine.stop(&alice.id, "test").await.expect("stopped");
    assert_eq!(backend.running(), 1, "bob still holds a slot");
    assert_eq!(engine.shared().len(), 1);
    assert_eq!(engine.shared()[0].claimed_slots().count(), 1);

    engine.stop(&bob.id, "test").await.expect("stopped");
    assert_eq!(backend.running(), 0, "nobody holds a slot any more");
    assert!(engine.shared().is_empty());
    assert!(engine.list().is_empty());
}

#[tokio::test]
async fn a_slot_that_is_released_is_handed_out_again() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(backend.clone());
    let spec = shared_spec(2, None);

    let alice = engine.start(&spec, "alice", "default").await.expect("up");
    let bob = engine.start(&spec, "bob", "default").await.expect("up");
    let freed = alice.shared.clone().expect("a slot").slot;

    engine.stop(&alice.id, "test").await.expect("stopped");
    let carol = engine.start(&spec, "carol", "default").await.expect("up");

    assert_eq!(backend.started().len(), 1, "no new container was started");
    assert_eq!(carol.shared.as_ref().expect("a slot").slot, freed);
    assert_eq!(
        bob.shared.as_ref().expect("a slot").container_id,
        carol.shared.as_ref().expect("a slot").container_id
    );
}

#[tokio::test]
async fn containers_are_started_ahead_of_time() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(backend.clone());
    let spec = shared_spec(2, Some(2));

    assert_eq!(engine.pre_initialise(std::slice::from_ref(&spec)), 2);
    wait_shared_up(&engine, 2).await;
    assert_eq!(engine.list().len(), 0, "nobody holds a slot yet");
    assert_eq!(backend.started().len(), 2);

    let alice = engine.start(&spec, "alice", "default").await.expect("up");
    assert_eq!(
        backend.started().len(),
        2,
        "no container was started for her"
    );
    assert!(alice.shared.is_some());
    assert_eq!(engine.shared()[0].claimed_slots().count(), 1);
}

#[tokio::test]
async fn a_container_started_ahead_of_time_is_kept_warm() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(backend.clone());
    let spec = shared_spec(2, Some(1));

    engine.pre_initialise(std::slice::from_ref(&spec));
    wait_shared_up(&engine, 1).await;

    let alice = engine.start(&spec, "alice", "default").await.expect("up");
    engine.stop(&alice.id, "test").await.expect("stopped");

    assert_eq!(
        backend.running(),
        1,
        "the container stays for the next user"
    );
    assert_eq!(engine.shared().len(), 1);
}

#[tokio::test]
async fn a_definition_without_slots_is_not_started_ahead_of_time() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(backend.clone());
    let spec = ProxySpec {
        id: "private".to_string(),
        container_image: "image".to_string(),
        pre_initialise: Some(2),
        ..ProxySpec::default()
    };

    assert_eq!(engine.pre_initialise(&[spec]), 0);
    assert!(engine.shared().is_empty());
    assert!(backend.started().is_empty());
}

#[tokio::test]
async fn an_instance_in_a_shared_container_cannot_be_paused() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(backend.clone());

    let alice = engine
        .start(&shared_spec(2, None), "alice", "default")
        .await
        .expect("up");
    assert!(engine.pause(&alice.id).await.is_err());
    assert!(engine.resume(&alice.id).await.is_err());
}

#[tokio::test]
async fn shutdown_stops_the_shared_containers() {
    let backend = Arc::new(TestBackend::new());
    let engine = engine(backend.clone());
    let spec = shared_spec(2, Some(1));

    engine.pre_initialise(std::slice::from_ref(&spec));
    wait_shared_up(&engine, 1).await;
    engine.start(&spec, "alice", "default").await.expect("up");

    engine.shutdown().await;
    assert_eq!(backend.running(), 0);
    assert!(engine.shared().is_empty());
    assert!(engine.list().is_empty());
}

#[tokio::test]
async fn a_container_that_never_answers_fails_everybody_in_it() {
    let backend = Arc::new(TestBackend::with_behaviour(Behaviour::NeverAnswers));
    let engine = engine(backend.clone());

    let result = engine
        .start(&shared_spec(2, None), "alice", "default")
        .await;
    assert!(result.is_err());
    assert!(engine.list().is_empty(), "no instance is left behind");
    assert!(engine.shared().is_empty(), "no container is left behind");
    assert_eq!(backend.running(), 0);
}

/// A backend that answers a shared request with one address only.
struct ShortBackend {
    inner: TestBackend,
}

impl ContainerBackend for ShortBackend {
    fn name(&self) -> &'static str {
        "short"
    }

    fn start<'a>(&'a self, request: StartRequest<'a>) -> BoxFuture<'a, Result<Vec<Container>>> {
        Box::pin(async move {
            let mut containers = self.inner.start(request).await?;
            containers.truncate(1);
            Ok(containers)
        })
    }

    fn stop<'a>(&'a self, proxy_id: &'a str) -> BoxFuture<'a, Result<()>> {
        self.inner.stop(proxy_id)
    }
}

#[tokio::test]
async fn a_backend_that_reports_too_few_addresses_is_refused() {
    let backend = Arc::new(ShortBackend {
        inner: TestBackend::new(),
    });
    let engine = engine(backend.clone());

    let result = engine
        .start(&shared_spec(3, None), "alice", "default")
        .await;
    let error = result.expect_err("refused");
    assert!(
        error.to_string().contains("1 addresses for 3 slots"),
        "{error}"
    );
    assert!(engine.shared().is_empty());
    assert!(engine.list().is_empty());
    assert_eq!(backend.inner.running(), 0);
}
