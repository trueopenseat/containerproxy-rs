//! What a server can show about itself: the counters, the last events, and
//! the Prometheus text.

use containerproxy::dispatcher::OnePerUser;
use containerproxy::engine::{Engine, EngineConfig};
use containerproxy::events::{Event, EventSinks, Statistics};
use containerproxy::metrics::{RecentEvents, prometheus};
use containerproxy::model::ProxySpec;
use containerproxy::readiness::Readiness;
use containerproxy_test::TestBackend;
use std::sync::Arc;
use std::time::Duration;

fn spec(slots: Option<u32>) -> ProxySpec {
    ProxySpec {
        id: "demo".to_string(),
        container_image: "image".to_string(),
        slots,
        ..ProxySpec::default()
    }
}

fn engine(
    backend: Arc<TestBackend>,
    statistics: Arc<Statistics>,
    recent: Arc<RecentEvents>,
) -> Engine {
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
    .with_events(Arc::new(EventSinks::new(vec![statistics, recent])))
}

#[tokio::test]
async fn the_text_shows_what_is_running() {
    let statistics = Arc::new(Statistics::default());
    let recent = Arc::new(RecentEvents::new(10));
    let engine = engine(
        Arc::new(TestBackend::new()),
        statistics.clone(),
        recent.clone(),
    );

    let proxy = engine
        .start(&spec(None), "alice", "default")
        .await
        .expect("up");
    let text = prometheus(&engine, &statistics);

    assert!(
        text.contains("containerproxy_instances{status=\"up\"} 1\n"),
        "{text}"
    );
    assert!(
        text.contains("containerproxy_instances{status=\"new\"} 0\n"),
        "{text}"
    );
    assert!(
        text.contains("containerproxy_shared_containers 0\n"),
        "{text}"
    );
    assert!(
        text.contains("containerproxy_events_total{event=\"start-requested\"} 1\n"),
        "{text}"
    );
    assert!(
        text.contains("containerproxy_events_total{event=\"up\"} 1\n"),
        "{text}"
    );

    engine.stop(&proxy.id, "test").await.expect("stopped");
    let text = prometheus(&engine, &statistics);
    assert!(
        text.contains("containerproxy_instances{status=\"up\"} 0\n"),
        "{text}"
    );
    assert!(
        text.contains("containerproxy_events_total{event=\"stopped\"} 1\n"),
        "{text}"
    );
}

#[tokio::test]
async fn the_text_shows_shared_containers_and_their_slots() {
    let statistics = Arc::new(Statistics::default());
    let recent = Arc::new(RecentEvents::new(10));
    let engine = engine(Arc::new(TestBackend::new()), statistics.clone(), recent);

    engine
        .start(&spec(Some(3)), "alice", "default")
        .await
        .expect("up");
    let text = prometheus(&engine, &statistics);

    assert!(
        text.contains("containerproxy_shared_containers 1\n"),
        "{text}"
    );
    assert!(
        text.contains("containerproxy_slots{state=\"in-use\"} 1\n"),
        "{text}"
    );
    assert!(
        text.contains("containerproxy_slots{state=\"free\"} 2\n"),
        "{text}"
    );
    assert!(
        text.contains("containerproxy_events_total{event=\"shared-started\"} 1\n"),
        "{text}"
    );
}

#[tokio::test]
async fn the_last_events_are_kept() {
    let statistics = Arc::new(Statistics::default());
    let recent = Arc::new(RecentEvents::new(3));
    let engine = engine(Arc::new(TestBackend::new()), statistics, recent.clone());

    let proxy = engine
        .start(&spec(None), "alice", "default")
        .await
        .expect("up");
    engine.stop(&proxy.id, "test").await.expect("stopped");

    // Four events happened and three are kept: the oldest one is dropped.
    let events = recent.events();
    assert_eq!(events.len(), 3, "{events:?}");
    assert!(matches!(events[0], Event::Up { .. }));
    assert!(matches!(events[1], Event::StopRequested { .. }));
    assert!(matches!(events[2], Event::Stopped { .. }));
}
