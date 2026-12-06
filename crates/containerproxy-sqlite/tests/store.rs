use containerproxy::dispatcher::OnePerUser;
use containerproxy::engine::{Engine, EngineConfig};
use containerproxy::model::{Proxy, ProxySpec, ProxyStatus, SharedContainer, Slot};
use containerproxy::readiness::Readiness;
use containerproxy::store::StateStore;
use containerproxy_sqlite::SqliteStore;
use containerproxy_test::TestBackend;
use std::sync::Arc;
use std::time::Duration;

fn proxy(id: &str) -> Proxy {
    Proxy {
        id: id.to_string(),
        spec_id: "demo".to_string(),
        user_id: "alice".to_string(),
        instance: "default".to_string(),
        status: ProxyStatus::Up,
        containers: Vec::new(),
        shared: None,
    }
}

fn shared(id: &str) -> SharedContainer {
    SharedContainer {
        id: id.to_string(),
        spec_id: "demo".to_string(),
        status: ProxyStatus::Up,
        containers: Vec::new(),
        slots: vec![Slot {
            id: "slot-0".to_string(),
            user_id: Some("alice".to_string()),
            target_uri: Some("http://127.0.0.1:3838".to_string()),
        }],
    }
}

#[test]
fn what_is_saved_comes_back() {
    let store = SqliteStore::in_memory().expect("a store");
    store.save(&proxy("p1")).expect("saved");
    store.save(&proxy("p2")).expect("saved");
    store.save_shared(&shared("s1")).expect("saved");

    let loaded = store.load().expect("loaded");
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded[0], proxy("p1"));
    assert_eq!(store.load_shared().expect("loaded"), vec![shared("s1")]);
}

#[test]
fn saving_twice_replaces_the_first() {
    let store = SqliteStore::in_memory().expect("a store");
    store.save(&proxy("p1")).expect("saved");
    let mut changed = proxy("p1");
    changed.status = ProxyStatus::Stopped;
    store.save(&changed).expect("saved");

    assert_eq!(store.load().expect("loaded"), vec![changed]);
}

#[test]
fn removing_and_clearing_leave_nothing() {
    let store = SqliteStore::in_memory().expect("a store");
    store.save(&proxy("p1")).expect("saved");
    store.save(&proxy("p2")).expect("saved");
    store.save_shared(&shared("s1")).expect("saved");

    store.remove("p1").expect("removed");
    assert_eq!(store.load().expect("loaded").len(), 1);
    store.remove_shared("s1").expect("removed");
    assert!(store.load_shared().expect("loaded").is_empty());

    store.clear().expect("cleared");
    assert!(store.load().expect("loaded").is_empty());
}

#[test]
fn what_is_saved_survives_a_reopen() {
    let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("reopen.sqlite");
    let _ = std::fs::remove_file(&path);

    {
        let store = SqliteStore::open(&path).expect("a store");
        store.save(&proxy("p1")).expect("saved");
        store.save_shared(&shared("s1")).expect("saved");
    }
    {
        let store = SqliteStore::open(&path).expect("the same store");
        assert_eq!(store.load().expect("loaded"), vec![proxy("p1")]);
        assert_eq!(store.load_shared().expect("loaded"), vec![shared("s1")]);
    }

    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn an_instance_survives_a_restart_of_the_server() {
    let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("engine.sqlite");
    let _ = std::fs::remove_file(&path);

    let backend = Arc::new(TestBackend::new());
    let spec = ProxySpec {
        id: "demo".to_string(),
        container_image: "image".to_string(),
        ..ProxySpec::default()
    };
    let config = EngineConfig {
        readiness: Readiness {
            budget: Duration::from_millis(600),
            request_timeout: Duration::from_millis(100),
            fast_attempts: 2,
            fast_timeout: Duration::from_millis(50),
        },
        ..EngineConfig::default()
    };
    let dispatcher = Arc::new(OnePerUser {
        default_max_instances: 1,
        max_total_instances: None,
    });

    let id = {
        let store = Arc::new(SqliteStore::open(&path).expect("a store"));
        let engine =
            Engine::new(backend.clone(), dispatcher.clone(), config.clone()).with_store(store);
        let proxy = engine.start(&spec, "alice", "default").await.expect("up");
        proxy.id
    };

    // A new server, a new store handle, the same file.
    let store = Arc::new(SqliteStore::open(&path).expect("the same store"));
    let engine = Engine::new(backend.clone(), dispatcher, config).with_store(store.clone());
    let report = engine.recover(std::slice::from_ref(&spec)).await;

    assert_eq!(report.adopted, vec![id.clone()]);
    assert_eq!(engine.get(&id).expect("back").status, ProxyStatus::Up);

    engine.stop(&id, "test").await.expect("stopped");
    assert!(store.load().expect("loaded").is_empty());
    assert_eq!(backend.running(), 0);

    let _ = std::fs::remove_file(&path);
}
