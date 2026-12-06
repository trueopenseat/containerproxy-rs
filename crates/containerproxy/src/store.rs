//! Where the engine keeps what it knows, so that a server can pick its
//! instances up again after a restart.
//!
//! Two implementations ship with the engine: `MemoryStore`, which is the
//! default and forgets everything when the process ends, and the SQLite store
//! in the `containerproxy-sqlite` crate.
//!
//! What a store is not: a way to run several active servers against one
//! database. Nothing here leases an instance to one server, so two servers
//! that recover the same state would both serve the same instances. The store
//! makes one server restartable; a cluster needs a lease on top of it.

use crate::error::Result;
use crate::model::{Proxy, SharedContainer};
use std::collections::BTreeMap;
use std::sync::Mutex;

/// What the engine asks of a store. Every method may fail; the engine treats a
/// failure as an event and carries on, because losing the record of an
/// instance must not stop the instance from working.
pub trait StateStore: Send + Sync {
    fn save(&self, proxy: &Proxy) -> Result<()>;
    fn remove(&self, proxy_id: &str) -> Result<()>;
    fn load(&self) -> Result<Vec<Proxy>>;

    fn save_shared(&self, container: &SharedContainer) -> Result<()>;
    fn remove_shared(&self, container_id: &str) -> Result<()>;
    fn load_shared(&self) -> Result<Vec<SharedContainer>>;

    /// Forget everything.
    fn clear(&self) -> Result<()>;
}

/// A store that keeps everything in memory, and loses it when the process
/// ends.
#[derive(Debug, Default)]
pub struct MemoryStore {
    proxies: Mutex<BTreeMap<String, Proxy>>,
    shared: Mutex<BTreeMap<String, SharedContainer>>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        mutex.lock().unwrap_or_else(|poison| poison.into_inner())
    }
}

impl StateStore for MemoryStore {
    fn save(&self, proxy: &Proxy) -> Result<()> {
        Self::lock(&self.proxies).insert(proxy.id.clone(), proxy.clone());
        Ok(())
    }

    fn remove(&self, proxy_id: &str) -> Result<()> {
        Self::lock(&self.proxies).remove(proxy_id);
        Ok(())
    }

    fn load(&self) -> Result<Vec<Proxy>> {
        Ok(Self::lock(&self.proxies).values().cloned().collect())
    }

    fn save_shared(&self, container: &SharedContainer) -> Result<()> {
        Self::lock(&self.shared).insert(container.id.clone(), container.clone());
        Ok(())
    }

    fn remove_shared(&self, container_id: &str) -> Result<()> {
        Self::lock(&self.shared).remove(container_id);
        Ok(())
    }

    fn load_shared(&self) -> Result<Vec<SharedContainer>> {
        Ok(Self::lock(&self.shared).values().cloned().collect())
    }

    fn clear(&self) -> Result<()> {
        Self::lock(&self.proxies).clear();
        Self::lock(&self.shared).clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ProxyStatus, Slot};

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
                target_uri: None,
            }],
        }
    }

    #[test]
    fn what_is_saved_comes_back() {
        let store = MemoryStore::new();
        store.save(&proxy("p1")).expect("saved");
        store.save_shared(&shared("s1")).expect("saved");

        assert_eq!(store.load().expect("loaded"), vec![proxy("p1")]);
        assert_eq!(store.load_shared().expect("loaded"), vec![shared("s1")]);
    }

    #[test]
    fn saving_twice_replaces_the_first() {
        let store = MemoryStore::new();
        store.save(&proxy("p1")).expect("saved");
        let mut changed = proxy("p1");
        changed.status = ProxyStatus::Stopped;
        store.save(&changed).expect("saved");

        assert_eq!(store.load().expect("loaded"), vec![changed]);
    }

    #[test]
    fn removing_and_clearing_leave_nothing() {
        let store = MemoryStore::new();
        store.save(&proxy("p1")).expect("saved");
        store.save(&proxy("p2")).expect("saved");
        store.save_shared(&shared("s1")).expect("saved");

        store.remove("p1").expect("removed");
        assert_eq!(store.load().expect("loaded").len(), 1);

        store.clear().expect("cleared");
        assert!(store.load().expect("loaded").is_empty());
        assert!(store.load_shared().expect("loaded").is_empty());
    }
}
