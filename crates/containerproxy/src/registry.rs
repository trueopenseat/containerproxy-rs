use crate::error::{Error, Result};
use crate::model::{Proxy, ProxySpec};
use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Instant;

/// One instance as the engine knows it: the instance, the definition it was
/// started from, and when it started.
#[derive(Debug, Clone)]
pub struct Record {
    pub proxy: Proxy,
    pub spec: ProxySpec,
    pub started_at: Instant,
}

/// The instances that exist right now, in memory.
#[derive(Debug, Default)]
pub struct Registry {
    records: RwLock<HashMap<String, Record>>,
}

impl Registry {
    pub fn insert(&self, record: Record) -> Result<()> {
        let id = record.proxy.id.clone();
        let mut records = self.write();
        if records.contains_key(&id) {
            return Err(Error::UnknownProxy(format!("{id} already exists")));
        }
        records.insert(id, record);
        Ok(())
    }

    pub fn get(&self, id: &str) -> Option<Record> {
        self.read().get(id).cloned()
    }

    pub fn contains(&self, id: &str) -> bool {
        self.read().contains_key(id)
    }

    pub fn update(&self, id: &str, change: impl FnOnce(&mut Record)) -> Result<()> {
        let mut records = self.write();
        let record = records
            .get_mut(id)
            .ok_or_else(|| Error::UnknownProxy(id.to_string()))?;
        change(record);
        Ok(())
    }

    pub fn remove(&self, id: &str) -> Option<Record> {
        self.write().remove(id)
    }

    pub fn list(&self) -> Vec<Record> {
        self.read().values().cloned().collect()
    }

    pub fn len(&self) -> usize {
        self.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.read().is_empty()
    }

    /// Instances of one app that one user has running.
    pub fn count_for(&self, spec_id: &str, user_id: &str) -> u32 {
        self.read()
            .values()
            .filter(|record| {
                record.proxy.spec_id == spec_id
                    && record.proxy.user_id == user_id
                    && record.proxy.status.is_alive()
            })
            .count() as u32
    }

    /// Instances running in all.
    pub fn count_total(&self) -> u32 {
        self.read()
            .values()
            .filter(|record| record.proxy.status.is_alive())
            .count() as u32
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, HashMap<String, Record>> {
        self.records
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, HashMap<String, Record>> {
        self.records
            .write()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::ProxyStatus;

    fn record(id: &str, spec_id: &str, user_id: &str, status: ProxyStatus) -> Record {
        Record {
            proxy: Proxy {
                id: id.into(),
                spec_id: spec_id.into(),
                user_id: user_id.into(),
                instance: "default".into(),
                status,
                containers: Vec::new(),
            },
            spec: ProxySpec {
                id: spec_id.into(),
                display_name: None,
                container_image: "image".into(),
                max_instances: None,
                heartbeat_timeout: None,
                max_lifetime: None,
            },
            started_at: Instant::now(),
        }
    }

    #[test]
    fn a_stopped_instance_does_not_count() {
        let registry = Registry::default();
        registry
            .insert(record("p1", "demo", "alice", ProxyStatus::Up))
            .expect("insert");
        registry
            .insert(record("p2", "demo", "alice", ProxyStatus::Stopped))
            .expect("insert");
        assert_eq!(registry.count_for("demo", "alice"), 1);
        assert_eq!(registry.count_total(), 1);
    }

    #[test]
    fn an_id_is_taken_once() {
        let registry = Registry::default();
        registry
            .insert(record("p1", "demo", "alice", ProxyStatus::New))
            .expect("insert");
        assert!(
            registry
                .insert(record("p1", "demo", "bob", ProxyStatus::New))
                .is_err()
        );
    }
}
