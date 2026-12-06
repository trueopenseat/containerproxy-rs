use crate::error::{Error, Result};
use crate::model::{Proxy, ProxySpec, ProxyStatus, SharedContainer};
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

/// One shared container as the engine knows it.
#[derive(Debug, Clone)]
pub struct SharedRecord {
    pub container: SharedContainer,
    pub spec: ProxySpec,
    pub started_at: Instant,
}

/// The instances that exist right now, in memory.
#[derive(Debug, Default)]
pub struct Registry {
    records: RwLock<HashMap<String, Record>>,
    shared: RwLock<HashMap<String, SharedRecord>>,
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

    // Shared containers.

    pub fn insert_shared(&self, record: SharedRecord) -> Result<()> {
        let id = record.container.id.clone();
        let mut shared = self.write_shared();
        if shared.contains_key(&id) {
            return Err(Error::UnknownProxy(format!("{id} already exists")));
        }
        shared.insert(id, record);
        Ok(())
    }

    pub fn get_shared(&self, id: &str) -> Option<SharedRecord> {
        self.read_shared().get(id).cloned()
    }

    pub fn update_shared(&self, id: &str, change: impl FnOnce(&mut SharedRecord)) -> Result<()> {
        let mut shared = self.write_shared();
        let record = shared
            .get_mut(id)
            .ok_or_else(|| Error::UnknownProxy(id.to_string()))?;
        change(record);
        Ok(())
    }

    pub fn remove_shared(&self, id: &str) -> Option<SharedRecord> {
        self.write_shared().remove(id)
    }

    pub fn list_shared(&self) -> Vec<SharedRecord> {
        self.read_shared().values().cloned().collect()
    }

    /// The shared containers of one app that still exist.
    pub fn shared_for_spec(&self, spec_id: &str) -> Vec<SharedRecord> {
        self.read_shared()
            .values()
            .filter(|record| {
                record.container.spec_id == spec_id && record.container.status.is_alive()
            })
            .cloned()
            .collect()
    }

    /// How many shared containers of one app exist.
    pub fn count_shared(&self, spec_id: &str) -> u32 {
        self.shared_for_spec(spec_id).len() as u32
    }

    /// Give `user_id` a free slot in a shared container of `spec_id` that is
    /// already up or still starting, and report which container and which slot
    /// it is. `None` when there is no such slot.
    pub fn claim_free_slot(&self, spec_id: &str, user_id: &str) -> Option<(String, String)> {
        let mut shared = self.write_shared();
        let record = shared.values_mut().find(|record| {
            record.container.spec_id == spec_id
                && matches!(record.container.status, ProxyStatus::New | ProxyStatus::Up)
                && record.container.free_slots().next().is_some()
        })?;
        let slot = record
            .container
            .slots
            .iter_mut()
            .find(|slot| slot.user_id.is_none())?;
        slot.user_id = Some(user_id.to_string());
        Some((record.container.id.clone(), slot.id.clone()))
    }

    /// Give `user_id` a free slot in one named shared container, and report
    /// which slot it is.
    pub fn claim_slot(&self, shared_id: &str, user_id: &str) -> Result<String> {
        let mut shared = self.write_shared();
        let record = shared
            .get_mut(shared_id)
            .ok_or_else(|| Error::UnknownProxy(shared_id.to_string()))?;
        let slot = record
            .container
            .slots
            .iter_mut()
            .find(|slot| slot.user_id.is_none())
            .ok_or_else(|| Error::InvalidSpec(format!("{shared_id} has no free slot")))?;
        slot.user_id = Some(user_id.to_string());
        Ok(slot.id.clone())
    }

    /// Take a slot back from whoever holds it.
    pub fn free_slot(&self, shared_id: &str, slot_id: &str) -> Result<()> {
        self.update_shared(shared_id, |record| {
            if let Some(slot) = record
                .container
                .slots
                .iter_mut()
                .find(|slot| slot.id == slot_id)
            {
                slot.user_id = None;
            }
        })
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

    fn read_shared(&self) -> std::sync::RwLockReadGuard<'_, HashMap<String, SharedRecord>> {
        self.shared
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn write_shared(&self) -> std::sync::RwLockWriteGuard<'_, HashMap<String, SharedRecord>> {
        self.shared
            .write()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(id: &str, spec_id: &str, user_id: &str, status: ProxyStatus) -> Record {
        Record {
            proxy: Proxy {
                id: id.into(),
                spec_id: spec_id.into(),
                user_id: user_id.into(),
                instance: "default".into(),
                status,
                containers: Vec::new(),
                shared: None,
            },
            spec: ProxySpec {
                id: spec_id.into(),
                container_image: "image".into(),
                ..ProxySpec::default()
            },
            started_at: Instant::now(),
        }
    }

    fn shared(id: &str, spec_id: &str, slots: u32, status: ProxyStatus) -> SharedRecord {
        SharedRecord {
            container: SharedContainer {
                id: id.into(),
                spec_id: spec_id.into(),
                status,
                containers: Vec::new(),
                slots: (0..slots)
                    .map(|index| crate::model::Slot {
                        id: format!("slot-{index}"),
                        user_id: None,
                        target_uri: None,
                    })
                    .collect(),
            },
            spec: ProxySpec {
                id: spec_id.into(),
                container_image: "image".into(),
                ..ProxySpec::default()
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

    #[test]
    fn a_slot_is_claimed_once_and_given_back() {
        let registry = Registry::default();
        registry
            .insert_shared(shared("s1", "demo", 2, ProxyStatus::Up))
            .expect("insert");

        let (container, slot) = registry.claim_free_slot("demo", "alice").expect("a slot");
        assert_eq!(container, "s1");
        assert_eq!(slot, "slot-0");

        let (container, slot) = registry.claim_free_slot("demo", "bob").expect("a slot");
        assert_eq!(container, "s1");
        assert_eq!(slot, "slot-1");

        assert!(
            registry.claim_free_slot("demo", "carol").is_none(),
            "the container is full"
        );

        registry.free_slot("s1", "slot-0").expect("freed");
        let (_, slot) = registry.claim_free_slot("demo", "carol").expect("a slot");
        assert_eq!(slot, "slot-0");
    }

    #[test]
    fn a_container_that_is_going_away_hands_out_no_slot() {
        let registry = Registry::default();
        registry
            .insert_shared(shared("s1", "demo", 2, ProxyStatus::Stopping))
            .expect("insert");
        assert!(registry.claim_free_slot("demo", "alice").is_none());
        assert_eq!(registry.count_shared("demo"), 1, "it still exists");
    }

    #[test]
    fn a_slot_of_another_app_is_not_handed_out() {
        let registry = Registry::default();
        registry
            .insert_shared(shared("s1", "other", 2, ProxyStatus::Up))
            .expect("insert");
        assert!(registry.claim_free_slot("demo", "alice").is_none());
    }
}
