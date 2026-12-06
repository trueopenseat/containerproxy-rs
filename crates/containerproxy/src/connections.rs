//! How many proxied connections an instance has open right now.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// The connections that are open into each instance: a request that is
/// being forwarded, or a WebSocket tunnel.
#[derive(Debug, Default)]
pub struct Connections {
    open: Mutex<HashMap<String, u32>>,
}

impl Connections {
    /// How many are open into the instance right now.
    pub fn open(&self, id: &str) -> u32 {
        self.lock().get(id).copied().unwrap_or(0)
    }

    /// How many instances have a connection at all.
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    /// Forget an instance that is gone.
    pub fn forget(&self, id: &str) {
        self.lock().remove(id);
    }

    /// Count one connection into the instance for as long as the answer is
    /// alive.
    pub fn guard(self: &Arc<Self>, id: &str) -> ConnectionGuard {
        *self.lock().entry(id.to_string()).or_insert(0) += 1;
        ConnectionGuard {
            connections: Arc::clone(self),
            id: id.to_string(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, u32>> {
        self.open
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

/// One open connection. Dropping it counts the connection as closed.
pub struct ConnectionGuard {
    connections: Arc<Connections>,
    id: String,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        let mut open = self.connections.lock();
        if let Some(count) = open.get_mut(&self.id) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                open.remove(&self.id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_guard_counts_a_connection_while_it_is_alive() {
        let connections = Arc::new(Connections::default());
        assert_eq!(connections.open("p1"), 0);
        let first = connections.guard("p1");
        let second = connections.guard("p1");
        assert_eq!(connections.open("p1"), 2);
        drop(first);
        assert_eq!(connections.open("p1"), 1);
        drop(second);
        assert_eq!(connections.open("p1"), 0);
        assert!(connections.is_empty(), "nothing is left behind");
    }

    #[test]
    fn an_instance_that_is_gone_is_forgotten() {
        let connections = Arc::new(Connections::default());
        let _guard = connections.guard("p1");
        connections.forget("p1");
        assert_eq!(connections.open("p1"), 0);
    }
}
