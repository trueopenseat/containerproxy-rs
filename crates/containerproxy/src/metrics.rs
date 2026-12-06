//! What a server shows to a monitoring system.
//!
//! Two things: gauges, which are read from the engine when they are asked for,
//! and counters, which the Statistics sink adds up from events. The text is
//! the Prometheus exposition format, so a server only has to serve it at a
//! path of its own.

use crate::engine::Engine;
use crate::events::{Counts, Event, EventSink, Statistics};
use crate::model::ProxyStatus;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;

/// The state of an engine at one moment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Snapshot {
    /// How many instances are in each status.
    pub instances: BTreeMap<&'static str, usize>,
    /// How many containers serve several users.
    pub shared_containers: usize,
    /// How many slots of those containers somebody holds.
    pub slots_in_use: usize,
    /// How many slots are free.
    pub slots_free: usize,
}

impl Snapshot {
    pub fn of(engine: &Engine) -> Self {
        let mut instances: BTreeMap<&'static str, usize> = statuses()
            .iter()
            .map(|status| (status_name(*status), 0))
            .collect();
        for proxy in engine.list() {
            *instances.entry(status_name(proxy.status)).or_insert(0) += 1;
        }
        let shared = engine.shared();
        let slots_in_use: usize = shared
            .iter()
            .map(|container| container.claimed_slots().count())
            .sum();
        let slots_free: usize = shared
            .iter()
            .map(|container| container.free_slots().count())
            .sum();
        Self {
            instances,
            shared_containers: shared.len(),
            slots_in_use,
            slots_free,
        }
    }
}

fn statuses() -> [ProxyStatus; 7] {
    [
        ProxyStatus::New,
        ProxyStatus::Up,
        ProxyStatus::Stopping,
        ProxyStatus::Pausing,
        ProxyStatus::Paused,
        ProxyStatus::Resuming,
        ProxyStatus::Stopped,
    ]
}

/// The name a status is exposed under, which is the one it is stored under.
fn status_name(status: ProxyStatus) -> &'static str {
    match status {
        ProxyStatus::New => "new",
        ProxyStatus::Up => "up",
        ProxyStatus::Stopping => "stopping",
        ProxyStatus::Pausing => "pausing",
        ProxyStatus::Paused => "paused",
        ProxyStatus::Resuming => "resuming",
        ProxyStatus::Stopped => "stopped",
    }
}

/// The exposition text for a snapshot and the counters so far.
pub fn render(snapshot: &Snapshot, counts: &Counts) -> String {
    let mut out = String::new();
    out.push_str("# HELP containerproxy_instances Instances by status.\n");
    out.push_str("# TYPE containerproxy_instances gauge\n");
    for (status, count) in &snapshot.instances {
        out.push_str(&format!(
            "containerproxy_instances{{status=\"{status}\"}} {count}\n"
        ));
    }
    out.push_str("# HELP containerproxy_shared_containers Containers that serve several users.\n");
    out.push_str("# TYPE containerproxy_shared_containers gauge\n");
    out.push_str(&format!(
        "containerproxy_shared_containers {}\n",
        snapshot.shared_containers
    ));
    out.push_str("# HELP containerproxy_slots Slots of shared containers, in use and free.\n");
    out.push_str("# TYPE containerproxy_slots gauge\n");
    out.push_str(&format!(
        "containerproxy_slots{{state=\"in-use\"}} {}\n",
        snapshot.slots_in_use
    ));
    out.push_str(&format!(
        "containerproxy_slots{{state=\"free\"}} {}\n",
        snapshot.slots_free
    ));
    out.push_str("# HELP containerproxy_events_total What happened, by kind.\n");
    out.push_str("# TYPE containerproxy_events_total counter\n");
    for (event, count) in counts.entries() {
        out.push_str(&format!(
            "containerproxy_events_total{{event=\"{event}\"}} {count}\n"
        ));
    }
    out
}

/// The exposition text for what an engine looks like right now.
pub fn prometheus(engine: &Engine, statistics: &Statistics) -> String {
    render(&Snapshot::of(engine), &statistics.counts())
}

/// The last events, kept in memory. An admin page shows what just happened
/// without a server having to write it anywhere.
pub struct RecentEvents {
    capacity: usize,
    events: Mutex<VecDeque<Event>>,
}

impl RecentEvents {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            events: Mutex::new(VecDeque::new()),
        }
    }

    /// The events that are still kept, oldest first.
    pub fn events(&self) -> Vec<Event> {
        self.lock().iter().cloned().collect()
    }

    pub fn clear(&self) {
        self.lock().clear();
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, VecDeque<Event>> {
        self.events
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

impl EventSink for RecentEvents {
    fn emit(&self, event: Event) {
        let mut events = self.lock();
        events.push_back(event);
        while events.len() > self.capacity {
            events.pop_front();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_text_has_a_gauge_for_every_status() {
        let mut instances = BTreeMap::new();
        for status in statuses() {
            instances.insert(status_name(status), 0);
        }
        instances.insert("up", 2);
        let snapshot = Snapshot {
            instances,
            shared_containers: 1,
            slots_in_use: 3,
            slots_free: 1,
        };
        let text = render(&snapshot, &Counts::default());

        assert!(
            text.contains("containerproxy_instances{status=\"up\"} 2\n"),
            "{text}"
        );
        assert!(
            text.contains("containerproxy_instances{status=\"paused\"} 0\n"),
            "{text}"
        );
        assert!(
            text.contains("containerproxy_shared_containers 1\n"),
            "{text}"
        );
        assert!(
            text.contains("containerproxy_slots{state=\"in-use\"} 3\n"),
            "{text}"
        );
        assert!(
            text.contains("containerproxy_slots{state=\"free\"} 1\n"),
            "{text}"
        );
        assert!(
            text.contains("containerproxy_events_total{event=\"up\"} 0\n"),
            "{text}"
        );
        assert!(
            text.contains("# TYPE containerproxy_events_total counter\n"),
            "{text}"
        );
    }

    #[test]
    fn only_the_last_events_are_kept() {
        let recent = RecentEvents::new(2);
        for id in ["p1", "p2", "p3"] {
            recent.emit(Event::Up {
                proxy_id: id.to_string(),
                spec_id: "demo".to_string(),
                user_id: "alice".to_string(),
            });
        }
        let kept = recent.events();
        assert_eq!(kept.len(), 2);
        assert_eq!(
            kept[0],
            Event::Up {
                proxy_id: "p2".to_string(),
                spec_id: "demo".to_string(),
                user_id: "alice".to_string(),
            }
        );

        recent.clear();
        assert!(recent.events().is_empty());
    }
}
