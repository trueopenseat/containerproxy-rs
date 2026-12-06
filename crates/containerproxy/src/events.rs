use serde::Serialize;
use std::sync::Mutex;

/// What happened to an app instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "event", rename_all = "kebab-case")]
pub enum Event {
    StartRequested {
        proxy_id: String,
        spec_id: String,
        user_id: String,
        instance: String,
    },
    Up {
        proxy_id: String,
        spec_id: String,
        user_id: String,
    },
    StopRequested {
        proxy_id: String,
        reason: String,
    },
    Stopped {
        proxy_id: String,
        spec_id: String,
        user_id: String,
        reason: String,
    },
    Paused {
        proxy_id: String,
    },
    Resumed {
        proxy_id: String,
    },
    Released {
        proxy_id: String,
        reason: String,
    },
    Failed {
        proxy_id: String,
        spec_id: String,
        error: String,
    },
    /// A container that serves several users is up.
    SharedStarted {
        container_id: String,
        spec_id: String,
        slots: u32,
    },
    /// A container that serves several users is gone.
    SharedStopped {
        container_id: String,
        spec_id: String,
        reason: String,
    },
    /// The state store refused to save or forget something. The instance
    /// itself keeps working; what is lost is the record of it.
    StoreFailed {
        what: String,
        error: String,
    },
}

/// Where events go. Implementations must not block for long: they are called
/// on the request path.
pub trait EventSink: Send + Sync {
    fn emit(&self, event: Event);
}

/// Drops every event.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoEvents;

impl EventSink for NoEvents {
    fn emit(&self, _event: Event) {}
}

/// How many instances reached each state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct Counts {
    pub start_requested: u64,
    pub up: u64,
    pub stop_requested: u64,
    pub stopped: u64,
    pub paused: u64,
    pub resumed: u64,
    pub released: u64,
    pub failed: u64,
    pub shared_started: u64,
    pub shared_stopped: u64,
    pub store_failed: u64,
}

/// Counts events. The first sink a server wants.
#[derive(Debug, Default)]
pub struct Statistics {
    counts: Mutex<Counts>,
}

impl Statistics {
    pub fn counts(&self) -> Counts {
        *self
            .counts
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

impl EventSink for Statistics {
    fn emit(&self, event: Event) {
        let mut counts = self
            .counts
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        match event {
            Event::StartRequested { .. } => counts.start_requested += 1,
            Event::Up { .. } => counts.up += 1,
            Event::StopRequested { .. } => counts.stop_requested += 1,
            Event::Stopped { .. } => counts.stopped += 1,
            Event::Paused { .. } => counts.paused += 1,
            Event::Resumed { .. } => counts.resumed += 1,
            Event::Released { .. } => counts.released += 1,
            Event::Failed { .. } => counts.failed += 1,
            Event::SharedStarted { .. } => counts.shared_started += 1,
            Event::SharedStopped { .. } => counts.shared_stopped += 1,
            Event::StoreFailed { .. } => counts.store_failed += 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statistics_count_every_kind_of_event() {
        let statistics = Statistics::default();
        statistics.emit(Event::StartRequested {
            proxy_id: "p1".into(),
            spec_id: "demo".into(),
            user_id: "alice".into(),
            instance: "default".into(),
        });
        statistics.emit(Event::Up {
            proxy_id: "p1".into(),
            spec_id: "demo".into(),
            user_id: "alice".into(),
        });
        statistics.emit(Event::Failed {
            proxy_id: "p2".into(),
            spec_id: "demo".into(),
            error: "no".into(),
        });
        let counts = statistics.counts();
        assert_eq!(counts.start_requested, 1);
        assert_eq!(counts.up, 1);
        assert_eq!(counts.failed, 1);
        assert_eq!(counts.stopped, 0);
    }
}
