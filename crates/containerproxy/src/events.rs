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
    /// An instance that was up is gone although nobody stopped it.
    Crashed {
        proxy_id: String,
        spec_id: String,
    },
    /// A container that serves several users is gone although nobody stopped
    /// it.
    SharedCrashed {
        container_id: String,
        spec_id: String,
    },
    /// A container whose definition is not in the configuration any more was
    /// stopped on request.
    UnknownStopped {
        id: String,
        spec_id: String,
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
    pub crashed: u64,
    pub shared_crashed: u64,
    pub unknown_stopped: u64,
}

/// Several sinks at once: what a server that both counts events and keeps the
/// last ones uses.
#[derive(Clone, Default)]
pub struct EventSinks {
    sinks: Vec<std::sync::Arc<dyn EventSink>>,
}

impl EventSinks {
    pub fn new(sinks: Vec<std::sync::Arc<dyn EventSink>>) -> Self {
        Self { sinks }
    }

    pub fn push(&mut self, sink: std::sync::Arc<dyn EventSink>) {
        self.sinks.push(sink);
    }

    pub fn len(&self) -> usize {
        self.sinks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.sinks.is_empty()
    }
}

impl EventSink for EventSinks {
    fn emit(&self, event: Event) {
        for sink in &self.sinks {
            sink.emit(event.clone());
        }
    }
}

impl Counts {
    /// Every counter with the name it is exposed under.
    pub fn entries(&self) -> [(&'static str, u64); 14] {
        [
            ("start-requested", self.start_requested),
            ("up", self.up),
            ("stop-requested", self.stop_requested),
            ("stopped", self.stopped),
            ("paused", self.paused),
            ("resumed", self.resumed),
            ("released", self.released),
            ("failed", self.failed),
            ("shared-started", self.shared_started),
            ("shared-stopped", self.shared_stopped),
            ("store-failed", self.store_failed),
            ("crashed", self.crashed),
            ("shared-crashed", self.shared_crashed),
            ("unknown-stopped", self.unknown_stopped),
        ]
    }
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
            Event::Crashed { .. } => counts.crashed += 1,
            Event::SharedCrashed { .. } => counts.shared_crashed += 1,
            Event::UnknownStopped { .. } => counts.unknown_stopped += 1,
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
