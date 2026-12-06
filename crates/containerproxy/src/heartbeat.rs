use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// When an instance that nobody is using is released.
///
/// A heartbeat is any proxied HTTP request, a WebSocket pong, or a call to the
/// heartbeat endpoint. Liveness means the browser is still attached, not that
/// the user is clicking.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeartbeatConfig {
    /// How often a WebSocket is pinged, and half the interval of the cleanup
    /// task.
    pub rate: Duration,
    /// How long an instance may go without a heartbeat.
    pub timeout: Duration,
}

impl Default for HeartbeatConfig {
    fn default() -> Self {
        Self {
            rate: Duration::from_millis(10_000),
            timeout: Duration::from_millis(60_000),
        }
    }
}

impl HeartbeatConfig {
    pub fn new(rate: Duration, timeout: Duration) -> Self {
        Self { rate, timeout }
    }

    /// A timeout of zero turns idle cleanup off.
    pub fn idle_cleanup_enabled(&self) -> bool {
        !self.timeout.is_zero()
    }

    /// Whether an instance whose last heartbeat was `age` ago must be
    /// released.
    pub fn should_release(&self, age: Duration) -> bool {
        self.idle_cleanup_enabled() && age > self.timeout
    }

    /// How often the cleanup task runs.
    pub fn cleanup_interval(&self) -> Duration {
        self.rate * 2
    }
}

/// What happens to an instance that is released.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseStrategy {
    Stop,
    Pause,
}

/// When each instance was last heard from.
#[derive(Debug, Default)]
pub struct Heartbeats {
    last: Mutex<HashMap<String, Instant>>,
}

impl Heartbeats {
    /// Record that the instance is in use right now.
    pub fn touch(&self, id: &str) {
        self.lock().insert(id.to_string(), Instant::now());
    }

    pub fn last(&self, id: &str) -> Option<Instant> {
        self.lock().get(id).copied()
    }

    pub fn forget(&self, id: &str) {
        self.lock().remove(id);
    }

    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    /// The instances that have been silent for longer than the timeout.
    pub fn idle(&self, config: &HeartbeatConfig) -> Vec<String> {
        if !config.idle_cleanup_enabled() {
            return Vec::new();
        }
        self.lock()
            .iter()
            .filter(|(_, last)| config.should_release(last.elapsed()))
            .map(|(id, _)| id.clone())
            .collect()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Instant>> {
        self.last
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_are_ten_seconds_and_one_minute() {
        let config = HeartbeatConfig::default();
        assert_eq!(config.rate, Duration::from_secs(10));
        assert_eq!(config.timeout, Duration::from_secs(60));
        assert_eq!(config.cleanup_interval(), Duration::from_secs(20));
    }

    #[test]
    fn an_instance_is_released_only_after_its_timeout() {
        let config = HeartbeatConfig::default();
        assert!(!config.should_release(Duration::from_secs(59)));
        assert!(!config.should_release(Duration::from_secs(60)));
        assert!(config.should_release(Duration::from_secs(61)));
    }

    #[test]
    fn a_zero_timeout_never_releases() {
        let config = HeartbeatConfig::new(Duration::from_secs(10), Duration::ZERO);
        assert!(!config.idle_cleanup_enabled());
        assert!(!config.should_release(Duration::from_secs(86_400)));
    }

    #[test]
    fn a_fresh_heartbeat_is_not_idle() {
        let heartbeats = Heartbeats::default();
        heartbeats.touch("p1");
        let config = HeartbeatConfig::new(Duration::from_millis(10), Duration::from_secs(60));
        assert!(heartbeats.idle(&config).is_empty());
        assert!(heartbeats.last("p1").is_some());
        heartbeats.forget("p1");
        assert!(heartbeats.last("p1").is_none());
    }

    #[test]
    fn a_silent_instance_is_idle() {
        let heartbeats = Heartbeats::default();
        heartbeats.touch("p1");
        let config = HeartbeatConfig::new(Duration::from_millis(10), Duration::from_millis(1));
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(heartbeats.idle(&config), vec!["p1".to_string()]);
    }
}
