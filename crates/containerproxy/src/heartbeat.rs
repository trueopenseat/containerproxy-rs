use std::time::Duration;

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
}
