use crate::error::{Error, Result};
use crate::model::ProxySpec;

/// Decides which instance serves a request, and whether a new one may start.
///
/// One container per user per app instance is the classic rule; slots in a
/// container started ahead of time is the other one.
pub trait ProxyDispatcher: Send + Sync {
    fn name(&self) -> &'static str;

    /// Whether a new instance of `spec` may start for a user who already has
    /// `running_for_user` of them, while `running_total` exist in all.
    fn admits(&self, spec: &ProxySpec, running_for_user: u32, running_total: u32) -> Result<()>;
}

/// One instance per user, per app, up to a limit per user and a limit in all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OnePerUser {
    /// The limit per user when a definition does not set one.
    pub default_max_instances: u32,
    /// The limit in all, across every user and every app. A `None` is
    /// unlimited.
    pub max_total_instances: Option<u32>,
}

impl ProxyDispatcher for OnePerUser {
    fn name(&self) -> &'static str {
        "one-per-user"
    }

    fn admits(&self, spec: &ProxySpec, running_for_user: u32, running_total: u32) -> Result<()> {
        let max = spec.max_instances.unwrap_or(self.default_max_instances);
        if running_for_user >= max {
            return Err(Error::InvalidSpec(format!(
                "the user already has {running_for_user} of {} (the limit is {max})",
                spec.id
            )));
        }
        if let Some(total) = self.max_total_instances
            && running_total >= total
        {
            return Err(Error::InvalidSpec(format!(
                "{running_total} instances are running (the limit is {total})"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(max_instances: Option<u32>) -> ProxySpec {
        ProxySpec {
            id: "shiny-demo".into(),
            display_name: None,
            container_image: "openanalytics/shiny-proxy-demo".into(),
            max_instances,
            heartbeat_timeout: None,
            max_lifetime: None,
        }
    }

    #[test]
    fn the_definitions_limit_wins_over_the_default() {
        let rule = OnePerUser {
            default_max_instances: 1,
            max_total_instances: None,
        };
        assert!(rule.admits(&spec(Some(3)), 2, 2).is_ok());
        assert!(rule.admits(&spec(None), 1, 1).is_err());
    }

    #[test]
    fn the_limit_in_all_stops_a_new_instance() {
        let rule = OnePerUser {
            default_max_instances: 10,
            max_total_instances: Some(2),
        };
        assert!(rule.admits(&spec(None), 0, 2).is_err());
        assert!(rule.admits(&spec(None), 0, 1).is_ok());
    }
}
