use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

/// Which instance serves the next request when several of them may.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LoadBalancing {
    /// The instance that has been running longest, so that a user stays on
    /// the one they already have.
    #[default]
    Sticky,
    /// The next instance in turn.
    RoundRobin,
    /// The instance with the fewest open connections.
    LeastConnections,
}

/// The state of one app instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProxyStatus {
    New,
    Up,
    Stopping,
    Pausing,
    Paused,
    Resuming,
    Stopped,
}

impl ProxyStatus {
    /// Whether traffic may be routed to an instance in this state.
    pub fn is_routable(self) -> bool {
        matches!(self, Self::Up)
    }

    /// Whether an instance in this state still holds resources.
    pub fn is_alive(self) -> bool {
        !matches!(self, Self::Stopped)
    }
}

/// Where a runtime value goes when a container starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RuntimeValueKind {
    Env,
    Label,
    Annotation,
}

/// One key of metadata attached to an instance or a container. The kind says
/// where the value is exported when the container starts, which is how state
/// survives a restart of the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeValue {
    pub key: String,
    pub value: String,
    pub kind: RuntimeValueKind,
}

/// One container of an app instance. A definition may start several together.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Container {
    pub id: String,
    pub name: String,
    /// Where the container answers, once it is known.
    #[serde(default)]
    pub target_uri: Option<String>,
    #[serde(default)]
    pub runtime_values: Vec<RuntimeValue>,
}

/// One running app instance belonging to one user.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proxy {
    pub id: String,
    pub spec_id: String,
    pub user_id: String,
    /// The name the user gave this instance; several instances of one app are
    /// told apart by it.
    pub instance: String,
    pub status: ProxyStatus,
    #[serde(default)]
    pub containers: Vec<Container>,
    /// The shared container and slot this instance is one of, when the
    /// definition shares containers between users.
    #[serde(default)]
    pub shared: Option<SharedRef>,
}

/// Which shared container, and which slot in it, an instance is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedRef {
    pub container_id: String,
    pub slot: String,
}

/// One entry of the static app list: what to start, and the limits that apply
/// to it.
///
/// One container per instance is what the engine starts today; the settings
/// below describe it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxySpec {
    pub id: String,
    #[serde(default)]
    pub display_name: Option<String>,
    pub container_image: String,
    /// Instances one user may have of this app at once. A `None` means the
    /// server's default applies.
    #[serde(default)]
    pub max_instances: Option<u32>,
    /// How long an instance may go without a heartbeat before it is released.
    /// A `None` means the server's default applies.
    #[serde(default)]
    pub heartbeat_timeout: Option<Duration>,
    /// How long an instance may live, however busy it is. A `None` is
    /// unlimited.
    #[serde(default)]
    pub max_lifetime: Option<Duration>,
    /// The port the application listens on inside the container.
    #[serde(default)]
    pub container_port: Option<u16>,
    /// The host port to publish it on. The runtime picks a free one when this
    /// is not set.
    #[serde(default)]
    pub host_port: Option<u16>,
    /// Environment variables for the container.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Labels for the container.
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    /// Volumes, as `source:target:mode`.
    #[serde(default)]
    pub volumes: Vec<String>,
    /// The network to attach the container to.
    #[serde(default)]
    pub network: Option<String>,
    /// The command to run instead of the image's own.
    #[serde(default)]
    pub command: Option<Vec<String>>,
    /// How many users one container of this app serves. `None` and `Some(1)`
    /// mean a container per user; more means a container that several users
    /// share, one slot each.
    #[serde(default)]
    pub slots: Option<u32>,
    /// How many shared containers of this app to keep started ahead of time,
    /// so that the next user does not wait for one. Only definitions with more
    /// than one slot are started ahead.
    #[serde(default)]
    pub pre_initialise: Option<u32>,
    /// Whether containers serve everybody who uses this app, instead of one
    /// per user. They are started when the server starts, and are never
    /// released for being idle or for living too long.
    #[serde(default)]
    pub single: bool,
    /// How many containers such a definition keeps running. One, when this is
    /// not set.
    #[serde(default)]
    pub replicas: Option<u32>,
    /// Which instance serves the next request when several of them may.
    #[serde(default)]
    pub load_balancing: LoadBalancing,
}

/// The user id of an instance that belongs to nobody: the one container of a
/// definition that serves everybody.
pub const NOBODY: &str = "";

/// One user slot inside a container that was started ahead of time and is not
/// owned by a user.
///
/// Upstream calls this a "seat". This crate says "slot" because `openseat`,
/// the other app-hosting server of the same organisation, uses "seat" for an
/// unrelated concept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Slot {
    pub id: String,
    /// The user holding the slot, once one does.
    #[serde(default)]
    pub user_id: Option<String>,
    /// Where the application of this slot answers, once it is known.
    #[serde(default)]
    pub target_uri: Option<String>,
}

/// One container that serves several users at once: one slot per user.
///
/// The container is started without an owner. A user who asks for the app is
/// given a free slot; the slot stays theirs until their instance is released.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedContainer {
    pub id: String,
    pub spec_id: String,
    pub status: ProxyStatus,
    /// What the backend reported, one entry per slot, in slot order.
    #[serde(default)]
    pub containers: Vec<Container>,
    pub slots: Vec<Slot>,
}

impl SharedContainer {
    /// The slots nobody holds.
    pub fn free_slots(&self) -> impl Iterator<Item = &Slot> {
        self.slots.iter().filter(|slot| slot.user_id.is_none())
    }

    /// The slots somebody holds.
    pub fn claimed_slots(&self) -> impl Iterator<Item = &Slot> {
        self.slots.iter().filter(|slot| slot.user_id.is_some())
    }

    pub fn slot(&self, id: &str) -> Option<&Slot> {
        self.slots.iter().find(|slot| slot.id == id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_up_instance_is_routable() {
        for status in [
            ProxyStatus::New,
            ProxyStatus::Stopping,
            ProxyStatus::Pausing,
            ProxyStatus::Paused,
            ProxyStatus::Resuming,
            ProxyStatus::Stopped,
        ] {
            assert!(!status.is_routable(), "{status:?} must not be routable");
        }
        assert!(ProxyStatus::Up.is_routable());
    }

    #[test]
    fn a_stopped_instance_holds_nothing() {
        assert!(!ProxyStatus::Stopped.is_alive());
        assert!(ProxyStatus::Paused.is_alive());
    }

    #[test]
    fn a_proxy_survives_a_round_trip_through_json() {
        let proxy = Proxy {
            id: "p1".into(),
            spec_id: "shiny-demo".into(),
            user_id: "alice".into(),
            instance: "default".into(),
            status: ProxyStatus::Up,
            containers: vec![Container {
                id: "c1".into(),
                name: "shiny-demo".into(),
                target_uri: Some("http://127.0.0.1:3838".into()),
                runtime_values: vec![RuntimeValue {
                    key: "SHINYPROXY_PROXY_ID".into(),
                    value: "p1".into(),
                    kind: RuntimeValueKind::Env,
                }],
            }],
            shared: None,
        };
        let json = serde_json::to_string(&proxy).expect("serialise");
        let back: Proxy = serde_json::from_str(&json).expect("deserialise");
        assert_eq!(proxy, back);
    }

    #[test]
    fn a_spec_leaves_everything_unset_that_is_absent() {
        let spec: ProxySpec = serde_json::from_str(
            r#"{"id":"shiny-demo","container_image":"openanalytics/shiny-proxy-demo"}"#,
        )
        .expect("deserialise");
        assert_eq!(spec.max_instances, None);
        assert_eq!(spec.heartbeat_timeout, None);
        assert_eq!(spec.max_lifetime, None);
        assert_eq!(spec.container_port, None);
        assert!(spec.env.is_empty());
        assert!(spec.volumes.is_empty());
    }

    #[test]
    fn a_spec_carries_its_container_settings() {
        let spec: ProxySpec = serde_json::from_str(
            r#"{"id":"demo","container_image":"image","container_port":3838,
                "env":{"FOO":"bar"},"volumes":["/data:/data:ro"],"network":"apps"}"#,
        )
        .expect("deserialise");
        assert_eq!(spec.container_port, Some(3838));
        assert_eq!(spec.env.get("FOO").map(String::as_str), Some("bar"));
        assert_eq!(spec.volumes, vec!["/data:/data:ro".to_string()]);
        assert_eq!(spec.network.as_deref(), Some("apps"));
    }
}
