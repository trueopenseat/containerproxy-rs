use crate::error::{Error, Result};
use crate::model::{Container, ProxySpec, RuntimeValue, RuntimeValueKind};
use std::future::Future;
use std::pin::Pin;

/// A boxed future, so that backends stay usable behind a trait object.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// What a backend can do beyond starting and stopping.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BackendCapabilities {
    /// Whether instances can be paused and resumed instead of stopped.
    pub pause: bool,
}

/// What a backend is asked to start.
#[derive(Debug, Clone, Copy)]
pub struct StartRequest<'a> {
    pub spec: &'a ProxySpec,
    pub proxy_id: &'a str,
    /// Who the container belongs to. `None` for a container started ahead of
    /// time: it serves several users, so it has no owner.
    pub user_id: Option<&'a str>,
    /// The name the user gave the instance. Empty for a shared container.
    pub instance: &'a str,
    /// How many users the container serves. One for a container per user; more
    /// for a shared container, which then reports one address per slot.
    pub slots: u32,
}

impl<'a> StartRequest<'a> {
    /// A container that belongs to one user.
    pub fn private(
        spec: &'a ProxySpec,
        proxy_id: &'a str,
        user_id: &'a str,
        instance: &'a str,
    ) -> Self {
        Self {
            spec,
            proxy_id,
            user_id: Some(user_id),
            instance,
            slots: 1,
        }
    }

    /// A container that serves `slots` users and belongs to nobody yet.
    pub fn shared(spec: &'a ProxySpec, proxy_id: &'a str, slots: u32) -> Self {
        Self {
            spec,
            proxy_id,
            user_id: None,
            instance: "",
            slots: slots.max(1),
        }
    }

    /// Whether the container serves several users.
    pub fn is_shared(&self) -> bool {
        self.slots > 1
    }

    /// The metadata every container of the instance carries: who it belongs
    /// to and what it is, as environment variables for the application and as
    /// labels for the runtime.
    ///
    /// The `SHINYPROXY_*` names are the ones applications written for the
    /// upstream product already read, so they are kept for compatibility. They
    /// are plain configuration keys; this project is not affiliated with the
    /// owner of that name. The labels use the `containerproxy.` prefix, which
    /// is this project's own.
    pub fn runtime_values(&self) -> Vec<RuntimeValue> {
        let mut values = Vec::new();
        let slots = self.slots.to_string();
        let mut env = vec![
            ("SHINYPROXY_PROXY_ID", self.proxy_id),
            ("SHINYPROXY_APP_NAME", self.spec.id.as_str()),
        ];
        let mut labels = vec![
            ("containerproxy.proxy-id", self.proxy_id),
            ("containerproxy.spec-id", self.spec.id.as_str()),
        ];
        if let Some(user_id) = self.user_id {
            env.push(("SHINYPROXY_USERNAME", user_id));
            env.push(("SHINYPROXY_INSTANCE_NAME", self.instance));
            labels.push(("containerproxy.user-id", user_id));
            labels.push(("containerproxy.instance", self.instance));
        }
        if self.is_shared() {
            env.push(("CONTAINERPROXY_SLOTS", slots.as_str()));
            labels.push(("containerproxy.slots", slots.as_str()));
        }
        values.extend(env.iter().map(|(key, value)| RuntimeValue {
            key: (*key).to_string(),
            value: (*value).to_string(),
            kind: RuntimeValueKind::Env,
        }));
        values.extend(labels.iter().map(|(key, value)| RuntimeValue {
            key: (*key).to_string(),
            value: (*value).to_string(),
            kind: RuntimeValueKind::Label,
        }));
        values
    }
}

/// Starts and stops the containers of one app instance.
///
/// One implementation per container runtime: Docker, Docker Swarm, Kubernetes.
pub trait ContainerBackend: Send + Sync {
    /// The name of the runtime, for logs and error messages.
    fn name(&self) -> &'static str;

    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities::default()
    }

    /// Start the containers of the request, and report them with their target
    /// addresses once those are known.
    ///
    /// A shared request must be answered with one entry per slot, in slot
    /// order, so that the engine knows where each user is served.
    fn start<'a>(&'a self, request: StartRequest<'a>) -> BoxFuture<'a, Result<Vec<Container>>>;

    /// Stop every container of the instance.
    fn stop<'a>(&'a self, proxy_id: &'a str) -> BoxFuture<'a, Result<()>>;

    /// Whether the containers of the instance are still running. Asked while
    /// waiting for a container to answer, so that a crashed one fails fast.
    fn healthy<'a>(&'a self, _proxy_id: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async { Ok(true) })
    }

    /// Pause the instance. The default refuses, which is what a backend
    /// without the capability does.
    fn pause<'a>(&'a self, _proxy_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(Error::Unsupported("pause")) })
    }

    /// Resume a paused instance.
    fn resume<'a>(&'a self, _proxy_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(Error::Unsupported("resume")) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec() -> ProxySpec {
        ProxySpec {
            id: "demo".to_string(),
            container_image: "image".to_string(),
            ..ProxySpec::default()
        }
    }

    fn environment(values: &[RuntimeValue]) -> Vec<(&str, &str)> {
        values
            .iter()
            .filter(|value| value.kind == RuntimeValueKind::Env)
            .map(|value| (value.key.as_str(), value.value.as_str()))
            .collect()
    }

    #[test]
    fn a_start_request_carries_who_the_instance_belongs_to() {
        let spec = spec();
        let values = StartRequest::private(&spec, "p1", "alice", "second").runtime_values();

        assert_eq!(
            environment(&values),
            vec![
                ("SHINYPROXY_PROXY_ID", "p1"),
                ("SHINYPROXY_APP_NAME", "demo"),
                ("SHINYPROXY_USERNAME", "alice"),
                ("SHINYPROXY_INSTANCE_NAME", "second"),
            ]
        );
        assert!(
            values
                .iter()
                .any(|value| value.kind == RuntimeValueKind::Label
                    && value.key == "containerproxy.user-id"
                    && value.value == "alice")
        );
    }

    #[test]
    fn a_shared_request_has_no_owner_and_says_how_many_it_serves() {
        let spec = spec();
        let request = StartRequest::shared(&spec, "s1", 4);
        assert!(request.is_shared());

        let values = request.runtime_values();
        assert_eq!(
            environment(&values),
            vec![
                ("SHINYPROXY_PROXY_ID", "s1"),
                ("SHINYPROXY_APP_NAME", "demo"),
                ("CONTAINERPROXY_SLOTS", "4"),
            ]
        );
        assert!(
            !values.iter().any(
                |value| value.key.contains("USERNAME") || value.key == "containerproxy.user-id"
            ),
            "a container without an owner carries nobody's name: {values:?}"
        );
    }

    #[test]
    fn a_private_request_is_not_shared() {
        let spec = spec();
        let request = StartRequest::private(&spec, "p1", "alice", "default");
        assert!(!request.is_shared());
        assert_eq!(request.slots, 1);
    }
}
