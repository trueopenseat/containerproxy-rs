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
    pub user_id: &'a str,
    pub instance: &'a str,
}

impl StartRequest<'_> {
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
        let environment = [
            ("SHINYPROXY_PROXY_ID", self.proxy_id),
            ("SHINYPROXY_USERNAME", self.user_id),
            ("SHINYPROXY_APP_NAME", self.spec.id.as_str()),
            ("SHINYPROXY_INSTANCE_NAME", self.instance),
        ];
        let mut values: Vec<RuntimeValue> = environment
            .iter()
            .map(|(key, value)| RuntimeValue {
                key: (*key).to_string(),
                value: (*value).to_string(),
                kind: RuntimeValueKind::Env,
            })
            .collect();
        values.extend(
            [
                ("containerproxy.proxy-id", self.proxy_id),
                ("containerproxy.user-id", self.user_id),
                ("containerproxy.spec-id", self.spec.id.as_str()),
                ("containerproxy.instance", self.instance),
            ]
            .iter()
            .map(|(key, value)| RuntimeValue {
                key: (*key).to_string(),
                value: (*value).to_string(),
                kind: RuntimeValueKind::Label,
            }),
        );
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

    #[test]
    fn a_start_request_carries_who_the_instance_belongs_to() {
        let spec = ProxySpec {
            id: "demo".to_string(),
            container_image: "image".to_string(),
            ..ProxySpec::default()
        };
        let values = StartRequest {
            spec: &spec,
            proxy_id: "p1",
            user_id: "alice",
            instance: "second",
        }
        .runtime_values();

        let environment: Vec<(&str, &str)> = values
            .iter()
            .filter(|value| value.kind == RuntimeValueKind::Env)
            .map(|value| (value.key.as_str(), value.value.as_str()))
            .collect();
        assert_eq!(
            environment,
            vec![
                ("SHINYPROXY_PROXY_ID", "p1"),
                ("SHINYPROXY_USERNAME", "alice"),
                ("SHINYPROXY_APP_NAME", "demo"),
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
}
