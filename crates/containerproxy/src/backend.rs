use crate::error::{Error, Result};
use crate::model::{Container, ProxySpec};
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

/// Starts and stops the containers of one app instance.
///
/// One implementation per container runtime: Docker, Docker Swarm, Kubernetes.
pub trait ContainerBackend: Send + Sync {
    /// The name of the runtime, for logs and error messages.
    fn name(&self) -> &'static str;

    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities::default()
    }

    /// Start the containers of `spec` for the instance `proxy_id`, and
    /// report them with their target addresses once those are known.
    fn start<'a>(
        &'a self,
        spec: &'a ProxySpec,
        proxy_id: &'a str,
    ) -> BoxFuture<'a, Result<Vec<Container>>>;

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
