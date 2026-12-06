//! The Docker backend: one app instance is one container, started through the
//! Docker Engine API and published on a host port.
//!
//! This crate talks to the daemon itself instead of through a client library,
//! so that every request it makes can be checked against a fake daemon in the
//! tests. What the tests cannot check is a real daemon: no container runtime
//! runs in CI.

pub mod api;
pub mod client;

pub use client::{DockerClient, DockerHost};

use api::{CreateRequest, HostConfig, PortBinding};
use containerproxy::backend::{BackendCapabilities, BoxFuture, ContainerBackend, StartRequest};
use containerproxy::error::{Error, Result};
use containerproxy::model::{Container, RuntimeValueKind};
use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

/// How the backend reaches the daemon and what it does by default.
#[derive(Debug, Clone)]
pub struct DockerConfig {
    pub host: DockerHost,
    /// The API version prefix, for example `v1.43`.
    pub api_version: String,
    /// The host the proxy connects to for published ports.
    pub published_host: String,
    /// The network for containers that do not name one.
    pub network: Option<String>,
}

impl Default for DockerConfig {
    fn default() -> Self {
        Self {
            host: DockerHost::from_env()
                .unwrap_or_else(|| DockerHost::Unix("/var/run/docker.sock".into())),
            api_version: "v1.43".to_string(),
            published_host: "127.0.0.1".to_string(),
            network: None,
        }
    }
}

/// Starts app instances as Docker containers.
pub struct DockerBackend {
    client: DockerClient,
    config: DockerConfig,
    containers: Mutex<HashMap<String, Vec<String>>>,
}

impl DockerBackend {
    pub fn new(config: DockerConfig) -> Self {
        let client = DockerClient::new(&config.host, &config.api_version);
        Self {
            client,
            config,
            containers: Mutex::new(HashMap::new()),
        }
    }

    /// The ids of the containers of one instance.
    pub fn container_ids(&self, proxy_id: &str) -> Vec<String> {
        self.lock().get(proxy_id).cloned().unwrap_or_default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Vec<String>>> {
        self.containers
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

fn create_request(request: &StartRequest<'_>, config: &DockerConfig) -> Result<CreateRequest> {
    let spec = request.spec;
    let container_port = spec.container_port.ok_or_else(|| {
        Error::InvalidSpec(format!(
            "{}: the docker backend needs container-port",
            spec.id
        ))
    })?;
    let key = format!("{container_port}/tcp");
    let host_port = spec
        .host_port
        .map(|port| port.to_string())
        .unwrap_or_default();

    let runtime_values = request.runtime_values();
    let mut env: Vec<String> = spec
        .env
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    env.extend(
        runtime_values
            .iter()
            .filter(|value| value.kind == RuntimeValueKind::Env)
            .map(|value| format!("{}={}", value.key, value.value)),
    );
    let mut labels = spec.labels.clone();
    labels.extend(
        runtime_values
            .iter()
            .filter(|value| value.kind == RuntimeValueKind::Label)
            .map(|value| (value.key.clone(), value.value.clone())),
    );

    Ok(CreateRequest {
        image: spec.container_image.clone(),
        env,
        labels,
        exposed_ports: BTreeMap::from([(key.clone(), serde_json::json!({}))]),
        host_config: HostConfig {
            port_bindings: BTreeMap::from([(
                key,
                vec![PortBinding {
                    host_ip: "0.0.0.0".to_string(),
                    host_port,
                }],
            )]),
            binds: spec.volumes.clone(),
            network_mode: spec.network.clone().or_else(|| config.network.clone()),
        },
        command: spec.command.clone(),
    })
}

impl ContainerBackend for DockerBackend {
    fn name(&self) -> &'static str {
        "docker"
    }

    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities { pause: true }
    }

    fn start<'a>(&'a self, request: StartRequest<'a>) -> BoxFuture<'a, Result<Vec<Container>>> {
        Box::pin(async move {
            let body = create_request(&request, &self.config)?;
            let container_port = request.spec.container_port.unwrap_or_default();
            let id = self.client.create(request.proxy_id, &body).await?;
            self.client.start(&id).await?;

            let inspect =
                self.client.inspect(&id).await?.ok_or_else(|| {
                    Error::Backend("the container vanished after it started".into())
                })?;
            let key = format!("{container_port}/tcp");
            let published = inspect
                .network_settings
                .ports
                .get(&key)
                .and_then(|maps| maps.as_ref())
                .and_then(|maps| maps.first())
                .map(|map| map.host_port.clone())
                .ok_or_else(|| {
                    Error::Backend(format!("the daemon published no host port for {key}"))
                })?;

            self.lock()
                .insert(request.proxy_id.to_string(), vec![id.clone()]);
            Ok(vec![Container {
                id,
                name: request.proxy_id.to_string(),
                target_uri: Some(format!("http://{}:{published}", self.config.published_host)),
                runtime_values: request.runtime_values(),
            }])
        })
    }

    fn stop<'a>(&'a self, proxy_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let ids = self.lock().remove(proxy_id).unwrap_or_default();
            for id in ids {
                self.client.remove(&id).await?;
            }
            Ok(())
        })
    }

    fn healthy<'a>(&'a self, proxy_id: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            for id in self.container_ids(proxy_id) {
                match self.client.inspect(&id).await? {
                    Some(inspect) if inspect.state.running => {}
                    _ => return Ok(false),
                }
            }
            Ok(true)
        })
    }

    fn pause<'a>(&'a self, proxy_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for id in self.container_ids(proxy_id) {
                self.client.pause(&id).await?;
            }
            Ok(())
        })
    }

    fn resume<'a>(&'a self, proxy_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for id in self.container_ids(proxy_id) {
                self.client.unpause(&id).await?;
            }
            Ok(())
        })
    }
}
