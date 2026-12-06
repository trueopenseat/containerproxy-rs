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
    /// The API version prefix to use when the daemon does not answer
    /// `/version`, for example `v1.43`. A daemon that answers is asked which
    /// version it serves, and that one is used.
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

    /// The containers of one instance.
    ///
    /// A server that restarted remembers nothing, so the daemon is asked: the
    /// container of an instance is named after it.
    async fn resolve(&self, proxy_id: &str) -> Result<Vec<String>> {
        let known = self.container_ids(proxy_id);
        if !known.is_empty() {
            return Ok(known);
        }
        Ok(match self.client.inspect(proxy_id).await? {
            Some(inspect) if !inspect.id.is_empty() => vec![inspect.id],
            _ => Vec::new(),
        })
    }
}

/// The container ports of a request, one per slot.
fn slot_ports(request: &StartRequest<'_>) -> Result<Vec<u16>> {
    let spec = request.spec;
    let first = spec.container_port.ok_or_else(|| {
        Error::InvalidSpec(format!(
            "{}: the docker backend needs container-port",
            spec.id
        ))
    })?;
    let slots = request.slots.max(1);
    let last = u32::from(first) + slots - 1;
    if last > u32::from(u16::MAX) {
        return Err(Error::InvalidSpec(format!(
            "{}: {slots} slots do not fit above port {first}",
            spec.id
        )));
    }
    if slots > 1 && spec.host_port.is_some() {
        return Err(Error::InvalidSpec(format!(
            "{}: a container with several slots cannot name a host port",
            spec.id
        )));
    }
    Ok((first..=last as u16).collect())
}

fn create_request(request: &StartRequest<'_>, config: &DockerConfig) -> Result<CreateRequest> {
    let spec = request.spec;
    let host_port = spec
        .host_port
        .map(|port| port.to_string())
        .unwrap_or_default();
    let mut exposed_ports = BTreeMap::new();
    let mut port_bindings = BTreeMap::new();
    for port in slot_ports(request)? {
        let key = format!("{port}/tcp");
        exposed_ports.insert(key.clone(), serde_json::json!({}));
        port_bindings.insert(
            key,
            vec![PortBinding {
                host_ip: "0.0.0.0".to_string(),
                host_port: host_port.clone(),
            }],
        );
    }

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
        exposed_ports,
        host_config: HostConfig {
            port_bindings,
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
            let ports = slot_ports(&request)?;
            let id = self.client.create(request.proxy_id, &body).await?;
            self.client.start(&id).await?;

            let inspect =
                self.client.inspect(&id).await?.ok_or_else(|| {
                    Error::Backend("the container vanished after it started".into())
                })?;
            let runtime_values = request.runtime_values();

            // One address per slot, in slot order.
            let mut containers = Vec::new();
            for (index, port) in ports.iter().enumerate() {
                let key = format!("{port}/tcp");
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
                containers.push(Container {
                    id: id.clone(),
                    name: format!("{}-{index}", request.proxy_id),
                    target_uri: Some(format!("http://{}:{published}", self.config.published_host)),
                    runtime_values: runtime_values.clone(),
                });
            }

            self.lock()
                .insert(request.proxy_id.to_string(), vec![id.clone()]);
            Ok(containers)
        })
    }

    fn stop<'a>(&'a self, proxy_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let ids = self.resolve(proxy_id).await?;
            self.lock().remove(proxy_id);
            for id in ids {
                self.client.remove(&id).await?;
            }
            Ok(())
        })
    }

    fn healthy<'a>(&'a self, proxy_id: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let ids = self.resolve(proxy_id).await?;
            if ids.is_empty() {
                return Ok(false);
            }
            for id in ids {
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
