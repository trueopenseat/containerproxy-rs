//! The Kubernetes backend: one app instance is one pod, with a service in
//! front of it so that the proxy reaches it by a name that does not change.
//!
//! The backend talks to the API server itself instead of through a client
//! library, so that every request it makes can be checked against a fake API
//! server in the tests. What the tests cannot check is a real cluster: none
//! runs in CI. The TLS settings are therefore compiled but not exercised.

pub mod api;
pub mod client;

pub use client::{KubernetesClient, Token};

use api::{
    ContainerPort, ContainerSpec, EnvVar, HostPath, ObjectMeta, Pod, PodSpec, Service, ServicePort,
    ServiceSpec, Volume, VolumeMount,
};
use containerproxy::backend::{BackendCapabilities, BoxFuture, ContainerBackend, StartRequest};
use containerproxy::error::{Error, Result};
use containerproxy::model::{Container, RuntimeValueKind};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// The label that ties the service to the pod of one instance.
const SELECTOR: &str = "containerproxy.instance-name";

/// How the backend reaches the API server, and what it puts on what it starts.
#[derive(Debug, Clone)]
pub struct KubernetesConfig {
    /// The API server, for example `https://kubernetes.default.svc`.
    pub base_url: String,
    /// The namespace pods and services are created in.
    pub namespace: String,
    /// A bearer token that is known already.
    pub token: Option<String>,
    /// A file to read the bearer token from before every request.
    pub token_file: Option<PathBuf>,
    /// The certificate authority that signs the API server's certificate.
    pub ca_file: Option<PathBuf>,
    /// The domain services are reachable under, for example
    /// `svc.cluster.local`.
    pub service_domain: String,
    /// The pull policy for the app image, for example `IfNotPresent`.
    pub image_pull_policy: Option<String>,
    /// The service account the pod runs as.
    pub service_account: Option<String>,
}

impl Default for KubernetesConfig {
    fn default() -> Self {
        Self {
            base_url: "https://kubernetes.default.svc".to_string(),
            namespace: "default".to_string(),
            token: None,
            token_file: None,
            ca_file: None,
            service_domain: "svc.cluster.local".to_string(),
            image_pull_policy: None,
            service_account: None,
        }
    }
}

impl KubernetesConfig {
    /// The settings a pod of this cluster gets: the API server address from
    /// the environment, the namespace of the pod, and the token and certificate
    /// the kubelet mounts into it.
    pub fn in_cluster() -> Option<Self> {
        let host = std::env::var("KUBERNETES_SERVICE_HOST").ok()?;
        let port = std::env::var("KUBERNETES_SERVICE_PORT").ok()?;
        let directory = Path::new("/var/run/secrets/kubernetes.io/serviceaccount");
        let namespace = std::fs::read_to_string(directory.join("namespace")).ok()?;
        Some(Self {
            base_url: format!("https://{host}:{port}"),
            namespace: namespace.trim().to_string(),
            token: None,
            token_file: Some(directory.join("token")),
            ca_file: Some(directory.join("ca.crt")),
            ..Self::default()
        })
    }

    fn token(&self) -> Option<Token> {
        match (&self.token, &self.token_file) {
            (Some(token), _) => Some(Token::Static(token.clone())),
            (None, Some(path)) => Some(Token::File(path.clone())),
            (None, None) => None,
        }
    }
}

/// Starts app instances as pods with a service in front of them.
pub struct KubernetesBackend {
    client: KubernetesClient,
    config: KubernetesConfig,
}

impl KubernetesBackend {
    pub fn new(config: KubernetesConfig) -> Result<Self> {
        let client =
            KubernetesClient::new(&config.base_url, config.token(), config.ca_file.as_deref())?;
        Ok(Self { client, config })
    }

    /// The name of the pod and the service of one instance.
    ///
    /// It is derived from the proxy id, so a backend that forgot what it
    /// started can still find it, and it stays inside what Kubernetes accepts
    /// for a name: lower-case letters, digits and dashes, at most 63
    /// characters. Ids that are not valid are rewritten, and a digest of the
    /// original keeps two rewritten ids apart.
    pub fn resource_name(proxy_id: &str) -> String {
        let mut name = String::from("cp-");
        for character in proxy_id.chars() {
            let character = character.to_ascii_lowercase();
            if character.is_ascii_alphanumeric() {
                name.push(character);
            } else if !name.ends_with('-') {
                name.push('-');
            }
        }
        let digest = format!("{:016x}", fnv1a(proxy_id.as_bytes()));
        name.truncate(63 - 1 - digest.len());
        let name = name.trim_end_matches('-');
        format!("{name}-{digest}")
    }

    /// Where the proxy reaches the instance.
    pub fn target_uri(&self, name: &str, port: u16) -> String {
        if self.config.service_domain.is_empty() {
            format!("http://{name}:{port}")
        } else {
            format!(
                "http://{name}.{}.{}:{port}",
                self.config.namespace, self.config.service_domain
            )
        }
    }
}

/// FNV-1a, 64 bit: a small stable digest, so the same id gives the same name
/// on every node and in every run.
fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// A value Kubernetes accepts for a label: letters, digits, dashes,
/// underscores and dots, at most 63 characters, starting and ending with a
/// letter or a digit.
fn label_value(value: &str) -> String {
    let mut out: String = value
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.') {
                character
            } else {
                '-'
            }
        })
        .collect();
    out.truncate(63);
    out.trim_matches(|character: char| !character.is_ascii_alphanumeric())
        .to_string()
}

/// One `source:target[:mode]` volume as a host path and a mount.
fn volume(index: usize, definition: &str) -> Result<(Volume, VolumeMount)> {
    let parts: Vec<&str> = definition.split(':').collect();
    let (source, target, mode) = match parts.as_slice() {
        [source, target] => (*source, *target, ""),
        [source, target, mode] => (*source, *target, *mode),
        _ => {
            return Err(Error::InvalidSpec(format!(
                "{definition} is not a volume of the form source:target[:mode]"
            )));
        }
    };
    let name = format!("vol-{index}");
    Ok((
        Volume {
            name: name.clone(),
            host_path: HostPath {
                path: source.to_string(),
            },
        },
        VolumeMount {
            name,
            mount_path: target.to_string(),
            read_only: mode.split(',').any(|option| option == "ro"),
        },
    ))
}

/// The container ports of a request, one per slot.
fn slot_ports(request: &StartRequest<'_>) -> Result<Vec<u16>> {
    let spec = request.spec;
    let first = spec.container_port.ok_or_else(|| {
        Error::InvalidSpec(format!(
            "{}: the kubernetes backend needs container-port",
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
    Ok((first..=last as u16).collect())
}

fn build_pod(
    request: &StartRequest<'_>,
    config: &KubernetesConfig,
    name: &str,
    ports: &[u16],
) -> Result<Pod> {
    let spec = request.spec;
    let runtime_values = request.runtime_values();

    let mut labels: BTreeMap<String, String> = spec
        .labels
        .iter()
        .map(|(key, value)| (key.clone(), label_value(value)))
        .collect();
    labels.extend(
        runtime_values
            .iter()
            .filter(|value| value.kind == RuntimeValueKind::Label)
            .map(|value| (value.key.clone(), label_value(&value.value))),
    );
    labels.insert(SELECTOR.to_string(), name.to_string());

    let mut env: Vec<EnvVar> = spec
        .env
        .iter()
        .map(|(name, value)| EnvVar {
            name: name.clone(),
            value: value.clone(),
        })
        .collect();
    env.extend(
        runtime_values
            .iter()
            .filter(|value| value.kind == RuntimeValueKind::Env)
            .map(|value| EnvVar {
                name: value.key.clone(),
                value: value.value.clone(),
            }),
    );

    let mut volumes = Vec::new();
    let mut volume_mounts = Vec::new();
    for (index, definition) in spec.volumes.iter().enumerate() {
        let (volume, mount) = volume(index, definition)?;
        volumes.push(volume);
        volume_mounts.push(mount);
    }

    Ok(Pod {
        api_version: "v1".to_string(),
        kind: "Pod".to_string(),
        metadata: ObjectMeta {
            name: name.to_string(),
            namespace: config.namespace.clone(),
            labels,
        },
        spec: PodSpec {
            containers: vec![ContainerSpec {
                name: "app".to_string(),
                image: spec.container_image.clone(),
                command: spec.command.clone(),
                ports: ports
                    .iter()
                    .map(|port| ContainerPort {
                        container_port: *port,
                    })
                    .collect(),
                env,
                volume_mounts,
                image_pull_policy: config.image_pull_policy.clone(),
            }],
            // An instance is released by deleting its pod; it must not come
            // back on its own.
            restart_policy: "Never".to_string(),
            volumes,
            service_account: config.service_account.clone(),
        },
    })
}

fn build_service(config: &KubernetesConfig, name: &str, ports: &[u16]) -> Service {
    Service {
        api_version: "v1".to_string(),
        kind: "Service".to_string(),
        metadata: ObjectMeta {
            name: name.to_string(),
            namespace: config.namespace.clone(),
            labels: BTreeMap::from([(SELECTOR.to_string(), name.to_string())]),
        },
        spec: ServiceSpec {
            selector: BTreeMap::from([(SELECTOR.to_string(), name.to_string())]),
            ports: ports
                .iter()
                .map(|port| ServicePort {
                    port: *port,
                    target_port: *port,
                })
                .collect(),
        },
    }
}

impl ContainerBackend for KubernetesBackend {
    fn name(&self) -> &'static str {
        "kubernetes"
    }

    fn capabilities(&self) -> BackendCapabilities {
        // Kubernetes has no way to freeze a pod.
        BackendCapabilities { pause: false }
    }

    fn start<'a>(&'a self, request: StartRequest<'a>) -> BoxFuture<'a, Result<Vec<Container>>> {
        Box::pin(async move {
            let ports = slot_ports(&request)?;
            let name = Self::resource_name(request.proxy_id);
            let namespace = self.config.namespace.as_str();

            let pod = build_pod(&request, &self.config, &name, &ports)?;
            self.client.create_pod(namespace, &pod).await?;
            let service = build_service(&self.config, &name, &ports);
            if let Err(error) = self.client.create_service(namespace, &service).await {
                // Without the service the instance cannot be reached, so the
                // pod is not left behind.
                let _ = self.client.delete_pod(namespace, &name).await;
                return Err(error);
            }

            // One address per slot, in slot order.
            let runtime_values = request.runtime_values();
            let containers = ports
                .iter()
                .enumerate()
                .map(|(index, port)| Container {
                    id: name.clone(),
                    name: format!("{name}-{index}"),
                    target_uri: Some(self.target_uri(&name, *port)),
                    runtime_values: runtime_values.clone(),
                })
                .collect();
            Ok(containers)
        })
    }

    fn stop<'a>(&'a self, proxy_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let name = Self::resource_name(proxy_id);
            let namespace = self.config.namespace.as_str();
            self.client.delete_service(namespace, &name).await?;
            self.client.delete_pod(namespace, &name).await
        })
    }

    /// Whether the pod is still on its way or running. A pod that is still
    /// pending counts as healthy: it is pulling its image or waiting for a
    /// node, and the engine must not give up on it. One that failed, finished
    /// or is gone does not.
    fn healthy<'a>(&'a self, proxy_id: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let name = Self::resource_name(proxy_id);
            match self.client.pod(&self.config.namespace, &name).await? {
                Some(pod) => Ok(!matches!(pod.status.phase.as_str(), "Failed" | "Succeeded")),
                None => Ok(false),
            }
        })
    }
}
