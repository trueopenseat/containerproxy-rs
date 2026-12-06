use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The body of `POST /containers/create`.
#[derive(Debug, Clone, Serialize)]
pub struct CreateRequest {
    #[serde(rename = "Image")]
    pub image: String,
    #[serde(rename = "Env", skip_serializing_if = "Vec::is_empty")]
    pub env: Vec<String>,
    #[serde(rename = "Labels", skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    #[serde(rename = "ExposedPorts", skip_serializing_if = "BTreeMap::is_empty")]
    pub exposed_ports: BTreeMap<String, serde_json::Value>,
    #[serde(rename = "HostConfig")]
    pub host_config: HostConfig,
    #[serde(rename = "Cmd", skip_serializing_if = "Option::is_none")]
    pub command: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct HostConfig {
    #[serde(rename = "PortBindings")]
    pub port_bindings: BTreeMap<String, Vec<PortBinding>>,
    #[serde(rename = "Binds", skip_serializing_if = "Vec::is_empty")]
    pub binds: Vec<String>,
    #[serde(rename = "NetworkMode", skip_serializing_if = "Option::is_none")]
    pub network_mode: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PortBinding {
    #[serde(rename = "HostIp")]
    pub host_ip: String,
    #[serde(rename = "HostPort")]
    pub host_port: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateResponse {
    #[serde(rename = "Id")]
    pub id: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Inspect {
    #[serde(rename = "Id", default)]
    pub id: String,
    #[serde(rename = "State")]
    pub state: InspectState,
    #[serde(rename = "NetworkSettings", default)]
    pub network_settings: NetworkSettings,
}

#[derive(Debug, Clone, Deserialize)]
pub struct InspectState {
    #[serde(rename = "Running")]
    pub running: bool,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct NetworkSettings {
    #[serde(rename = "Ports", default)]
    pub ports: BTreeMap<String, Option<Vec<PortMap>>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PortMap {
    #[serde(rename = "HostPort")]
    pub host_port: String,
}

/// The body of `GET /version`, of which the API version matters here.
#[derive(Debug, Clone, Deserialize)]
pub struct VersionResponse {
    /// The newest version of the API the daemon serves, such as `1.51`.
    #[serde(rename = "ApiVersion", default)]
    pub api_version: Option<String>,
    /// The oldest version the daemon still serves.
    #[serde(rename = "MinAPIVersion", default)]
    pub min_api_version: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ErrorResponse {
    #[serde(rename = "message")]
    pub message: String,
}
