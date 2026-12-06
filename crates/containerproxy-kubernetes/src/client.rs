use crate::api::{Pod, PodView, Service, StatusError};
use bytes::Bytes;
use containerproxy::error::{Error, Result};
use http::{Method, Request, StatusCode, Uri};
use http_body_util::{BodyExt, Full};
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use rustls::{ClientConfig, RootCertStore};
use std::path::{Path, PathBuf};

/// The bearer token sent with every request.
#[derive(Debug, Clone)]
pub enum Token {
    /// A token that is known already.
    Static(String),
    /// A file to read the token from before every request, which is what a
    /// projected service account token needs: it is replaced while the pod
    /// runs.
    File(PathBuf),
}

impl Token {
    fn value(&self) -> Option<String> {
        let value = match self {
            Self::Static(token) => token.clone(),
            Self::File(path) => std::fs::read_to_string(path).ok()?,
        };
        let value = value.trim().to_string();
        (!value.is_empty()).then_some(value)
    }
}

/// A small client for the parts of the Kubernetes API the backend uses.
///
/// It speaks HTTPS with the certificate of the cluster, or plain HTTP for an
/// API server that is reachable without TLS, such as the one in the tests.
#[derive(Clone)]
pub struct KubernetesClient {
    http: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,
    base: String,
    token: Option<Token>,
}

fn tls_config(ca_file: Option<&Path>) -> Result<ClientConfig> {
    let mut roots = RootCertStore::empty();
    match ca_file {
        Some(path) => {
            let file = std::fs::File::open(path).map_err(|error| {
                Error::Backend(format!("cannot read {}: {error}", path.display()))
            })?;
            let mut reader = std::io::BufReader::new(file);
            for certificate in rustls_pemfile::certs(&mut reader) {
                let certificate = certificate.map_err(|error| {
                    Error::Backend(format!(
                        "{} is not a certificate file: {error}",
                        path.display()
                    ))
                })?;
                roots
                    .add(certificate)
                    .map_err(|error| Error::Backend(format!("{}: {error}", path.display())))?;
            }
        }
        None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
    }
    // The only crypto provider this crate enables is ring, so the default
    // builder cannot be ambiguous.
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(config)
}

impl KubernetesClient {
    pub fn new(base_url: &str, token: Option<Token>, ca_file: Option<&Path>) -> Result<Self> {
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        let connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(tls_config(ca_file)?)
            .https_or_http()
            .enable_http1()
            .wrap_connector(http);
        Ok(Self {
            http: Client::builder(hyper_util::rt::TokioExecutor::new()).build(connector),
            base: base_url.trim_end_matches('/').to_string(),
            token,
        })
    }

    fn url(&self, path: &str) -> Result<Uri> {
        format!("{}{path}", self.base)
            .parse()
            .map_err(|_| Error::Backend(format!("{path} is not a Kubernetes API path")))
    }

    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> Result<(StatusCode, Bytes)> {
        let uri = self.url(path)?;
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::ACCEPT, "application/json");
        if let Some(token) = self.token.as_ref().and_then(Token::value) {
            builder = builder.header(http::header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let request = builder
            .body(Full::new(Bytes::from(body.unwrap_or_default())))
            .map_err(|error| Error::Backend(error.to_string()))?;
        let response = self.http.request(request).await.map_err(|error| {
            Error::Backend(format!("the Kubernetes API is unreachable: {error}"))
        })?;
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .map_err(|error| Error::Backend(error.to_string()))?
            .to_bytes();
        Ok((status, bytes))
    }

    fn refuse(status: StatusCode, bytes: &Bytes, what: &str) -> Error {
        let parsed = serde_json::from_slice::<StatusError>(bytes).ok();
        let message = parsed
            .as_ref()
            .map(|error| error.message.clone())
            .filter(|message| !message.is_empty())
            .unwrap_or_else(|| String::from_utf8_lossy(bytes).to_string());
        let reason = parsed
            .as_ref()
            .map(|error| error.reason.clone())
            .filter(|reason| !reason.is_empty());
        Error::Backend(match reason {
            Some(reason) => format!("{what}: {status}: {reason}: {message}"),
            None => format!("{what}: {status}: {message}"),
        })
    }

    /// Whether the API server answers.
    pub async fn version(&self) -> Result<()> {
        let (status, bytes) = self.send(Method::GET, "/version", None).await?;
        if status.is_success() {
            Ok(())
        } else {
            Err(Self::refuse(status, &bytes, "the Kubernetes API refused"))
        }
    }

    pub async fn create_pod(&self, namespace: &str, pod: &Pod) -> Result<()> {
        let body = serde_json::to_vec(pod).map_err(|error| Error::Backend(error.to_string()))?;
        let (status, bytes) = self
            .send(
                Method::POST,
                &format!("/api/v1/namespaces/{namespace}/pods"),
                Some(body),
            )
            .await?;
        if status.is_success() {
            Ok(())
        } else {
            Err(Self::refuse(status, &bytes, "cannot create the pod"))
        }
    }

    pub async fn create_service(&self, namespace: &str, service: &Service) -> Result<()> {
        let body =
            serde_json::to_vec(service).map_err(|error| Error::Backend(error.to_string()))?;
        let (status, bytes) = self
            .send(
                Method::POST,
                &format!("/api/v1/namespaces/{namespace}/services"),
                Some(body),
            )
            .await?;
        if status.is_success() {
            Ok(())
        } else {
            Err(Self::refuse(status, &bytes, "cannot create the service"))
        }
    }

    /// The pod, or `None` when there is none.
    pub async fn pod(&self, namespace: &str, name: &str) -> Result<Option<PodView>> {
        let (status, bytes) = self
            .send(
                Method::GET,
                &format!("/api/v1/namespaces/{namespace}/pods/{name}"),
                None,
            )
            .await?;
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(Self::refuse(status, &bytes, "cannot read the pod"));
        }
        let pod =
            serde_json::from_slice(&bytes).map_err(|error| Error::Backend(error.to_string()))?;
        Ok(Some(pod))
    }

    pub async fn delete_pod(&self, namespace: &str, name: &str) -> Result<()> {
        self.delete(
            &format!("/api/v1/namespaces/{namespace}/pods/{name}"),
            "pod",
        )
        .await
    }

    pub async fn delete_service(&self, namespace: &str, name: &str) -> Result<()> {
        self.delete(
            &format!("/api/v1/namespaces/{namespace}/services/{name}"),
            "service",
        )
        .await
    }

    async fn delete(&self, path: &str, what: &str) -> Result<()> {
        let (status, bytes) = self.send(Method::DELETE, path, None).await?;
        if status.is_success() || status == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(Self::refuse(
                status,
                &bytes,
                &format!("cannot delete the {what}"),
            ))
        }
    }
}
