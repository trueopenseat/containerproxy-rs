use crate::backend::ContainerBackend;
use crate::error::{Error, Result};
use bytes::Bytes;
use http::Uri;
use http_body_util::Full;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use std::time::Duration;

/// The HTTP client that asks a container whether it answers yet.
pub type ProbeClient = Client<HttpConnector, Full<Bytes>>;

pub fn probe_client() -> ProbeClient {
    Client::builder(TokioExecutor::new()).build_http()
}

/// How long a starting container is given to answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Readiness {
    /// The whole budget, from the first attempt to the last.
    pub budget: Duration,
    /// The timeout of one attempt once the fast attempts are used up.
    pub request_timeout: Duration,
    /// The first attempts are quick, so that a container which is already
    /// listening is not waited for.
    pub fast_attempts: u32,
    pub fast_timeout: Duration,
}

impl Default for Readiness {
    fn default() -> Self {
        Self {
            budget: Duration::from_millis(20_000),
            request_timeout: Duration::from_millis(5_000),
            fast_attempts: 5,
            fast_timeout: Duration::from_millis(200),
        }
    }
}

/// The answers that mean "the container is listening": any success, and any
/// redirect.
const ACCEPTABLE: [u16; 6] = [200, 301, 302, 303, 307, 308];

/// Ask `target` until it answers, until the budget runs out, or until the
/// backend says the container is gone.
pub async fn wait_ready(
    client: &ProbeClient,
    backend: &dyn ContainerBackend,
    proxy_id: &str,
    target: &str,
    readiness: &Readiness,
) -> Result<()> {
    let uri: Uri = target
        .parse()
        .map_err(|_| Error::NotReady(format!("{target} is not an address")))?;
    let deadline = tokio::time::Instant::now() + readiness.budget;
    let mut attempt = 0_u32;
    loop {
        attempt += 1;
        let timeout = if attempt <= readiness.fast_attempts {
            readiness.fast_timeout
        } else {
            readiness.request_timeout
        };
        if let Ok(Ok(response)) = tokio::time::timeout(timeout, client.get(uri.clone())).await
            && ACCEPTABLE.contains(&response.status().as_u16())
        {
            return Ok(());
        }
        if attempt > readiness.fast_attempts && !backend.healthy(proxy_id).await? {
            return Err(Error::NotReady(
                "the container is no longer running".to_string(),
            ));
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(Error::NotReady(format!(
                "no answer from {target} within {:?}",
                readiness.budget
            )));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
