//! A minimal HTTP server in front of the engine: `/proxy/<instance id>/<path>`
//! is forwarded into that instance. Servers built on the engine have their own
//! routes; this one exists so that the engine can be tested on its own.

use bytes::Bytes;
use containerproxy::engine::Engine;
use containerproxy::proxy::{ProxyBody, forward};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use std::convert::Infallible;
use std::net::SocketAddr;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

/// A running gateway.
pub struct Gateway {
    pub addr: SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
}

impl Gateway {
    /// Stop the gateway.
    pub fn stop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Serve `/proxy/<instance id>/<path>` into the instance.
pub async fn serve(engine: Engine) -> std::io::Result<Gateway> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (shutdown, mut shutdown_receiver) = oneshot::channel();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut shutdown_receiver => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break };
                    let engine = engine.clone();
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let service = service_fn(move |request| handle(engine.clone(), request));
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, service)
                            .with_upgrades()
                            .await;
                    });
                }
            }
        }
    });
    Ok(Gateway {
        addr,
        shutdown: Some(shutdown),
    })
}

fn full(text: impl Into<Bytes>) -> ProxyBody {
    Full::new(text.into())
        .map_err(|never| match never {})
        .boxed()
}

async fn handle(
    engine: Engine,
    request: Request<Incoming>,
) -> Result<Response<ProxyBody>, Infallible> {
    let path = request.uri().path().to_string();
    let query = request
        .uri()
        .query()
        .map(|query| format!("?{query}"))
        .unwrap_or_default();
    let Some(rest) = path.strip_prefix("/proxy/") else {
        return Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(full("no such route\n"))
            .expect("response"));
    };
    let (id, remainder) = match rest.find('/') {
        Some(position) => (&rest[..position], &rest[position..]),
        None => (rest, "/"),
    };
    let Some(target) = engine.target(id) else {
        return Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(full("no such instance\n"))
            .expect("response"));
    };
    let path_and_query = format!("{remainder}{query}");
    match forward(
        &engine.proxy_context(),
        id,
        &target,
        &path_and_query,
        request,
    )
    .await
    {
        Ok(response) => Ok(response),
        Err(error) => Ok(Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(full(format!("{error}\n")))
            .expect("response")),
    }
}
