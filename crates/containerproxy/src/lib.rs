//! The engine that starts containers for an app definition and proxies HTTP
//! and WebSocket traffic into them.
//!
//! This crate is an independent implementation. It is not affiliated with,
//! endorsed by, or derived from OpenAnalytics' ContainerProxy; no code of that
//! project is included. See the NOTICE file.
//!
//! Status: skeleton. The model, the backend contract, the dispatch rule and
//! the heartbeat rules are defined and tested. Nothing starts a container yet.

pub mod backend;
pub mod dispatcher;
pub mod error;
pub mod heartbeat;
pub mod model;

pub use error::{Error, Result};
