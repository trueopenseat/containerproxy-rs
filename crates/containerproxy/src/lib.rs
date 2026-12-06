//! The engine that starts containers for an app definition and proxies HTTP
//! and WebSocket traffic into them.
//!
//! This crate is an independent implementation. It is not affiliated with,
//! endorsed by, or derived from OpenAnalytics' ContainerProxy; no code of that
//! project is included. See the NOTICE file.
//!
//! Status: stages E0 to E6 of `STAGES.md`. The lifecycle, the reverse proxy,
//! containers shared between users, a state store and metrics work; the
//! container backends are separate crates.

pub mod audit;
pub mod backend;
pub mod connections;
pub mod dispatcher;
pub mod engine;
pub mod error;
pub mod events;
pub mod heartbeat;
pub mod metrics;
pub mod model;
pub mod proxy;
pub mod readiness;
pub mod registry;
pub mod store;

pub use engine::{Engine, EngineConfig, Recovery};
pub use error::{Error, Result};
pub use events::{Event, EventSink, Statistics};
pub use metrics::{RecentEvents, Snapshot, prometheus};
pub use store::{MemoryStore, StateStore};
