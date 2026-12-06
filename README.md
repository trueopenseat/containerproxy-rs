# containerproxy-rs

The engine that starts the containers of an app definition and proxies HTTP
and WebSocket traffic into them. A server that hosts data applications for
signed-in users builds on it.

## Status

Stages E0 to E2 of `STAGES.md` are done: the model, the lifecycle and the
reverse proxy. `Engine` starts an instance in the background, waits for its
container to answer, routes HTTP and WebSocket traffic into it, counts
heartbeats, and releases what is idle or too old.

Stage E3 is half done: `containerproxy-docker` starts one container per
instance through the Docker Engine API, over a Unix socket or TCP. It is tested
against a fake daemon, because no container runtime runs in CI. Kubernetes is
the other half.

## Layout

```text
crates/containerproxy
  src/model.rs       the app definition, the instance, its containers, slots
  src/backend.rs     the contract a container runtime implements
  src/dispatcher.rs  which instance serves a request, and whether one may start
  src/heartbeat.rs   when an unused instance is released, and who was heard from
  src/readiness.rs   how long a starting container is given to answer
  src/registry.rs    the instances that exist right now
  src/engine.rs      start, stop, pause, release, maximum lifetime, maintenance
  src/proxy.rs       forwarding: HTTP, and WebSocket with ping injection
  src/events.rs      what happened, and the counters
  src/audit.rs       the audit log
crates/containerproxy-docker
  the Docker backend: its own Engine API client, over a Unix socket or TCP
crates/containerproxy-test
  an in-process backend and gateway, for testing servers built on the engine
```

## Build and test

```sh
cargo test --workspace
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo fmt --all --check
```

## Relationship to ContainerProxy

This is an independent implementation of the ideas of
[ContainerProxy](https://github.com/openanalytics/containerproxy), which is
Copyright OpenAnalytics and licensed under the Apache License, Version 2.0. No
code of that project is included at this stage; if any is derived later, the
attribution goes in `NOTICE` as the licence requires.

"ContainerProxy" is a product name of OpenAnalytics. This project is not
affiliated with, endorsed by, or a product of OpenAnalytics.

## Licence

Apache-2.0. See `LICENSE` and `NOTICE`.
