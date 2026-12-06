# containerproxy-rs

The engine that starts the containers of an app definition and proxies HTTP
and WebSocket traffic into them. A server that hosts data applications for
signed-in users builds on it.

## Status

Stages E0 to E2 of `STAGES.md` are done: the model, the lifecycle and the
reverse proxy. `Engine` starts an instance in the background, waits for its
container to answer, routes HTTP and WebSocket traffic into it, counts
heartbeats, and releases what is idle or too old.

Stage E3 is done. `containerproxy-docker` starts one container per instance
through the Docker Engine API, over a Unix socket or TCP.
`containerproxy-kubernetes` starts one pod per instance with a service in front
of it, and reaches it by the service name. Both talk to the API themselves, so
every request they make is checked against a fake API server in the tests; no
container runtime runs in CI, so neither is verified against a real one.

Stage E6 is done. `Statistics` counts every event, `RecentEvents` keeps the
last ones for an admin page, and `metrics::prometheus` renders what is running
right now as Prometheus text. `EventSinks` feeds several sinks at once.

Stage E5 is done. What the engine knows can be kept in a store, so a server
finds its instances again after a restart: `MemoryStore` by default, and
`containerproxy-sqlite` for a file. `Engine::recover` asks the backend whether
each container is still there, adopts what is, forgets what is gone and reports
what belongs to a definition it no longer knows. A store does not make several
active servers safe; there is no lease on an instance.

Stage E4 is done. A definition with `slots` shares one container between that
many users: the container is started without an owner, a user who asks for the
app is given a free slot, and the slot stays theirs until their instance is
released. `pre-initialise` keeps containers started ahead of time, so the next
user does not wait for one. A shared container cannot be paused, because
freezing it would freeze everybody in it.

## Layout

```text
crates/containerproxy
  src/model.rs       the app definition, the instance, its containers, slots
  src/backend.rs     the contract a container runtime implements
  src/dispatcher.rs  which instance serves a request, and whether one may start
  src/heartbeat.rs   when an unused instance is released, and who was heard from
  src/readiness.rs   how long a starting container is given to answer
  src/registry.rs    the instances that exist right now
  src/engine.rs      start, stop, pause, release, maximum lifetime, slots, maintenance
  src/proxy.rs       forwarding: HTTP, and WebSocket with ping injection
  src/events.rs      what happened, and the counters
  src/audit.rs       the audit log
  src/store.rs       what the engine keeps between restarts
  src/metrics.rs     Prometheus text, and the last events
crates/containerproxy-docker
  the Docker backend: its own Engine API client, over a Unix socket or TCP
crates/containerproxy-kubernetes
  the Kubernetes backend: a pod and a service per instance, its own API client
crates/containerproxy-sqlite
  a state store in SQLite, so a server finds its instances after a restart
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

## Publishing

The five crates are prepared for crates.io and nothing is published yet. Publish
in this order, because each one depends on the ones before it:

1. containerproxy
2. containerproxy-test
3. containerproxy-docker, containerproxy-kubernetes and containerproxy-sqlite
