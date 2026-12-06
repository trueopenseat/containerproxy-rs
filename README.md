# containerproxy-rs

The engine that starts the containers of an app definition and proxies HTTP
and WebSocket traffic into them. A server that hosts data applications for
signed-in users builds on it.

## Status

Skeleton. The model, the backend contract, the dispatch rule and the heartbeat
rules are defined and tested; no container is started yet. The API will change
without notice until the first release.

## Layout

```text
crates/containerproxy
  src/model.rs       the app definition, the instance, its containers, slots
  src/backend.rs     the contract a container runtime implements
  src/dispatcher.rs  which instance serves a request, and whether one may start
  src/heartbeat.rs   when an unused instance is released
  src/error.rs
```

## Build and test

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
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
