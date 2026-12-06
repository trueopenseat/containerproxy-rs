# Stages

The engine grows in stages. Each one is usable on its own, and each is verified
before the next starts.

| Stage | Adds | Verified by |
| --- | --- | --- |
| E1 | Lifecycle: the registry of app instances, dispatch, the readiness check, release on idle, maximum lifetime, the audit log | tests with an in-process backend |
| E2 | Reverse proxy: HTTP and WebSocket upgrade into a container, ping injection, one heartbeat per proxied request | tests against an in-process upstream |
| E3 | Container backends: the Docker Engine API, then Kubernetes | tests against a fake API server; no container runtime in CI |
| E4 | Sharing: slots in a container started ahead of time, pre-initialisation, pause and resume | tests with the in-process backend |
| E5 | State: a store trait, memory and SQLite, several nodes | tests |
| E6 | Observability: events, statistics, Prometheus metrics | tests |

## Status

| Stage | State |
| --- | --- |
| E0 | Model, backend contract, dispatch rule and heartbeat rules: done |
| E1 to E6 | In progress |
