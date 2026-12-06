# Stages

The engine grows in stages. Each one is usable on its own, and each is verified
before the next starts.

| Stage | Adds | Verified by |
| --- | --- | --- |
| E1 | Lifecycle: the registry of app instances, dispatch, the readiness check, release on idle, maximum lifetime, the audit log | tests with an in-process backend |
| E2 | Reverse proxy: HTTP and WebSocket upgrade into a container, ping injection, one heartbeat per proxied request | tests against an in-process upstream |
| E3 | Container backends: the Docker Engine API, then Kubernetes | tests against a fake API server; no container runtime in CI |
| E4 | Sharing: slots in a container started ahead of time, pre-initialisation, pause and resume | tests with the in-process backend |
| E5 | State: a store trait, memory and SQLite, so a server picks its instances up again | tests |
| E6 | Observability: events, statistics, Prometheus metrics | tests |

## Status

| Stage | State |
| --- | --- |
| E0 | Model, backend contract, dispatch rule and heartbeat rules: done |
| E1 | Done: 11 lifecycle tests |
| E2 | Done: 6 proxy tests, HTTP and WebSocket |
| E3 | Done: Docker, 11 tests against a fake daemon; Kubernetes, 15 tests against a fake API server |
| E4 | Done: slots in a container started ahead of time, pre-initialisation, pause and resume; 11 sharing tests |
| E5 | Done: memory and SQLite stores, recovery after a restart; 5 recovery tests and 5 SQLite tests |
| E6 | Done: counters, the last events, and Prometheus text; 2 unit tests and 3 observability tests |

## What "verified" means here

The lifecycle and the proxy are verified against `containerproxy-test`, which
starts a real HTTP and WebSocket upstream on a loopback port and puts a minimal
gateway in front of the engine. The container backends of E3 cannot be verified
that way: they need a container runtime, which CI does not have. They are tested
against a fake API server instead, and the difference is stated in their tests.

Two things in the Kubernetes backend are therefore compiled but not exercised:
the TLS settings, because the fake API server speaks plain HTTP, and the
in-cluster settings, which are read from files the kubelet mounts.

The store of E5 makes one server restartable. It does not make several active
servers safe: nothing leases an instance to one server, so two servers that
recover the same state would both serve the same instances. A cluster needs a
lease on top of the store, which is not written.
