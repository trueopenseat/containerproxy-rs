use crate::audit::{AuditEntry, AuditSink, NoAudit};
use crate::backend::{ContainerBackend, StartRequest};
use crate::dispatcher::ProxyDispatcher;
use crate::error::{Error, Result};
use crate::events::{Event, EventSink, NoEvents};
use crate::heartbeat::{HeartbeatConfig, Heartbeats, ReleaseStrategy};
use crate::model::{Container, Proxy, ProxySpec, ProxyStatus};
use crate::proxy::{HttpClient, ProxyContext, http_client};
use crate::readiness::{ProbeClient, Readiness, probe_client, wait_ready};
use crate::registry::{Record, Registry};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

/// What the engine does around the containers.
#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub heartbeat: HeartbeatConfig,
    pub readiness: Readiness,
    /// What happens to an instance that is released.
    pub release_strategy: ReleaseStrategy,
    /// How often instances that live too long are looked for.
    pub max_lifetime_check_interval: Duration,
    /// Whether `shutdown` stops every instance.
    pub stop_on_shutdown: bool,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            heartbeat: HeartbeatConfig::default(),
            readiness: Readiness::default(),
            release_strategy: ReleaseStrategy::Stop,
            max_lifetime_check_interval: Duration::from_secs(300),
            stop_on_shutdown: true,
        }
    }
}

/// Starts, tracks and stops app instances, and hands the proxy what it needs to
/// route traffic into them.
#[derive(Clone)]
pub struct Engine {
    inner: Arc<Inner>,
}

struct Inner {
    backend: Arc<dyn ContainerBackend>,
    dispatcher: Arc<dyn ProxyDispatcher>,
    registry: Registry,
    heartbeats: Arc<Heartbeats>,
    config: EngineConfig,
    events: Arc<dyn EventSink>,
    audit: Arc<dyn AuditSink>,
    probe: ProbeClient,
    http: HttpClient,
    ids: AtomicU64,
}

impl Engine {
    pub fn new(
        backend: Arc<dyn ContainerBackend>,
        dispatcher: Arc<dyn ProxyDispatcher>,
        config: EngineConfig,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                backend,
                dispatcher,
                registry: Registry::default(),
                heartbeats: Arc::new(Heartbeats::default()),
                config,
                events: Arc::new(NoEvents),
                audit: Arc::new(NoAudit),
                probe: probe_client(),
                http: http_client(),
                ids: AtomicU64::new(0),
            }),
        }
    }

    pub fn with_events(mut self, events: Arc<dyn EventSink>) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("the engine is not shared yet");
        inner.events = events;
        self
    }

    pub fn with_audit(mut self, audit: Arc<dyn AuditSink>) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("the engine is not shared yet");
        inner.audit = audit;
        self
    }

    pub fn config(&self) -> &EngineConfig {
        &self.inner.config
    }

    pub fn registry(&self) -> &Registry {
        &self.inner.registry
    }

    pub fn heartbeats(&self) -> &Arc<Heartbeats> {
        &self.inner.heartbeats
    }

    pub fn backend(&self) -> &Arc<dyn ContainerBackend> {
        &self.inner.backend
    }

    /// What `proxy::forward` needs.
    pub fn proxy_context(&self) -> ProxyContext {
        ProxyContext {
            http: self.inner.http.clone(),
            heartbeats: Arc::clone(&self.inner.heartbeats),
            heartbeat: self.inner.config.heartbeat,
        }
    }

    /// Ask for an instance and return at once with its id. The instance
    /// becomes `Up` when its container answers; a caller that needs to wait
    /// uses `wait_for_status`.
    pub fn request_start(&self, spec: &ProxySpec, user_id: &str, instance: &str) -> Result<String> {
        let running_for_user = self.inner.registry.count_for(&spec.id, user_id);
        let running_total = self.inner.registry.count_total();
        self.inner
            .dispatcher
            .admits(spec, running_for_user, running_total)?;
        let id = self.next_id();
        let proxy = Proxy {
            id: id.clone(),
            spec_id: spec.id.clone(),
            user_id: user_id.to_string(),
            instance: instance.to_string(),
            status: ProxyStatus::New,
            containers: Vec::new(),
        };
        self.inner.registry.insert(Record {
            proxy,
            spec: spec.clone(),
            started_at: Instant::now(),
        })?;
        self.inner.heartbeats.touch(&id);
        self.emit(Event::StartRequested {
            proxy_id: id.clone(),
            spec_id: spec.id.clone(),
            user_id: user_id.to_string(),
            instance: instance.to_string(),
        });
        self.audit("start-requested", &id, &spec.id);

        let started = id.clone();
        let engine = self.clone();
        tokio::spawn(async move {
            engine.run_start(id).await;
        });
        Ok(started)
    }

    /// Ask for an instance and wait until it is up.
    pub async fn start(&self, spec: &ProxySpec, user_id: &str, instance: &str) -> Result<Proxy> {
        let id = self.request_start(spec, user_id, instance)?;
        self.wait_for_status(&id, ProxyStatus::Up, self.inner.config.readiness.budget * 2)
            .await
    }

    async fn run_start(&self, proxy_id: String) {
        let Some(record) = self.inner.registry.get(&proxy_id) else {
            return;
        };
        match self.start_containers(&record).await {
            Ok(containers) => {
                let _ = self.inner.registry.update(&proxy_id, |record| {
                    record.proxy.containers = containers;
                    record.proxy.status = ProxyStatus::Up;
                });
                self.inner.heartbeats.touch(&proxy_id);
                self.emit(Event::Up {
                    proxy_id: proxy_id.clone(),
                    spec_id: record.proxy.spec_id.clone(),
                    user_id: record.proxy.user_id.clone(),
                });
                self.audit("up", &proxy_id, &record.proxy.spec_id);
            }
            Err(error) => {
                self.emit(Event::Failed {
                    proxy_id: proxy_id.clone(),
                    spec_id: record.proxy.spec_id.clone(),
                    error: error.to_string(),
                });
                self.audit("failed", &proxy_id, &error.to_string());
                let _ = self.inner.backend.stop(&proxy_id).await;
                self.inner.registry.remove(&proxy_id);
                self.inner.heartbeats.forget(&proxy_id);
            }
        }
    }

    async fn start_containers(&self, record: &Record) -> Result<Vec<Container>> {
        let containers = self
            .inner
            .backend
            .start(StartRequest {
                spec: &record.spec,
                proxy_id: &record.proxy.id,
                user_id: &record.proxy.user_id,
                instance: &record.proxy.instance,
            })
            .await?;
        let target = containers
            .iter()
            .find_map(|container| container.target_uri.clone())
            .ok_or_else(|| {
                Error::NotReady("the backend reported no address to reach".to_string())
            })?;
        wait_ready(
            &self.inner.probe,
            self.inner.backend.as_ref(),
            &record.proxy.id,
            &target,
            &self.inner.config.readiness,
        )
        .await?;
        Ok(containers)
    }

    pub fn get(&self, proxy_id: &str) -> Option<Proxy> {
        self.inner.registry.get(proxy_id).map(|record| record.proxy)
    }

    pub fn list(&self) -> Vec<Proxy> {
        self.inner
            .registry
            .list()
            .into_iter()
            .map(|record| record.proxy)
            .collect()
    }

    /// Where the instance answers, once it is up.
    pub fn target(&self, proxy_id: &str) -> Option<String> {
        self.inner.registry.get(proxy_id).and_then(|record| {
            record
                .proxy
                .containers
                .iter()
                .find_map(|container| container.target_uri.clone())
        })
    }

    /// Record that somebody is using the instance.
    pub fn heartbeat(&self, proxy_id: &str) {
        if self.inner.registry.contains(proxy_id) {
            self.inner.heartbeats.touch(proxy_id);
        }
    }

    /// Wait until the instance is in `wanted`, or give up.
    pub async fn wait_for_status(
        &self,
        proxy_id: &str,
        wanted: ProxyStatus,
        timeout: Duration,
    ) -> Result<Proxy> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            match self.get(proxy_id) {
                Some(proxy) if proxy.status == wanted => return Ok(proxy),
                Some(_) => {}
                None => return Err(Error::UnknownProxy(proxy_id.to_string())),
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(Error::NotReady(format!(
                    "{proxy_id} is not {wanted:?} after {timeout:?}"
                )));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub async fn stop(&self, proxy_id: &str, reason: &str) -> Result<()> {
        let record = self
            .inner
            .registry
            .get(proxy_id)
            .ok_or_else(|| Error::UnknownProxy(proxy_id.to_string()))?;
        self.emit(Event::StopRequested {
            proxy_id: proxy_id.to_string(),
            reason: reason.to_string(),
        });
        let _ = self.inner.registry.update(proxy_id, |record| {
            record.proxy.status = ProxyStatus::Stopping;
        });
        let result = self.inner.backend.stop(proxy_id).await;
        self.inner.registry.remove(proxy_id);
        self.inner.heartbeats.forget(proxy_id);
        self.emit(Event::Stopped {
            proxy_id: proxy_id.to_string(),
            spec_id: record.proxy.spec_id.clone(),
            user_id: record.proxy.user_id.clone(),
            reason: reason.to_string(),
        });
        self.audit("stopped", proxy_id, reason);
        result
    }

    pub async fn pause(&self, proxy_id: &str) -> Result<()> {
        if !self.inner.backend.capabilities().pause {
            return Err(Error::Unsupported("pause"));
        }
        let _ = self.inner.registry.update(proxy_id, |record| {
            record.proxy.status = ProxyStatus::Pausing;
        });
        self.inner.backend.pause(proxy_id).await?;
        let _ = self.inner.registry.update(proxy_id, |record| {
            record.proxy.status = ProxyStatus::Paused;
        });
        self.emit(Event::Paused {
            proxy_id: proxy_id.to_string(),
        });
        self.audit("paused", proxy_id, "");
        Ok(())
    }

    pub async fn resume(&self, proxy_id: &str) -> Result<()> {
        if !self.inner.backend.capabilities().pause {
            return Err(Error::Unsupported("resume"));
        }
        let _ = self.inner.registry.update(proxy_id, |record| {
            record.proxy.status = ProxyStatus::Resuming;
        });
        self.inner.backend.resume(proxy_id).await?;
        let _ = self.inner.registry.update(proxy_id, |record| {
            record.proxy.status = ProxyStatus::Up;
        });
        self.inner.heartbeats.touch(proxy_id);
        self.emit(Event::Resumed {
            proxy_id: proxy_id.to_string(),
        });
        self.audit("resumed", proxy_id, "");
        Ok(())
    }

    /// Release every instance that has been silent for too long. Returns how
    /// many were released.
    pub async fn release_idle(&self) -> usize {
        let mut released = 0;
        for id in self.inner.heartbeats.idle(&self.inner.config.heartbeat) {
            if !self.inner.registry.contains(&id) {
                self.inner.heartbeats.forget(&id);
                continue;
            }
            if self.release(&id, "idle").await.is_ok() {
                released += 1;
            }
        }
        released
    }

    /// Release every instance that has lived longer than its definition
    /// allows, however busy it is.
    pub async fn enforce_max_lifetime(&self) -> usize {
        let mut released = 0;
        for record in self.inner.registry.list() {
            let Some(lifetime) = record.spec.max_lifetime else {
                continue;
            };
            if record.started_at.elapsed() > lifetime
                && self.release(&record.proxy.id, "max-lifetime").await.is_ok()
            {
                released += 1;
            }
        }
        released
    }

    async fn release(&self, proxy_id: &str, reason: &str) -> Result<()> {
        let result = match self.inner.config.release_strategy {
            ReleaseStrategy::Stop => self.stop(proxy_id, reason).await,
            ReleaseStrategy::Pause => self.pause(proxy_id).await,
        };
        if result.is_ok() {
            self.emit(Event::Released {
                proxy_id: proxy_id.to_string(),
                reason: reason.to_string(),
            });
        }
        result
    }

    /// Run the two periodic tasks: release what is idle, and release what has
    /// lived too long.
    pub fn spawn_maintenance(&self) -> JoinHandle<()> {
        let engine = self.clone();
        let mut idle = tokio::time::interval(engine.inner.config.heartbeat.cleanup_interval());
        idle.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut lifetime = tokio::time::interval(engine.inner.config.max_lifetime_check_interval);
        lifetime.set_missed_tick_behavior(MissedTickBehavior::Delay);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = idle.tick() => {
                        engine.release_idle().await;
                    }
                    _ = lifetime.tick() => {
                        engine.enforce_max_lifetime().await;
                    }
                }
            }
        })
    }

    /// Stop every instance, when the configuration says so. Returns how many
    /// were stopped.
    pub async fn shutdown(&self) -> usize {
        if !self.inner.config.stop_on_shutdown {
            return 0;
        }
        let mut stopped = 0;
        for record in self.inner.registry.list() {
            if self.stop(&record.proxy.id, "shutdown").await.is_ok() {
                stopped += 1;
            }
        }
        stopped
    }

    fn emit(&self, event: Event) {
        self.inner.events.emit(event);
    }

    fn audit(&self, action: &str, proxy_id: &str, detail: &str) {
        self.inner
            .audit
            .record(AuditEntry::new(action, proxy_id, detail));
    }

    fn next_id(&self) -> String {
        let counter = self.inner.ids.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or(0);
        format!("{nanos:x}-{counter:x}")
    }
}
