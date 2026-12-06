use crate::audit::{AuditEntry, AuditSink, NoAudit};
use crate::backend::{ContainerBackend, StartRequest};
use crate::connections::Connections;
use crate::dispatcher::ProxyDispatcher;
use crate::error::{Error, Result};
use crate::events::{Event, EventSink, NoEvents};
use crate::heartbeat::{HeartbeatConfig, Heartbeats, ReleaseStrategy};
use crate::model::{
    Container, LoadBalancing, NOBODY, Proxy, ProxySpec, ProxyStatus, SharedContainer, SharedRef,
    Slot,
};
use crate::proxy::{HttpClient, ProxyContext, http_client};
use crate::readiness::{ProbeClient, Readiness, probe_client, wait_ready};
use crate::registry::{Record, Registry, SharedRecord};
use crate::store::{MemoryStore, StateStore};
use futures_util::future::try_join_all;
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

/// What `Engine::recover` did with what it found in the store.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Recovery {
    /// Instances that are running again.
    pub adopted: Vec<String>,
    /// Shared containers that are running again.
    pub adopted_shared: Vec<String>,
    /// Instances and containers whose container is gone; they were forgotten.
    pub gone: Vec<String>,
    /// Instances and containers whose definition is not known any more; they
    /// were left alone.
    pub unknown: Vec<String>,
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
    failures: Failures,
    store: Arc<dyn StateStore>,
    /// Held while the containers of a definition that serves everybody are
    /// looked for and started, so that two requests cannot start too many.
    singles: std::sync::Mutex<()>,
    /// What is open into each instance right now.
    connections: Arc<Connections>,
    /// Counts the requests that were handed out, so that round robin moves on.
    turns: AtomicU64,
}

/// Why an instance that is no longer there did not come up. Kept for a short
/// while, so that a caller waiting for it is told what went wrong instead of
/// only that it is gone.
#[derive(Debug, Default)]
struct Failures {
    reasons: std::sync::Mutex<FailureLog>,
}

#[derive(Debug, Default)]
struct FailureLog {
    reasons: std::collections::HashMap<String, String>,
    order: std::collections::VecDeque<String>,
}

impl Failures {
    const KEEP: usize = 256;

    fn remember(&self, id: &str, reason: String) {
        let mut log = self
            .reasons
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if log.reasons.insert(id.to_string(), reason).is_none() {
            log.order.push_back(id.to_string());
        }
        while log.order.len() > Self::KEEP {
            if let Some(oldest) = log.order.pop_front() {
                log.reasons.remove(&oldest);
            }
        }
    }

    fn take(&self, id: &str) -> Option<String> {
        let mut log = self
            .reasons
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        log.order.retain(|known| known != id);
        log.reasons.remove(id)
    }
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
                failures: Failures::default(),
                store: Arc::new(MemoryStore::default()),
                singles: std::sync::Mutex::new(()),
                connections: Arc::new(Connections::default()),
                turns: AtomicU64::new(0),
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

    /// Keep what the engine knows in `store`, so that a server can pick its
    /// instances up again after a restart.
    pub fn with_store(mut self, store: Arc<dyn StateStore>) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("the engine is not shared yet");
        inner.store = store;
        self
    }

    pub fn store(&self) -> &Arc<dyn StateStore> {
        &self.inner.store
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
            connections: Arc::clone(&self.inner.connections),
        }
    }

    /// What is open into each instance right now: a request that is being
    /// forwarded, or a WebSocket tunnel.
    pub fn connections(&self) -> &Arc<Connections> {
        &self.inner.connections
    }

    /// Ask for an instance and return at once with its id. The instance
    /// becomes `Up` when its container answers; a caller that needs to wait
    /// uses `wait_for_status`.
    ///
    /// A definition that shares a container between users hands out a slot in
    /// a shared container instead of starting one. A definition that serves
    /// everybody from one container answers with that container, whoever asks
    /// and however many already use it.
    pub fn request_start(&self, spec: &ProxySpec, user_id: &str, instance: &str) -> Result<String> {
        if spec.single {
            return self.request_single(spec);
        }
        let running_for_user = self.inner.registry.count_for(&spec.id, user_id);
        let running_total = self.inner.registry.count_total();
        self.inner
            .dispatcher
            .admits(spec, running_for_user, running_total)?;
        if spec.slots.unwrap_or(1) > 1 {
            return self.request_slot(spec, user_id, instance);
        }

        let id = self.next_id();
        let proxy = Proxy {
            id: id.clone(),
            spec_id: spec.id.clone(),
            user_id: user_id.to_string(),
            instance: instance.to_string(),
            status: ProxyStatus::New,
            containers: Vec::new(),
            shared: None,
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
        self.persist(&id);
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

    /// Hand out a slot in a shared container, starting one when every
    /// container of this app is full.
    fn request_slot(&self, spec: &ProxySpec, user_id: &str, instance: &str) -> Result<String> {
        let slots = spec.slots.unwrap_or(1);
        let proxy_id = self.next_id();

        // Two requests that arrive together may each start a container; that
        // costs one container too many for a moment, and never hands the same
        // slot to two users.
        let mut start_container = false;
        let (container_id, slot_id) = match self.inner.registry.claim_free_slot(&spec.id, user_id) {
            Some(claimed) => claimed,
            None => {
                let container_id = self.next_id();
                self.inner.registry.insert_shared(SharedRecord {
                    container: SharedContainer {
                        id: container_id.clone(),
                        spec_id: spec.id.clone(),
                        status: ProxyStatus::New,
                        containers: Vec::new(),
                        slots: (0..slots)
                            .map(|index| Slot {
                                id: format!("slot-{index}"),
                                user_id: None,
                                target_uri: None,
                            })
                            .collect(),
                    },
                    spec: spec.clone(),
                    started_at: Instant::now(),
                })?;
                let slot_id = self.inner.registry.claim_slot(&container_id, user_id)?;
                self.persist_shared(&container_id);
                start_container = true;
                (container_id, slot_id)
            }
        };
        // A slot handed out from a container that already exists changes the
        // container, so it is written again.
        self.persist_shared(&container_id);

        let proxy = Proxy {
            id: proxy_id.clone(),
            spec_id: spec.id.clone(),
            user_id: user_id.to_string(),
            instance: instance.to_string(),
            status: ProxyStatus::New,
            containers: Vec::new(),
            shared: Some(SharedRef {
                container_id: container_id.clone(),
                slot: slot_id.clone(),
            }),
        };
        self.inner.registry.insert(Record {
            proxy,
            spec: spec.clone(),
            started_at: Instant::now(),
        })?;
        self.inner.heartbeats.touch(&proxy_id);
        self.emit(Event::StartRequested {
            proxy_id: proxy_id.clone(),
            spec_id: spec.id.clone(),
            user_id: user_id.to_string(),
            instance: instance.to_string(),
        });
        self.persist(&proxy_id);
        self.audit("start-requested", &proxy_id, &spec.id);

        if start_container {
            let engine = self.clone();
            tokio::spawn(async move {
                engine.run_start_shared(container_id).await;
            });
        } else if let Some(record) = self.inner.registry.get_shared(&container_id)
            && record.container.status == ProxyStatus::Up
        {
            self.mark_slot_up(&proxy_id, &record.container, &slot_id);
        }
        Ok(proxy_id)
    }

    /// Start containers that are started ahead of time, up to what each
    /// definition asks for. Returns how many were started.
    ///
    /// Only definitions that share a container between users are started
    /// ahead: a container per user has nobody to wait for it.
    pub fn pre_initialise(&self, specs: &[ProxySpec]) -> usize {
        let mut started = 0;
        for spec in specs {
            let slots = spec.slots.unwrap_or(1);
            let Some(wanted) = spec.pre_initialise.filter(|wanted| *wanted > 0) else {
                continue;
            };
            if slots < 2 {
                continue;
            }
            let have = self.inner.registry.count_shared(&spec.id);
            for _ in have..wanted {
                let container_id = self.next_id();
                let record = SharedRecord {
                    container: SharedContainer {
                        id: container_id.clone(),
                        spec_id: spec.id.clone(),
                        status: ProxyStatus::New,
                        containers: Vec::new(),
                        slots: (0..slots)
                            .map(|index| Slot {
                                id: format!("slot-{index}"),
                                user_id: None,
                                target_uri: None,
                            })
                            .collect(),
                    },
                    spec: spec.clone(),
                    started_at: Instant::now(),
                };
                if self.inner.registry.insert_shared(record).is_err() {
                    continue;
                }
                self.persist_shared(&container_id);
                let engine = self.clone();
                tokio::spawn(async move {
                    engine.run_start_shared(container_id).await;
                });
                started += 1;
            }
        }
        started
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
                self.persist(&proxy_id);
                self.audit("up", &proxy_id, &record.proxy.spec_id);
            }
            Err(error) => {
                self.emit(Event::Failed {
                    proxy_id: proxy_id.clone(),
                    spec_id: record.proxy.spec_id.clone(),
                    error: error.to_string(),
                });
                self.audit("failed", &proxy_id, &error.to_string());
                self.inner.failures.remember(&proxy_id, error.to_string());
                let _ = self.inner.backend.stop(&proxy_id).await;
                self.inner.registry.remove(&proxy_id);
                self.inner.heartbeats.forget(&proxy_id);
                self.forget(&proxy_id);
            }
        }
    }

    async fn start_containers(&self, record: &Record) -> Result<Vec<Container>> {
        let containers = self
            .inner
            .backend
            .start(StartRequest::private(
                &record.spec,
                &record.proxy.id,
                &record.proxy.user_id,
                &record.proxy.instance,
            ))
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

    /// Ask for a container of a definition that serves everybody: start what
    /// the definition wants and does not have, then hand one of them out.
    fn request_single(&self, spec: &ProxySpec) -> Result<String> {
        let _guard = self.lock_singles();
        self.fill_pool(spec);
        match self.pick(spec, None) {
            Some(id) => Ok(id),
            None => self.start_single(spec),
        }
    }

    /// Start the containers an always-on definition wants and does not have.
    /// Returns how many were started.
    fn fill_pool(&self, spec: &ProxySpec) -> usize {
        let wanted = spec.replicas.unwrap_or(1).max(1) as usize;
        let have = self
            .inner
            .registry
            .list()
            .into_iter()
            .filter(|record| {
                record.spec.id == spec.id && record.spec.single && record.proxy.status.is_alive()
            })
            .count();
        let mut started = 0;
        for _ in have..wanted {
            if self.start_single(spec).is_ok() {
                started += 1;
            }
        }
        started
    }

    fn lock_singles(&self) -> std::sync::MutexGuard<'_, ()> {
        self.inner
            .singles
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// The instance that serves the next request of this user for this app,
    /// when one is running: one of the always-on containers of the app, or one
    /// of the user's own instances.
    pub fn select(&self, spec_id: &str, user_id: &str) -> Option<String> {
        let spec = self
            .inner
            .registry
            .list()
            .into_iter()
            .find(|record| record.spec.id == spec_id)
            .map(|record| record.spec)?;
        self.pick(&spec, Some(user_id))
    }

    /// Choose one of the instances that may serve a request, the way the
    /// definition says. Only an instance that answers is handed out; while
    /// none does, one that is still starting is, so that a caller can wait
    /// for it.
    fn pick(&self, spec: &ProxySpec, user_id: Option<&str>) -> Option<String> {
        let candidates: Vec<Record> = self
            .inner
            .registry
            .list()
            .into_iter()
            .filter(|record| record.spec.id == spec.id && record.proxy.status.is_alive())
            .filter(|record| {
                record.spec.single || user_id.is_some_and(|user| record.proxy.user_id == user)
            })
            .collect();
        let answering: Vec<&Record> = candidates
            .iter()
            .filter(|record| record.proxy.status.is_routable())
            .collect();
        let pool: Vec<&Record> = if answering.is_empty() {
            candidates.iter().collect()
        } else {
            answering
        };
        if pool.is_empty() {
            return None;
        }
        let turn = self.inner.turns.fetch_add(1, Ordering::Relaxed);
        match spec.load_balancing {
            // The one that has been running longest, so that a user stays on
            // the instance they already have.
            LoadBalancing::Sticky => pool
                .iter()
                .min_by_key(|record| record.started_at)
                .map(|record| record.proxy.id.clone()),
            LoadBalancing::RoundRobin => {
                let mut sorted: Vec<&Record> = pool;
                sorted.sort_by(|left, right| left.proxy.id.cmp(&right.proxy.id));
                sorted
                    .get((turn % sorted.len() as u64) as usize)
                    .map(|record| record.proxy.id.clone())
            }
            LoadBalancing::LeastConnections => {
                let fewest = pool
                    .iter()
                    .map(|record| self.inner.connections.open(&record.proxy.id))
                    .min()
                    .unwrap_or(0);
                let mut quietest: Vec<&Record> = pool
                    .into_iter()
                    .filter(|record| self.inner.connections.open(&record.proxy.id) == fewest)
                    .collect();
                quietest.sort_by(|left, right| left.proxy.id.cmp(&right.proxy.id));
                quietest
                    .get((turn % quietest.len() as u64) as usize)
                    .map(|record| record.proxy.id.clone())
            }
        }
    }

    /// Start the one container of a definition that serves everybody. It
    /// belongs to nobody: every user who may use the application is sent to
    /// it.
    fn start_single(&self, spec: &ProxySpec) -> Result<String> {
        let id = self.next_id();
        let proxy = Proxy {
            id: id.clone(),
            spec_id: spec.id.clone(),
            user_id: NOBODY.to_string(),
            instance: "single".to_string(),
            status: ProxyStatus::New,
            containers: Vec::new(),
            shared: None,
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
            user_id: NOBODY.to_string(),
            instance: "single".to_string(),
        });
        self.persist(&id);
        self.audit("start-requested", &id, &spec.id);

        let started = id.clone();
        let engine = self.clone();
        tokio::spawn(async move {
            engine.run_start(id).await;
        });
        Ok(started)
    }

    /// Start the containers of the definitions that serve everybody, when
    /// they do not run yet. Returns how many were started.
    pub fn ensure_singles(&self, specs: &[ProxySpec]) -> usize {
        let mut started = 0;
        for spec in specs.iter().filter(|spec| spec.single) {
            let _guard = self.lock_singles();
            started += self.fill_pool(spec);
        }
        started
    }

    /// Whether the instance is the one container of a definition that serves
    /// everybody.
    pub fn is_single(&self, proxy_id: &str) -> bool {
        self.inner
            .registry
            .get(proxy_id)
            .is_some_and(|record| record.spec.single)
    }

    /// Start a shared container and wait until every slot answers.
    async fn start_shared_containers(
        &self,
        record: &SharedRecord,
        slots: u32,
    ) -> Result<Vec<Container>> {
        let container_id = record.container.id.as_str();
        let containers = self
            .inner
            .backend
            .start(StartRequest::shared(&record.spec, container_id, slots))
            .await?;
        if containers.len() != slots as usize {
            return Err(Error::Backend(format!(
                "the backend reported {} addresses for {slots} slots",
                containers.len()
            )));
        }
        let mut targets = Vec::new();
        for container in &containers {
            targets.push(container.target_uri.clone().ok_or_else(|| {
                Error::NotReady("the backend reported no address for a slot".to_string())
            })?);
        }
        let waits = targets.iter().map(|target| {
            wait_ready(
                &self.inner.probe,
                self.inner.backend.as_ref(),
                container_id,
                target,
                &self.inner.config.readiness,
            )
        });
        try_join_all(waits).await?;
        Ok(containers)
    }

    async fn run_start_shared(&self, shared_id: String) {
        let Some(record) = self.inner.registry.get_shared(&shared_id) else {
            return;
        };
        let slots = record.container.slots.len() as u32;
        match self.start_shared_containers(&record, slots).await {
            Ok(containers) => {
                let _ = self.inner.registry.update_shared(&shared_id, |record| {
                    for (slot, container) in
                        record.container.slots.iter_mut().zip(containers.iter())
                    {
                        slot.target_uri = container.target_uri.clone();
                    }
                    record.container.containers = containers;
                    record.container.status = ProxyStatus::Up;
                });
                self.persist_shared(&shared_id);
                self.emit(Event::SharedStarted {
                    container_id: shared_id.clone(),
                    spec_id: record.spec.id.clone(),
                    slots,
                });
                self.audit("shared-up", &shared_id, &record.spec.id);

                let container = self
                    .inner
                    .registry
                    .get_shared(&shared_id)
                    .map(|record| record.container);
                let Some(container) = container else { return };
                for proxy in self.inner.registry.list() {
                    if let Some(shared) = &proxy.proxy.shared
                        && shared.container_id == shared_id
                    {
                        self.mark_slot_up(&proxy.proxy.id, &container, &shared.slot);
                    }
                }
            }
            Err(error) => {
                let _ = self.inner.backend.stop(&shared_id).await;
                self.inner.registry.remove_shared(&shared_id);
                self.forget_shared(&shared_id);
                for proxy in self.inner.registry.list() {
                    if proxy
                        .proxy
                        .shared
                        .as_ref()
                        .is_some_and(|shared| shared.container_id == shared_id)
                    {
                        self.emit(Event::Failed {
                            proxy_id: proxy.proxy.id.clone(),
                            spec_id: proxy.proxy.spec_id.clone(),
                            error: error.to_string(),
                        });
                        self.audit("failed", &proxy.proxy.id, &error.to_string());
                        self.inner
                            .failures
                            .remember(&proxy.proxy.id, error.to_string());
                        self.inner.registry.remove(&proxy.proxy.id);
                        self.inner.heartbeats.forget(&proxy.proxy.id);
                        self.forget(&proxy.proxy.id);
                    }
                }
                self.emit(Event::SharedStopped {
                    container_id: shared_id.clone(),
                    spec_id: record.spec.id.clone(),
                    reason: error.to_string(),
                });
                self.audit("shared-failed", &shared_id, &error.to_string());
            }
        }
    }

    /// An instance that holds a slot in a container that is up becomes up too.
    fn mark_slot_up(&self, proxy_id: &str, container: &SharedContainer, slot_id: &str) {
        let index = container
            .slots
            .iter()
            .position(|slot| slot.id == slot_id)
            .and_then(|index| container.containers.get(index).cloned());
        let Some(slot_container) = index else { return };
        let Some(record) = self.inner.registry.get(proxy_id) else {
            return;
        };
        let _ = self.inner.registry.update(proxy_id, |record| {
            record.proxy.containers = vec![slot_container];
            record.proxy.status = ProxyStatus::Up;
        });
        self.inner.heartbeats.touch(proxy_id);
        self.persist(proxy_id);
        self.emit(Event::Up {
            proxy_id: proxy_id.to_string(),
            spec_id: record.proxy.spec_id.clone(),
            user_id: record.proxy.user_id.clone(),
        });
        self.audit("up", proxy_id, &record.proxy.spec_id);
    }

    /// Take up again what a previous run of this server left behind.
    ///
    /// Every instance in the store is checked against the backend: one whose
    /// container still answers is adopted, one whose container is gone is
    /// forgotten, and one whose definition is not in `specs` any more is
    /// reported and left alone, so that an operator can see it.
    pub async fn recover(&self, specs: &[ProxySpec]) -> Recovery {
        let mut report = Recovery::default();

        for mut container in self.inner.store.load_shared().unwrap_or_default() {
            let alive = self
                .inner
                .backend
                .healthy(&container.id)
                .await
                .unwrap_or(false);
            if !alive {
                let _ = self.inner.store.remove_shared(&container.id);
                report.gone.push(container.id);
                continue;
            }
            let Some(spec) = specs.iter().find(|spec| spec.id == container.spec_id) else {
                report.unknown.push(container.id);
                continue;
            };
            container.status = ProxyStatus::Up;
            let id = container.id.clone();
            if self
                .inner
                .registry
                .insert_shared(SharedRecord {
                    container,
                    spec: spec.clone(),
                    started_at: Instant::now(),
                })
                .is_ok()
            {
                report.adopted_shared.push(id);
            }
        }

        for mut proxy in self.inner.store.load().unwrap_or_default() {
            let Some(spec) = specs.iter().find(|spec| spec.id == proxy.spec_id) else {
                report.unknown.push(proxy.id);
                continue;
            };
            // An instance in a shared container lives as long as that
            // container does.
            let health_id = proxy
                .shared
                .as_ref()
                .map(|shared| shared.container_id.clone())
                .unwrap_or_else(|| proxy.id.clone());
            let alive = self
                .inner
                .backend
                .healthy(&health_id)
                .await
                .unwrap_or(false);
            if !alive {
                let _ = self.inner.store.remove(&proxy.id);
                report.gone.push(proxy.id);
                continue;
            }
            if let Some(shared) = &proxy.shared {
                let Some(record) = self.inner.registry.get_shared(&shared.container_id) else {
                    let _ = self.inner.store.remove(&proxy.id);
                    report.gone.push(proxy.id);
                    continue;
                };
                let slot = record
                    .container
                    .slots
                    .iter()
                    .position(|slot| slot.id == shared.slot)
                    .and_then(|index| record.container.containers.get(index).cloned());
                if let Some(slot) = slot {
                    proxy.containers = vec![slot];
                }
            }
            proxy.status = ProxyStatus::Up;
            let id = proxy.id.clone();
            if self
                .inner
                .registry
                .insert(Record {
                    proxy,
                    spec: spec.clone(),
                    started_at: Instant::now(),
                })
                .is_ok()
            {
                self.inner.heartbeats.touch(&id);
                report.adopted.push(id);
            }
        }
        report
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

    /// The shared containers that exist right now.
    pub fn shared(&self) -> Vec<SharedContainer> {
        self.inner
            .registry
            .list_shared()
            .into_iter()
            .map(|record| record.container)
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
                None => {
                    return Err(match self.inner.failures.take(proxy_id) {
                        Some(reason) => {
                            Error::Backend(format!("{proxy_id} could not start: {reason}"))
                        }
                        None => Error::UnknownProxy(proxy_id.to_string()),
                    });
                }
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
        if let Some(shared) = record.proxy.shared.clone() {
            return self.release_slot(proxy_id, &record, &shared, reason).await;
        }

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
        self.inner.connections.forget(proxy_id);
        self.forget(proxy_id);
        self.emit(Event::Stopped {
            proxy_id: proxy_id.to_string(),
            spec_id: record.proxy.spec_id.clone(),
            user_id: record.proxy.user_id.clone(),
            reason: reason.to_string(),
        });
        self.audit("stopped", proxy_id, reason);
        result
    }

    /// Give a slot back. The container stays while somebody else holds a slot,
    /// and while pre-initialisation wants it kept warm.
    async fn release_slot(
        &self,
        proxy_id: &str,
        record: &Record,
        shared: &SharedRef,
        reason: &str,
    ) -> Result<()> {
        self.emit(Event::StopRequested {
            proxy_id: proxy_id.to_string(),
            reason: reason.to_string(),
        });
        let _ = self.inner.registry.update(proxy_id, |record| {
            record.proxy.status = ProxyStatus::Stopping;
        });
        self.inner.registry.remove(proxy_id);
        self.inner.heartbeats.forget(proxy_id);
        self.emit(Event::Stopped {
            proxy_id: proxy_id.to_string(),
            spec_id: record.proxy.spec_id.clone(),
            user_id: record.proxy.user_id.clone(),
            reason: reason.to_string(),
        });
        self.audit("stopped", proxy_id, reason);
        self.forget(proxy_id);

        let _ = self
            .inner
            .registry
            .free_slot(&shared.container_id, &shared.slot);
        self.persist_shared(&shared.container_id);
        let Some(container) = self.inner.registry.get_shared(&shared.container_id) else {
            return Ok(());
        };
        if container.container.claimed_slots().next().is_some() {
            return Ok(());
        }
        let wanted = container.spec.pre_initialise.unwrap_or(0);
        let others = self
            .inner
            .registry
            .count_shared(&container.spec.id)
            .saturating_sub(1);
        if others < wanted {
            return Ok(());
        }
        self.stop_shared(&shared.container_id, reason).await
    }

    /// Stop a shared container, whoever holds its slots.
    async fn stop_shared(&self, shared_id: &str, reason: &str) -> Result<()> {
        let Some(record) = self.inner.registry.get_shared(shared_id) else {
            return Ok(());
        };
        let _ = self.inner.registry.update_shared(shared_id, |record| {
            record.container.status = ProxyStatus::Stopping;
        });
        let result = self.inner.backend.stop(shared_id).await;
        self.inner.registry.remove_shared(shared_id);
        self.inner.connections.forget(shared_id);
        self.forget_shared(shared_id);
        self.emit(Event::SharedStopped {
            container_id: shared_id.to_string(),
            spec_id: record.spec.id.clone(),
            reason: reason.to_string(),
        });
        self.audit("shared-stopped", shared_id, reason);
        result
    }

    /// Look for instances whose container is gone although the engine still
    /// holds them, and release them. Returns how many were found.
    ///
    /// Only a backend that answers "gone" counts as a crash. A runtime that
    /// cannot be reached is left alone, so that a short outage does not stop
    /// every application. An instance that is not up, or that is paused, is
    /// not asked about at all.
    pub async fn release_crashed(&self) -> usize {
        let mut crashed = 0;
        for record in self.inner.registry.list() {
            if record.proxy.status != ProxyStatus::Up || record.proxy.shared.is_some() {
                continue;
            }
            if !matches!(
                self.inner.backend.healthy(&record.proxy.id).await,
                Ok(false)
            ) {
                continue;
            }
            self.report_crash(&record.proxy.id, &record.proxy.spec_id);
            let _ = self.stop(&record.proxy.id, "crashed").await;
            if record.spec.single {
                // The containers that serve everybody come back by themselves,
                // so that the application is there again.
                let _guard = self.lock_singles();
                self.fill_pool(&record.spec);
            }
            crashed += 1;
        }
        for record in self.inner.registry.list_shared() {
            if record.container.status != ProxyStatus::Up {
                continue;
            }
            if !matches!(
                self.inner.backend.healthy(&record.container.id).await,
                Ok(false)
            ) {
                continue;
            }
            self.emit(Event::SharedCrashed {
                container_id: record.container.id.clone(),
                spec_id: record.spec.id.clone(),
            });
            self.audit("shared-crashed", &record.container.id, &record.spec.id);
            for proxy in self.inner.registry.list() {
                if proxy
                    .proxy
                    .shared
                    .as_ref()
                    .is_some_and(|shared| shared.container_id == record.container.id)
                {
                    self.report_crash(&proxy.proxy.id, &proxy.proxy.spec_id);
                    let _ = self.stop(&proxy.proxy.id, "crashed").await;
                }
            }
            let _ = self.stop_shared(&record.container.id, "crashed").await;
            crashed += 1;
        }
        crashed
    }

    fn report_crash(&self, proxy_id: &str, spec_id: &str) {
        self.emit(Event::Crashed {
            proxy_id: proxy_id.to_string(),
            spec_id: spec_id.to_string(),
        });
        self.audit("crashed", proxy_id, spec_id);
        self.inner
            .failures
            .remember(proxy_id, "the container is gone".to_string());
    }

    /// Stop a container that a previous run left behind and whose definition
    /// is not in the configuration any more.
    ///
    /// Recovery leaves such a container alone and reports it, because the
    /// engine no longer knows what it is; this is how it is removed. The
    /// record is kept when the runtime refuses, so that the attempt can be
    /// made again.
    pub async fn stop_unknown(&self, id: &str) -> Result<()> {
        if self.inner.registry.contains(id) || self.inner.registry.get_shared(id).is_some() {
            return Err(Error::NotOrphan(id.to_string()));
        }
        let proxies = self.inner.store.load().unwrap_or_default();
        let containers = self.inner.store.load_shared().unwrap_or_default();
        let shared = containers.iter().find(|container| container.id == id);
        let proxy = proxies.iter().find(|proxy| proxy.id == id);
        let Some(spec_id) = shared
            .map(|container| container.spec_id.clone())
            .or_else(|| proxy.map(|proxy| proxy.spec_id.clone()))
        else {
            return Err(Error::UnknownProxy(id.to_string()));
        };
        self.inner.backend.stop(id).await?;
        if shared.is_some() {
            // The instances that lived in it are gone with it.
            for proxy in proxies.iter().filter(|proxy| {
                proxy
                    .shared
                    .as_ref()
                    .is_some_and(|reference| reference.container_id == id)
            }) {
                self.forget(&proxy.id);
            }
            self.forget_shared(id);
        } else {
            self.forget(id);
        }
        self.emit(Event::UnknownStopped {
            id: id.to_string(),
            spec_id,
        });
        self.audit("unknown-stopped", id, "stopped on request");
        Ok(())
    }

    pub async fn pause(&self, proxy_id: &str) -> Result<()> {
        if !self.inner.backend.capabilities().pause {
            return Err(Error::Unsupported("pause"));
        }
        if let Some(record) = self.inner.registry.get(proxy_id)
            && record.proxy.shared.is_some()
        {
            // Freezing the container would freeze everybody in it.
            return Err(Error::Unsupported(
                "pause of an instance in a shared container",
            ));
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
        if let Some(record) = self.inner.registry.get(proxy_id)
            && record.proxy.shared.is_some()
        {
            return Err(Error::Unsupported(
                "resume of an instance in a shared container",
            ));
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
            if self.is_single(&id) {
                // The one container that serves everybody stays.
                continue;
            }
            if self.release(&id, "idle").await.is_ok() {
                released += 1;
            }
        }
        released
    }

    /// Release every instance that has lived longer than its definition
    /// allows, however busy it is. A shared container that has lived too long
    /// is stopped with whoever holds its slots.
    pub async fn enforce_max_lifetime(&self) -> usize {
        let mut released = 0;
        for record in self.inner.registry.list() {
            if record.spec.single {
                continue;
            }
            let Some(lifetime) = record.spec.max_lifetime else {
                continue;
            };
            if record.started_at.elapsed() > lifetime
                && self.release(&record.proxy.id, "max-lifetime").await.is_ok()
            {
                released += 1;
            }
        }
        for record in self.inner.registry.list_shared() {
            let Some(lifetime) = record.spec.max_lifetime else {
                continue;
            };
            if record.started_at.elapsed() <= lifetime {
                continue;
            }
            for proxy in self.inner.registry.list() {
                if proxy
                    .proxy
                    .shared
                    .as_ref()
                    .is_some_and(|shared| shared.container_id == record.container.id)
                {
                    let _ = self.stop(&proxy.proxy.id, "max-lifetime").await;
                }
            }
            if self
                .stop_shared(&record.container.id, "max-lifetime")
                .await
                .is_ok()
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
                        engine.release_crashed().await;
                        engine.release_idle().await;
                    }
                    _ = lifetime.tick() => {
                        engine.enforce_max_lifetime().await;
                    }
                }
            }
        })
    }

    /// Stop every instance and every shared container, when the configuration
    /// says so. Returns how many were stopped.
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
        for record in self.inner.registry.list_shared() {
            if self
                .stop_shared(&record.container.id, "shutdown")
                .await
                .is_ok()
            {
                stopped += 1;
            }
        }
        stopped
    }

    fn emit(&self, event: Event) {
        self.inner.events.emit(event);
    }

    /// Write one instance to the store. A store that fails is an event, not a
    /// reason to stop serving.
    fn persist(&self, proxy_id: &str) {
        let Some(record) = self.inner.registry.get(proxy_id) else {
            return;
        };
        if let Err(error) = self.inner.store.save(&record.proxy) {
            self.emit(Event::StoreFailed {
                what: format!("instance {proxy_id}"),
                error: error.to_string(),
            });
        }
    }

    fn forget(&self, proxy_id: &str) {
        if let Err(error) = self.inner.store.remove(proxy_id) {
            self.emit(Event::StoreFailed {
                what: format!("instance {proxy_id}"),
                error: error.to_string(),
            });
        }
    }

    fn persist_shared(&self, container_id: &str) {
        let Some(record) = self.inner.registry.get_shared(container_id) else {
            return;
        };
        if let Err(error) = self.inner.store.save_shared(&record.container) {
            self.emit(Event::StoreFailed {
                what: format!("container {container_id}"),
                error: error.to_string(),
            });
        }
    }

    fn forget_shared(&self, container_id: &str) {
        if let Err(error) = self.inner.store.remove_shared(container_id) {
            self.emit(Event::StoreFailed {
                what: format!("container {container_id}"),
                error: error.to_string(),
            });
        }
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
