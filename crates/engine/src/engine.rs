//! Wires every component together and exposes one handle to the CLI and
//! the Tauri app.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::cache::ValueCache;
use crate::coalesce;
use crate::commands::{Command, CommandLog, Envelope, CMD_TOPIC};
use crate::hub::{self, HubHandle, HubState, SystemMsg};
use crate::lease::{LeaseValue, LEASE_TOPIC};
use crate::loader::{RulesSource, RulesStatus};
use crate::lookup::{HttpBackend, LookupClient, LookupRow, TerminalBackend};
use crate::manager::{Manager, ManagerView, Row};
use crate::market::{self, FeedState, MarketHandle};
use crate::publisher::{Publisher, PublisherCmd, PublisherStatus, SentValue};
use crate::settings::{LookupBackendKind, Settings};
use crate::types::{now_ms, Source, Topic};

pub type FeedOptionsFn = Arc<dyn Fn(u32) -> feed::Options + Send + Sync>;

pub struct EngineConfig {
    pub settings: Settings,
    /// Where to save settings when they change at runtime (None: don't save).
    pub settings_path: Option<PathBuf>,
    /// This instance's name on the hub (lease owner, command target).
    pub instance_id: String,
    /// Feed options per (re)start attempt. Defaults to `settings.data_path`
    /// with 1 to 3 s ticks.
    pub feed: Option<FeedOptionsFn>,
    /// How often to poll the rulebook file.
    pub rulebook_poll: Duration,
}

impl EngineConfig {
    pub fn new(settings: Settings, instance_id: impl Into<String>) -> Self {
        Self { settings, settings_path: None, instance_id: instance_id.into(), feed: None, rulebook_poll: Duration::from_millis(500) }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct TopicRow {
    pub topic: Topic,
    pub value: f64,
    pub timestamp: i64,
    pub age_ms: i64,
    pub source: Source,
    pub stale: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct Snapshot {
    pub me: String,
    pub topics: Vec<TopicRow>,
    /// Built values are not cached; the UI shows what the publisher last sent.
    pub built: Vec<SentValue>,
    pub feed: FeedState,
    pub feed_stalled: bool,
    pub hub: HubState,
    pub publisher: PublisherStatus,
    pub rules: RulesStatus,
    pub subscriptions: Vec<Row>,
    pub lookups: Vec<LookupRow>,
    pub lookup_backend: LookupBackendKind,
    pub commands: Vec<CommandLog>,
    pub late_ticks: u64,
}

pub struct Engine {
    me: String,
    settings: Arc<Mutex<Settings>>,
    settings_path: Option<PathBuf>,
    cache: ValueCache,
    rules: RulesSource,
    market: MarketHandle,
    manager: ManagerView,
    lookup: LookupClient,
    hub: HubHandle,
    publisher: Arc<Mutex<PublisherStatus>>,
    pub_cmd: mpsc::UnboundedSender<PublisherCmd>,
    resubscribe: mpsc::UnboundedSender<()>,
    commands: Arc<Mutex<VecDeque<CommandLog>>>,
    tasks: Vec<JoinHandle<()>>,
}

fn default_feed(settings: &Settings) -> Result<FeedOptionsFn, String> {
    let instruments = feed::load_instruments(&settings.data_path).map_err(|e| e.to_string())?;
    Ok(Arc::new(move |_| feed::Options { instruments: instruments.clone(), ..feed::Options::default() }))
}

impl Engine {
    /// Start everything. Must be called inside a Tokio runtime.
    pub fn start(cfg: EngineConfig) -> Result<Engine, String> {
        let settings = cfg.settings.clone();
        let me = cfg.instance_id.clone();
        let feed_opts = match cfg.feed {
            Some(f) => f,
            None => default_feed(&settings)?,
        };

        let (cache, changed_rx) = ValueCache::new();

        // Rules: initial load (a missing or bad workbook means empty rules plus an error), then watch.
        let rules = RulesSource::new(PathBuf::from(&settings.workbook_path));
        let _ = rules.reload();

        // Market thread -> coalescing channel -> manager.
        let (tick_tx, tick_rx) = coalesce::channel();
        let (mevt_tx, mevt_rx) = mpsc::unbounded_channel();
        let market = market::spawn(move |attempt| feed_opts(attempt), tick_tx, mevt_tx);
        let (manager, manager_view) = Manager::new(market.clone(), cache.clone());
        let (resub_tx, resub_rx) = mpsc::unbounded_channel();

        // Lookups.
        let lookup = LookupClient::new(
            Arc::new(TerminalBackend::new(market.clone())),
            Arc::new(HttpBackend::new(settings.http_url.clone())),
            settings.lookup_backend,
            cache.clone(),
            Duration::from_secs(settings.lookup_ttl_secs),
        );

        // Hub client and system-topic routing.
        let (sys_tx, sys_rx) = mpsc::unbounded_channel();
        let hub = hub::spawn(settings.hub_url.clone(), cache.clone(), sys_tx);
        hub.subscribe(Topic::from(CMD_TOPIC));

        // Publisher.
        let (publisher, pub_status) = Publisher::new(
            me.clone(),
            cache.clone(),
            hub.clone(),
            Duration::from_secs(settings.publish_interval_secs.max(1)),
            Duration::from_millis(settings.lease_heartbeat_ms),
            Duration::from_millis(settings.lease_timeout_ms),
        );
        let (pub_cmd_tx, pub_cmd_rx) = mpsc::unbounded_channel();
        let (lease_tx, lease_rx) = mpsc::unbounded_channel();

        let mut engine = Engine {
            me,
            settings: Arc::new(Mutex::new(settings)),
            settings_path: cfg.settings_path,
            cache,
            rules: rules.clone(),
            market,
            manager: manager_view,
            lookup: lookup.clone(),
            hub,
            publisher: pub_status,
            pub_cmd: pub_cmd_tx,
            resubscribe: resub_tx,
            commands: Arc::new(Mutex::new(VecDeque::new())),
            tasks: Vec::new(),
        };

        engine.tasks.push(tokio::spawn(manager.run(tick_rx, rules.subscribe(), mevt_rx, resub_rx)));
        engine.tasks.push(tokio::spawn(lookup.run(rules.subscribe())));
        engine.tasks.push(tokio::spawn(rules.clone().watch_file(cfg.rulebook_poll)));
        engine.tasks.push(tokio::spawn(publisher.run(changed_rx, rules.subscribe(), lease_rx, pub_cmd_rx)));
        engine.tasks.push(tokio::spawn(engine.route_system(sys_rx, lease_tx)));
        Ok(engine)
    }

    /// Split system messages: lease to the publisher, commands to the handler.
    fn route_system(
        &self,
        mut rx: mpsc::UnboundedReceiver<SystemMsg>,
        lease_tx: mpsc::UnboundedSender<LeaseValue>,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let ctx = CommandCtx {
            me: self.me.clone(),
            rules: self.rules.clone(),
            lookup: self.lookup.clone(),
            pub_cmd: self.pub_cmd.clone(),
            resubscribe: self.resubscribe.clone(),
            log: self.commands.clone(),
            settings: self.settings.clone(),
            settings_path: self.settings_path.clone(),
        };
        async move {
            while let Some(msg) = rx.recv().await {
                match msg.topic.as_str() {
                    LEASE_TOPIC => match serde_json::from_value::<LeaseValue>(msg.value) {
                        Ok(v) => {
                            let _ = lease_tx.send(v);
                        }
                        Err(e) => tracing::warn!(%e, "bad lease value"),
                    },
                    CMD_TOPIC => match serde_json::from_value::<Envelope>(msg.value) {
                        Ok(env) if env.is_for(&ctx.me) => ctx.run(env),
                        Ok(_) => {}
                        Err(e) => tracing::warn!(%e, "bad command"),
                    },
                    other => tracing::debug!(topic = other, "unhandled system topic"),
                }
            }
        }
    }

    pub fn me(&self) -> &str {
        &self.me
    }

    pub fn snapshot(&self) -> Snapshot {
        let now = now_ms();
        let stale_ms = self.settings.lock().unwrap_or_else(|e| e.into_inner()).stale_after_secs as i64 * 1000;
        let topics: Vec<TopicRow> = self
            .cache
            .snapshot()
            .into_iter()
            .map(|(topic, e)| {
                let age_ms = now - e.timestamp;
                // Snapshots are reference data and don't go stale on the stream clock.
                let stale = e.source != Source::Snapshot && age_ms > stale_ms;
                TopicRow { topic, value: e.value, timestamp: e.timestamp, age_ms, source: e.source, stale }
            })
            .collect();
        let feed = self.market.state().borrow().clone();
        let live: Vec<_> = topics.iter().filter(|t| t.source == Source::Live).collect();
        let feed_stalled = matches!(feed, FeedState::Up { .. }) && !live.is_empty() && live.iter().all(|t| t.stale);
        let publisher = self.publisher.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let rules = self.rules.current();
        let built = publisher
            .last_sent
            .iter()
            .filter(|s| rules.recipes.iter().any(|r| r.topic == s.topic))
            .cloned()
            .collect();
        Snapshot {
            me: self.me.clone(),
            topics,
            built,
            feed,
            feed_stalled,
            hub: self.hub.state().borrow().clone(),
            publisher,
            rules: self.rules.status(),
            subscriptions: self.manager.rows(),
            lookups: self.lookup.rows(),
            lookup_backend: self.lookup.backend(),
            commands: self.commands.lock().unwrap_or_else(|e| e.into_inner()).iter().cloned().collect(),
            late_ticks: self.manager.late_ticks(),
        }
    }

    /// Bumps whenever a cached value changes.
    pub fn changed(&self) -> watch::Receiver<u64> {
        self.cache.subscribe_version()
    }

    pub fn become_publisher(&self) {
        let _ = self.pub_cmd.send(PublisherCmd::BecomePublisher);
    }

    pub fn reload_rules(&self) -> Result<(), Vec<String>> {
        self.rules.reload()
    }

    pub fn set_lookup_backend(&self, kind: LookupBackendKind) {
        self.command_ctx_set_backend(kind);
    }

    fn command_ctx_set_backend(&self, kind: LookupBackendKind) {
        self.lookup.set_backend(kind);
        save_backend(&self.settings, self.settings_path.as_ref(), kind);
    }

    /// Send a remote command to another instance (or "*" for all).
    pub fn send_command(&self, target: &str, command: Command) -> Result<(), String> {
        let env = Envelope { target: target.to_string(), from: self.me.clone(), command };
        let v = serde_json::to_value(&env).map_err(|e| e.to_string())?;
        self.hub.publish(Topic::from(CMD_TOPIC), v, false).map_err(|_| "hub not connected".to_string())
    }

    /// Follow a topic published by someone else; it lands in the cache as `Remote`.
    pub fn watch_topic(&self, topic: Topic) {
        self.hub.subscribe(topic);
    }

    pub fn shutdown(&self) {
        for t in &self.tasks {
            t.abort();
        }
        self.hub.shutdown();
        self.market.shutdown();
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
        self.hub.shutdown();
    }
}

fn save_backend(settings: &Mutex<Settings>, path: Option<&PathBuf>, kind: LookupBackendKind) {
    let mut s = settings.lock().unwrap_or_else(|e| e.into_inner());
    s.lookup_backend = kind;
    if let Some(p) = path {
        if let Err(e) = s.save(p) {
            tracing::warn!(%e, "could not save settings");
        }
    }
}

struct CommandCtx {
    me: String,
    rules: RulesSource,
    lookup: LookupClient,
    pub_cmd: mpsc::UnboundedSender<PublisherCmd>,
    resubscribe: mpsc::UnboundedSender<()>,
    log: Arc<Mutex<VecDeque<CommandLog>>>,
    settings: Arc<Mutex<Settings>>,
    settings_path: Option<PathBuf>,
}

impl CommandCtx {
    fn run(&self, env: Envelope) {
        let result = match &env.command {
            Command::ReloadRules => match self.rules.reload() {
                Ok(()) => "ok".to_string(),
                Err(e) => format!("rejected: {}", e.join("; ")),
            },
            Command::SetLookupBackend { backend } => {
                self.lookup.set_backend(*backend);
                save_backend(&self.settings, self.settings_path.as_ref(), *backend);
                "ok".to_string()
            }
            Command::BecomePublisher => {
                let _ = self.pub_cmd.send(PublisherCmd::BecomePublisher);
                "claiming".to_string()
            }
            Command::Resubscribe => {
                let _ = self.resubscribe.send(());
                "ok".to_string()
            }
        };
        tracing::info!(me = %self.me, from = %env.from, command = ?env.command, %result, "remote command");
        let mut log = self.log.lock().unwrap_or_else(|e| e.into_inner());
        log.push_front(CommandLog { at: now_ms(), from: env.from, command: env.command, result });
        log.truncate(20);
    }
}
