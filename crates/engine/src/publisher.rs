//! The publisher: the only code that sends values to the hub.
//!
//! - Raw values: the cache notifies it over a channel; it sends when the
//!   value differs from its "last sent" map (repeats are merged per topic).
//! - Built values: on a timer, fill each formula from the cache and send only
//!   if the result changed; skip if any input is missing.
//! - Owns the single-publisher lease. While not publisher it keeps listening
//!   (so failover is instant) but sends nothing. On becoming publisher (first
//!   time, after a takeover, or after a hub reconnect) it clears "last sent"
//!   and resends everything, so the hub catches up without replaying stale
//!   queued messages.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio::sync::{mpsc, watch};

use crate::cache::ValueCache;
use crate::hub::{HubHandle, HubState};
use crate::lease::{Lease, LeaseAction, LeaseValue, LEASE_TOPIC};
use crate::rules::Rules;
use crate::types::{now_ms, Topic};

#[derive(Debug, Clone, Serialize)]
pub struct SentValue {
    pub topic: Topic,
    pub value: f64,
    pub at: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct PublisherStatus {
    pub me: String,
    pub is_publisher: bool,
    pub owner: Option<String>,
    pub epoch: u64,
    pub sent: u64,
    /// Recipes skipped on the last cycle because an input was missing or the result wasn't finite.
    pub skipped: Vec<Topic>,
    pub last_sent: Vec<SentValue>,
}

#[derive(Debug)]
pub enum PublisherCmd {
    BecomePublisher,
}

pub struct Publisher {
    cache: ValueCache,
    hub: HubHandle,
    lease: Lease,
    interval: Duration,
    last_sent: HashMap<Topic, SentValue>,
    status: Arc<Mutex<PublisherStatus>>,
    was_publisher: bool,
    sent: u64,
    skipped: Vec<Topic>,
}

impl Publisher {
    pub fn new(
        me: String,
        cache: ValueCache,
        hub: HubHandle,
        interval: Duration,
        heartbeat: Duration,
        timeout: Duration,
    ) -> (Self, Arc<Mutex<PublisherStatus>>) {
        let status = Arc::new(Mutex::new(PublisherStatus { me: me.clone(), ..Default::default() }));
        let p = Self {
            cache,
            hub,
            lease: Lease::new(me, heartbeat, timeout),
            interval,
            last_sent: HashMap::new(),
            status: status.clone(),
            was_publisher: false,
            sent: 0,
            skipped: Vec::new(),
        };
        (p, status)
    }

    fn send_if_changed(&mut self, topic: &Topic, value: f64) {
        if self.last_sent.get(topic).is_some_and(|s| s.value == value) {
            return;
        }
        if self.hub.publish(topic.clone(), value.into(), false).is_ok() {
            self.sent += 1;
            self.last_sent.insert(topic.clone(), SentValue { topic: topic.clone(), value, at: now_ms() });
        }
    }

    fn publish_raw(&mut self, rules: &Rules, topic: &Topic) {
        if !rules.is_mapping_topic(topic) {
            return; // e.g. a Remote value from another instance
        }
        if let Some(e) = self.cache.get(topic) {
            self.send_if_changed(topic, e.value);
        }
    }

    fn publish_built(&mut self, rules: &Rules) {
        self.skipped.clear();
        for r in &rules.recipes {
            let cache = &self.cache;
            match r.formula.eval(&|t: &Topic| cache.get(t).map(|e| e.value)) {
                Some(v) => self.send_if_changed(&r.topic, v),
                None => self.skipped.push(r.topic.clone()),
            }
        }
    }

    fn publish_all(&mut self, rules: &Rules) {
        let topics: Vec<Topic> = rules.mappings.iter().map(|m| m.topic.clone()).collect();
        for t in &topics {
            self.publish_raw(rules, t);
        }
        self.publish_built(rules);
    }

    fn send_lease(&mut self, action: LeaseAction) {
        let LeaseAction::Send { epoch } = action;
        let value = LeaseValue { owner: self.lease.me().to_string(), epoch, ts: now_ms() };
        let json = serde_json::to_value(&value).expect("lease serializes");
        let _ = self.hub.publish(Topic::from(LEASE_TOPIC), json, true);
    }

    /// Detect publisher transitions and resync on gaining the role.
    fn check_role(&mut self, rules: &Rules) {
        let now = Instant::now();
        let is = self.lease.is_publisher(now);
        if is && !self.was_publisher {
            tracing::info!(me = %self.lease.me(), epoch = self.lease.epoch(), "became publisher; resending everything");
            self.last_sent.clear();
            self.publish_all(rules);
        } else if !is && self.was_publisher {
            tracing::info!(me = %self.lease.me(), owner = ?self.lease.owner(), "no longer publisher");
        }
        self.was_publisher = is;
        let mut st = self.status.lock().unwrap_or_else(|e| e.into_inner());
        st.is_publisher = is;
        st.owner = self.lease.owner().map(String::from);
        st.epoch = self.lease.epoch();
        st.sent = self.sent;
        st.skipped = self.skipped.clone();
        let mut ls: Vec<_> = self.last_sent.values().cloned().collect();
        ls.sort_by(|a, b| a.topic.cmp(&b.topic));
        st.last_sent = ls;
    }

    pub async fn run(
        mut self,
        mut changed: mpsc::UnboundedReceiver<Topic>,
        mut rules_rx: watch::Receiver<Arc<Rules>>,
        mut lease_rx: mpsc::UnboundedReceiver<LeaseValue>,
        mut cmd_rx: mpsc::UnboundedReceiver<PublisherCmd>,
    ) {
        let mut hub_state = self.hub.state();
        self.hub.subscribe(Topic::from(LEASE_TOPIC));
        if hub_state.borrow_and_update().is_connected() {
            self.lease.on_connect(Instant::now());
        }
        let mut rules = rules_rx.borrow_and_update().clone();
        let mut cycle = tokio::time::interval(self.interval);
        let mut lease_tick = tokio::time::interval(Duration::from_millis(100));
        loop {
            tokio::select! {
                Some(topic) = changed.recv() => {
                    if self.lease.is_publisher(Instant::now()) {
                        self.publish_raw(&rules, &topic);
                    }
                }
                _ = cycle.tick() => {
                    if self.lease.is_publisher(Instant::now()) {
                        self.publish_built(&rules);
                    }
                }
                _ = lease_tick.tick() => {
                    if let Some(a) = self.lease.poll(Instant::now()) { self.send_lease(a) }
                }
                Some(v) = lease_rx.recv() => self.lease.on_message(&v, Instant::now()),
                Some(cmd) = cmd_rx.recv() => match cmd {
                    PublisherCmd::BecomePublisher => {
                        if let Some(a) = self.lease.force(Instant::now()) { self.send_lease(a) }
                    }
                },
                r = hub_state.changed() => {
                    if r.is_err() { return }
                    let s = hub_state.borrow_and_update().clone();
                    match s {
                        HubState::Connected { .. } => self.lease.on_connect(Instant::now()),
                        _ => self.lease.on_disconnect(),
                    }
                }
                r = rules_rx.changed() => {
                    if r.is_err() { return }
                    rules = rules_rx.borrow_and_update().clone();
                    // Forget topics that left the rulebook.
                    self.last_sent.retain(|t, _| rules.is_mapping_topic(t) || rules.recipes.iter().any(|r| &r.topic == t));
                }
            }
            self.check_role(&rules);
        }
    }
}
