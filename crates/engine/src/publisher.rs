//! The publisher: the only code that sends values to the hub.
//!
//! The cache notifies it over a channel whenever a value changes; it sends
//! the value if it differs from what it last sent for that topic. Only topics
//! from the rulebook are published (values other instances published, which
//! the hub client also writes into the cache, are not echoed back).
//!
//! Publishes are dropped while the hub is down. On every (re)connect it
//! clears its "last sent" map and resends everything, so the hub catches up
//! with current values instead of a replay of stale queued ones.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde::Serialize;
use tokio::sync::{mpsc, watch};

use crate::cache::ValueCache;
use crate::hub::HubHandle;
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
    pub sent: u64,
    pub last_sent: Vec<SentValue>,
}

pub struct Publisher {
    cache: ValueCache,
    hub: HubHandle,
    last_sent: HashMap<Topic, SentValue>,
    status: Arc<Mutex<PublisherStatus>>,
    sent: u64,
}

impl Publisher {
    pub fn new(cache: ValueCache, hub: HubHandle) -> (Self, Arc<Mutex<PublisherStatus>>) {
        let status = Arc::new(Mutex::new(PublisherStatus::default()));
        let p = Self { cache, hub, last_sent: HashMap::new(), status: status.clone(), sent: 0 };
        (p, status)
    }

    fn publish(&mut self, rules: &Rules, topic: &Topic) {
        if !rules.is_mapping_topic(topic) {
            return;
        }
        let Some(e) = self.cache.get(topic) else { return };
        if self.last_sent.get(topic).is_some_and(|s| s.value == e.value) {
            return;
        }
        if self.hub.publish(topic.clone(), e.value.into()).is_ok() {
            self.sent += 1;
            self.last_sent.insert(topic.clone(), SentValue { topic: topic.clone(), value: e.value, at: now_ms() });
        }
    }

    fn publish_all(&mut self, rules: &Rules) {
        self.last_sent.clear();
        for m in &rules.mappings {
            self.publish(rules, &m.topic);
        }
    }

    fn update_status(&self) {
        let mut st = self.status.lock().unwrap_or_else(|e| e.into_inner());
        st.sent = self.sent;
        let mut ls: Vec<_> = self.last_sent.values().cloned().collect();
        ls.sort_by(|a, b| a.topic.cmp(&b.topic));
        st.last_sent = ls;
    }

    pub async fn run(mut self, mut changed: mpsc::UnboundedReceiver<Topic>, mut rules_rx: watch::Receiver<Arc<Rules>>) {
        let mut hub_state = self.hub.state();
        let mut rules = rules_rx.borrow_and_update().clone();
        if hub_state.borrow_and_update().is_connected() {
            self.publish_all(&rules);
        }
        loop {
            tokio::select! {
                Some(topic) = changed.recv() => self.publish(&rules, &topic),
                r = hub_state.changed() => {
                    if r.is_err() { return }
                    if hub_state.borrow_and_update().is_connected() {
                        tracing::info!("hub connected; resending everything");
                        self.publish_all(&rules);
                    }
                }
                r = rules_rx.changed() => {
                    if r.is_err() { return }
                    rules = rules_rx.borrow_and_update().clone();
                    self.last_sent.retain(|t, _| rules.is_mapping_topic(t));
                }
                else => return,
            }
            self.update_status();
        }
    }
}
