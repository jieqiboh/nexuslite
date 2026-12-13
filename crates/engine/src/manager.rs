//! Subscription manager.
//!
//! Owns the corr_id table (corr_id -> ticker, field, topic), turns ticks into
//! cache entries, and keeps the terminal's subscriptions in line with the
//! rulebook using a pure `diff`. It never sends to the hub.
//!
//! Subscriptions are keyed by what we ask the terminal for: `(ticker, field)`.
//! The topic is only routing. So in `diff`:
//! - add:    a stream row whose (ticker, field) we don't follow yet
//! - remove: a followed (ticker, field) no longer in the rulebook
//! - change: same (ticker, field), new topic: just re-route, no resubscribe

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use serde::Serialize;
use tokio::sync::{mpsc, watch};

use crate::cache::ValueCache;
use crate::coalesce::TickReceiver;
use crate::market::{MarketEvent, MarketHandle};
use crate::rules::{Mapping, Rules};
use crate::types::{CacheEntry, Source, Topic};

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "state", content = "detail", rename_all = "snake_case")]
pub enum RowState {
    Pending,
    Active,
    Failed(String),
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Row {
    pub corr_id: u64,
    pub ticker: String,
    pub field: String,
    pub topic: Topic,
    pub state: RowState,
}

#[derive(Debug, Default, PartialEq)]
pub struct Diff {
    pub add: Vec<Mapping>,
    pub remove: Vec<u64>,
    /// (corr_id, new topic)
    pub change: Vec<(u64, Topic)>,
}

impl Diff {
    pub fn is_empty(&self) -> bool {
        self.add.is_empty() && self.remove.is_empty() && self.change.is_empty()
    }
}

/// Pure: what to do to go from `current` to the stream rows in `desired`.
pub fn diff<'a>(current: &BTreeMap<u64, Row>, desired: impl IntoIterator<Item = &'a Mapping>) -> Diff {
    let by_key: HashMap<(&str, &str), &Row> = current.values().map(|r| ((r.ticker.as_str(), r.field.as_str()), r)).collect();
    let mut seen = std::collections::HashSet::new();
    let mut d = Diff::default();
    for m in desired {
        let key = (m.ticker.as_str(), m.field.as_str());
        seen.insert(key);
        match by_key.get(&key) {
            None => d.add.push(m.clone()),
            Some(row) if row.topic != m.topic => d.change.push((row.corr_id, m.topic.clone())),
            Some(_) => {}
        }
    }
    d.remove = current
        .values()
        .filter(|r| !seen.contains(&(r.ticker.as_str(), r.field.as_str())))
        .map(|r| r.corr_id)
        .collect();
    d
}

#[derive(Debug, Default)]
struct Table {
    rows: BTreeMap<u64, Row>,
    next_id: u64,
    late_ticks: u64,
}

/// Read-only view for the UI.
#[derive(Clone)]
pub struct ManagerView {
    table: Arc<Mutex<Table>>,
}

impl ManagerView {
    pub fn rows(&self) -> Vec<Row> {
        self.table.lock().unwrap_or_else(|e| e.into_inner()).rows.values().cloned().collect()
    }
    pub fn late_ticks(&self) -> u64 {
        self.table.lock().unwrap_or_else(|e| e.into_inner()).late_ticks
    }
}

pub struct Manager {
    table: Arc<Mutex<Table>>,
    market: MarketHandle,
    cache: ValueCache,
}

impl Manager {
    pub fn new(market: MarketHandle, cache: ValueCache) -> (Self, ManagerView) {
        let table = Arc::new(Mutex::new(Table { next_id: 1, ..Default::default() }));
        (Self { table: table.clone(), market, cache }, ManagerView { table })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Table> {
        self.table.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Bring subscriptions in line with the rulebook.
    pub fn apply(&self, rules: &Rules) -> Diff {
        let mut t = self.lock();
        let d = diff(&t.rows, rules.streams());
        for id in &d.remove {
            if let Some(row) = t.rows.remove(id) {
                self.market.unsubscribe(*id);
                self.cache.remove(&row.topic);
            }
        }
        for (id, topic) in &d.change {
            if let Some(row) = t.rows.get_mut(id) {
                // Move the cached value to the new topic so it doesn't wait for a tick.
                if let Some(e) = self.cache.get(&row.topic) {
                    self.cache.remove(&row.topic);
                    self.cache.put(topic.clone(), e);
                }
                row.topic = topic.clone();
            }
        }
        for m in &d.add {
            let id = t.next_id;
            t.next_id += 1;
            t.rows.insert(id, Row { corr_id: id, ticker: m.ticker.clone(), field: m.field.clone(), topic: m.topic.clone(), state: RowState::Pending });
            self.market.subscribe(id, &m.ticker, &m.field);
        }
        if !d.is_empty() {
            tracing::info!(add = d.add.len(), remove = d.remove.len(), change = d.change.len(), "subscriptions updated");
        }
        d
    }

    /// Unsubscribe and resubscribe everything under fresh corr_ids (remote command).
    pub fn resubscribe_all(&self) {
        let mut t = self.lock();
        let rows: Vec<Row> = std::mem::take(&mut t.rows).into_values().collect();
        for r in rows {
            self.market.unsubscribe(r.corr_id);
            let id = t.next_id;
            t.next_id += 1;
            self.market.subscribe(id, &r.ticker, &r.field);
            t.rows.insert(id, Row { corr_id: id, state: RowState::Pending, ..r });
        }
    }

    pub async fn run(
        self,
        mut ticks: TickReceiver,
        mut rules: watch::Receiver<Arc<Rules>>,
        mut events: mpsc::UnboundedReceiver<MarketEvent>,
        mut resubscribe: mpsc::UnboundedReceiver<()>,
    ) {
        let first = rules.borrow_and_update().clone();
        self.apply(&first);
        loop {
            tokio::select! {
                batch = ticks.recv_batch() => {
                    let Some(batch) = batch else { return };
                    let mut t = self.lock();
                    for tick in batch {
                        match t.rows.get_mut(&tick.corr_id) {
                            Some(row) => {
                                row.state = RowState::Active;
                                let topic = row.topic.clone();
                                self.cache.put(topic, CacheEntry { value: tick.value, timestamp: tick.ts, source: Source::Live });
                            }
                            None => t.late_ticks += 1,
                        }
                    }
                }
                changed = rules.changed() => {
                    if changed.is_err() { return }
                    let r = rules.borrow_and_update().clone();
                    self.apply(&r);
                }
                Some(ev) = events.recv() => {
                    let mut t = self.lock();
                    match ev {
                        MarketEvent::Started { corr_id } => {
                            if let Some(r) = t.rows.get_mut(&corr_id) {
                                if r.state != RowState::Active { r.state = RowState::Pending }
                            }
                        }
                        MarketEvent::Failed { corr_id, error } => {
                            if let Some(r) = t.rows.get_mut(&corr_id) {
                                tracing::warn!(topic = %r.topic, ticker = %r.ticker, %error, "subscription failed");
                                r.state = RowState::Failed(error.to_string());
                            }
                        }
                    }
                }
                Some(()) = resubscribe.recv() => self.resubscribe_all(),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rules::Mode;

    fn m(t: &str, f: &str, topic: &str) -> Mapping {
        Mapping { ticker: t.into(), field: f.into(), topic: topic.into(), mode: Mode::Stream }
    }
    fn row(id: u64, t: &str, f: &str, topic: &str) -> (u64, Row) {
        (id, Row { corr_id: id, ticker: t.into(), field: f.into(), topic: topic.into(), state: RowState::Active })
    }

    #[test]
    fn empty_to_rules_adds_everything() {
        let d = diff(&BTreeMap::new(), &[m("A", "LAST", "T.A"), m("B", "LAST", "T.B")]);
        assert_eq!(d.add.len(), 2);
        assert!(d.remove.is_empty() && d.change.is_empty());
    }

    #[test]
    fn unchanged_rules_is_a_no_op() {
        let cur: BTreeMap<_, _> = [row(1, "A", "LAST", "T.A")].into();
        assert!(diff(&cur, &[m("A", "LAST", "T.A")]).is_empty());
    }

    #[test]
    fn v2_rulebook_one_added_one_removed() {
        let cur: BTreeMap<_, _> = [row(1, "A", "LAST", "T.A"), row(2, "B", "LAST", "T.B")].into();
        let d = diff(&cur, &[m("A", "LAST", "T.A"), m("C", "LAST", "T.C")]);
        assert_eq!(d.add, vec![m("C", "LAST", "T.C")]);
        assert_eq!(d.remove, vec![2]);
        assert!(d.change.is_empty());
    }

    #[test]
    fn topic_rename_is_a_change_not_a_resubscribe() {
        let cur: BTreeMap<_, _> = [row(1, "A", "LAST", "T.A")].into();
        let d = diff(&cur, &[m("A", "LAST", "T.A.NEW")]);
        assert_eq!(d.change, vec![(1, Topic::from("T.A.NEW"))]);
        assert!(d.add.is_empty() && d.remove.is_empty());
    }

    #[test]
    fn field_change_is_remove_plus_add() {
        let cur: BTreeMap<_, _> = [row(1, "A", "LAST", "T.A")].into();
        let d = diff(&cur, &[m("A", "BID", "T.A")]);
        assert_eq!(d.remove, vec![1]);
        assert_eq!(d.add, vec![m("A", "BID", "T.A")]);
    }

    #[test]
    fn empty_rules_removes_everything() {
        let cur: BTreeMap<_, _> = [row(1, "A", "LAST", "T.A"), row(5, "B", "LAST", "T.B")].into();
        let d = diff(&cur, std::iter::empty());
        assert_eq!(d.remove, vec![1, 5]);
    }
}
