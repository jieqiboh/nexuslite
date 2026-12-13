//! The value cache: latest value per topic.
//!
//! Three writers (subscription manager, lookup client, hub client) and two
//! readers (publisher, UI). A `std::sync::RwLock` is enough at this size; the
//! lock is only held for a map operation and never across an `.await`.
//!
//! Every `put` also:
//! - sends the topic on an unbounded channel to the publisher (it dedups
//!   against its own last-sent map, so repeats are cheap), and
//! - bumps a `watch` version so the UI knows "something changed".

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use tokio::sync::{mpsc, watch};

use crate::types::{CacheEntry, Topic};

#[derive(Clone)]
pub struct ValueCache {
    inner: Arc<Inner>,
}

struct Inner {
    map: RwLock<HashMap<Topic, CacheEntry>>,
    changed: mpsc::UnboundedSender<Topic>,
    version: watch::Sender<u64>,
}

impl ValueCache {
    /// Returns the cache and the receiving end of its "changed" channel.
    pub fn new() -> (Self, mpsc::UnboundedReceiver<Topic>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let (version, _) = watch::channel(0);
        let inner = Inner { map: RwLock::new(HashMap::new()), changed: tx, version };
        (Self { inner: Arc::new(inner) }, rx)
    }

    /// Insert or refresh a value. The timestamp refreshes even when the value
    /// is unchanged, so age reflects the last time the source confirmed it.
    pub fn put(&self, topic: Topic, entry: CacheEntry) {
        debug_assert!(!topic.is_system(), "system topics are not cached");
        self.inner.map.write().unwrap_or_else(|e| e.into_inner()).insert(topic.clone(), entry);
        let _ = self.inner.changed.send(topic); // publisher may have stopped
        self.inner.version.send_modify(|v| *v += 1);
    }

    pub fn get(&self, topic: &Topic) -> Option<CacheEntry> {
        self.inner.map.read().unwrap_or_else(|e| e.into_inner()).get(topic).copied()
    }

    pub fn remove(&self, topic: &Topic) {
        let removed = self.inner.map.write().unwrap_or_else(|e| e.into_inner()).remove(topic).is_some();
        if removed {
            self.inner.version.send_modify(|v| *v += 1);
        }
    }

    /// Copy of every entry, sorted by topic, for the UI.
    pub fn snapshot(&self) -> Vec<(Topic, CacheEntry)> {
        let map = self.inner.map.read().unwrap_or_else(|e| e.into_inner());
        let mut v: Vec<_> = map.iter().map(|(k, e)| (k.clone(), *e)).collect();
        drop(map);
        v.sort_by(|a, b| a.0.cmp(&b.0));
        v
    }

    pub fn subscribe_version(&self) -> watch::Receiver<u64> {
        self.inner.version.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Source;

    #[test]
    fn put_notifies_and_refreshes_timestamp() {
        let (c, mut rx) = ValueCache::new();
        let v = c.subscribe_version();
        let t = Topic::from("A");
        c.put(t.clone(), CacheEntry { value: 1.0, timestamp: 1, source: Source::Live });
        c.put(t.clone(), CacheEntry { value: 1.0, timestamp: 2, source: Source::Live });
        assert_eq!(c.get(&t).unwrap().timestamp, 2);
        assert_eq!(rx.try_recv().unwrap(), t);
        assert_eq!(rx.try_recv().unwrap(), t);
        assert_eq!(*v.borrow(), 2);
    }
}
