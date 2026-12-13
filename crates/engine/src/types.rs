use serde::{Deserialize, Serialize};
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

/// A hub topic name. A newtype so a topic can't be confused with a ticker,
/// field or any other string.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Topic(pub String);

impl Topic {
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
    /// System topics (`__PUBLISHER`, `__CMD`, ...) are routed separately and
    /// never stored in the value cache.
    pub fn is_system(&self) -> bool {
        self.0.starts_with("__")
    }
}

impl fmt::Display for Topic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for Topic {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

/// Where a cached value came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    /// Streamed from the terminal feed.
    Live,
    /// One-shot lookup (terminal request or HTTP service).
    Snapshot,
    /// Published by another instance and received from the hub.
    Remote,
}

/// One cached value. The topic is the map key, so it is not repeated here.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CacheEntry {
    pub value: f64,
    /// Unix epoch milliseconds. Source time for ticks, fetch time for snapshots.
    pub timestamp: i64,
    pub source: Source,
}

pub fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}
