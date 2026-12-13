//! Lookup client: one-shot reference values (Snapshot rows).
//!
//! One trait, two backends (the terminal through the market thread, or the
//! HTTP service). Cache-first with a TTL: a snapshot whose fetch time is
//! younger than the TTL is not fetched again. The backend can be switched at
//! runtime; switching forces a refetch.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::{watch, Notify};

use feed::FeedError;

use crate::cache::ValueCache;
use crate::market::MarketHandle;
use crate::rules::Rules;
use crate::settings::LookupBackendKind;
use crate::types::{now_ms, CacheEntry, Source, Topic};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
pub enum LookupError {
    UnknownSecurity,
    NotNumeric,
    QuotaExceeded,
    Unavailable(String),
}

impl std::fmt::Display for LookupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownSecurity => f.write_str("unknown security or field"),
            Self::NotNumeric => f.write_str("value is not numeric"),
            Self::QuotaExceeded => f.write_str("lookup quota exceeded"),
            Self::Unavailable(s) => write!(f, "unavailable: {s}"),
        }
    }
}

impl From<FeedError> for LookupError {
    fn from(e: FeedError) -> Self {
        match e {
            FeedError::UnknownSecurity => Self::UnknownSecurity,
            FeedError::NotNumeric => Self::NotNumeric,
            FeedError::QuotaExceeded => Self::QuotaExceeded,
            other => Self::Unavailable(other.to_string()),
        }
    }
}

pub trait LookupBackend: Send + Sync {
    fn kind(&self) -> LookupBackendKind;
    fn lookup<'a>(&'a self, ticker: &'a str, field: &'a str) -> BoxFuture<'a, Result<f64, LookupError>>;
}

pub struct TerminalBackend {
    market: MarketHandle,
}

impl TerminalBackend {
    pub fn new(market: MarketHandle) -> Self {
        Self { market }
    }
}

impl LookupBackend for TerminalBackend {
    fn kind(&self) -> LookupBackendKind {
        LookupBackendKind::Terminal
    }
    fn lookup<'a>(&'a self, ticker: &'a str, field: &'a str) -> BoxFuture<'a, Result<f64, LookupError>> {
        Box::pin(self.market.request(ticker, field))
    }
}

/// `GET {base}/bdp?tickers=..&flds=..` returning
/// `{"data":[{"ticker":..,"field":..,"value":..}|{"ticker":..,"field":..,"error":..}]}`.
pub struct HttpBackend {
    client: reqwest::Client,
    base: String,
}

#[derive(Deserialize)]
struct BdpResponse {
    data: Vec<BdpItem>,
}

#[derive(Deserialize)]
struct BdpItem {
    ticker: String,
    field: String,
    #[serde(default)]
    value: Option<serde_json::Value>,
    #[serde(default)]
    error: Option<String>,
}

impl HttpBackend {
    pub fn new(base: impl Into<String>) -> Self {
        let client = reqwest::Client::builder().timeout(Duration::from_secs(3)).build().expect("http client");
        Self { client, base: base.into().trim_end_matches('/').to_string() }
    }
}

impl LookupBackend for HttpBackend {
    fn kind(&self) -> LookupBackendKind {
        LookupBackendKind::Http
    }
    fn lookup<'a>(&'a self, ticker: &'a str, field: &'a str) -> BoxFuture<'a, Result<f64, LookupError>> {
        Box::pin(async move {
            let url = format!("{}/bdp", self.base);
            let resp = self
                .client
                .get(url)
                .query(&[("tickers", ticker), ("flds", field)])
                .send()
                .await
                .map_err(|e| LookupError::Unavailable(format!("http: {e}")))?;
            if !resp.status().is_success() {
                return Err(LookupError::Unavailable(format!("http status {}", resp.status())));
            }
            let body: BdpResponse = resp.json().await.map_err(|e| LookupError::Unavailable(format!("http body: {e}")))?;
            let item = body
                .data
                .into_iter()
                .find(|i| i.ticker == ticker && i.field == field)
                .ok_or(LookupError::UnknownSecurity)?;
            if let Some(err) = item.error {
                return Err(if err.contains("unknown") { LookupError::UnknownSecurity } else { LookupError::Unavailable(err) });
            }
            match item.value {
                Some(serde_json::Value::Number(n)) => n.as_f64().ok_or(LookupError::NotNumeric),
                Some(serde_json::Value::String(s)) => s.parse().map_err(|_| LookupError::NotNumeric),
                _ => Err(LookupError::NotNumeric),
            }
        })
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct LookupRow {
    pub topic: Topic,
    pub ticker: String,
    pub field: String,
    pub last_error: Option<String>,
    pub last_attempt: i64,
}

#[derive(Clone)]
pub struct LookupClient {
    inner: Arc<Inner>,
}

struct Inner {
    terminal: Arc<dyn LookupBackend>,
    http: Arc<dyn LookupBackend>,
    active: RwLock<Arc<dyn LookupBackend>>,
    cache: ValueCache,
    ttl: Duration,
    rows: Mutex<HashMap<Topic, LookupRow>>,
    refetch: Notify,
}

impl LookupClient {
    pub fn new(
        terminal: Arc<dyn LookupBackend>,
        http: Arc<dyn LookupBackend>,
        initial: LookupBackendKind,
        cache: ValueCache,
        ttl: Duration,
    ) -> Self {
        let active = if initial == LookupBackendKind::Http { http.clone() } else { terminal.clone() };
        Self {
            inner: Arc::new(Inner {
                terminal,
                http,
                active: RwLock::new(active),
                cache,
                ttl,
                rows: Mutex::new(HashMap::new()),
                refetch: Notify::new(),
            }),
        }
    }

    pub fn backend(&self) -> LookupBackendKind {
        self.inner.active.read().unwrap_or_else(|e| e.into_inner()).kind()
    }

    /// Switch backend and refetch every snapshot through it.
    pub fn set_backend(&self, kind: LookupBackendKind) {
        let b = match kind {
            LookupBackendKind::Terminal => self.inner.terminal.clone(),
            LookupBackendKind::Http => self.inner.http.clone(),
        };
        *self.inner.active.write().unwrap_or_else(|e| e.into_inner()) = b;
        tracing::info!(?kind, "lookup backend switched");
        self.refetch_all();
    }

    pub fn refetch_all(&self) {
        // Mark everything as never fetched, then wake the loop.
        for row in self.inner.rows.lock().unwrap_or_else(|e| e.into_inner()).values_mut() {
            row.last_attempt = 0;
        }
        self.inner.refetch.notify_one();
    }

    pub fn rows(&self) -> Vec<LookupRow> {
        let mut v: Vec<_> = self.inner.rows.lock().unwrap_or_else(|e| e.into_inner()).values().cloned().collect();
        v.sort_by(|a, b| a.topic.cmp(&b.topic));
        v
    }

    fn is_fresh(&self, topic: &Topic, force: bool, now: i64) -> bool {
        if force {
            return false;
        }
        let ttl = self.inner.ttl.as_millis() as i64;
        matches!(self.inner.cache.get(topic), Some(e) if e.source == Source::Snapshot && now - e.timestamp < ttl)
    }

    /// Fetch whatever is missing or older than the TTL.
    pub async fn refresh(&self, rules: &Rules, force: bool) {
        let wanted: Vec<_> = rules.snapshots().cloned().collect();
        let wanted_topics: HashSet<_> = wanted.iter().map(|m| m.topic.clone()).collect();

        // Drop rows (and cached values) for topics no longer in the rulebook.
        let gone: Vec<Topic> = {
            let mut rows = self.inner.rows.lock().unwrap_or_else(|e| e.into_inner());
            let gone: Vec<_> = rows.keys().filter(|t| !wanted_topics.contains(*t)).cloned().collect();
            for t in &gone {
                rows.remove(t);
            }
            gone
        };
        for t in gone {
            self.inner.cache.remove(&t);
        }

        let backend = self.inner.active.read().unwrap_or_else(|e| e.into_inner()).clone();
        for m in wanted {
            let now = now_ms();
            let never = {
                let rows = self.inner.rows.lock().unwrap_or_else(|e| e.into_inner());
                rows.get(&m.topic).is_none_or(|r| r.ticker != m.ticker || r.field != m.field || r.last_attempt == 0)
            };
            if self.is_fresh(&m.topic, force || never, now) {
                continue;
            }
            let result = backend.lookup(&m.ticker, &m.field).await;
            let fetched_at = now_ms();
            let last_error = match result {
                Ok(v) => {
                    // The snapshot timestamp is the fetch time; the TTL check uses it.
                    self.inner.cache.put(m.topic.clone(), CacheEntry { value: v, timestamp: fetched_at, source: Source::Snapshot });
                    None
                }
                Err(e) => {
                    tracing::warn!(topic = %m.topic, error = %e, "lookup failed; keeping previous value");
                    Some(e.to_string())
                }
            };
            self.inner.rows.lock().unwrap_or_else(|e| e.into_inner()).insert(
                m.topic.clone(),
                LookupRow { topic: m.topic, ticker: m.ticker, field: m.field, last_error, last_attempt: fetched_at },
            );
        }
    }

    /// Background loop: refresh on rulebook change, on request, and periodically.
    pub async fn run(self, mut rules: watch::Receiver<Arc<Rules>>) {
        let period = (self.inner.ttl / 4).max(Duration::from_millis(500));
        loop {
            let snapshot = rules.borrow_and_update().clone();
            self.refresh(&snapshot, false).await;
            tokio::select! {
                r = rules.changed() => if r.is_err() { return },
                _ = self.inner.refetch.notified() => {},
                _ = tokio::time::sleep(period) => {},
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rules::{Mapping, Mode};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Fake {
        kind: LookupBackendKind,
        calls: AtomicUsize,
        value: f64,
    }
    impl LookupBackend for Fake {
        fn kind(&self) -> LookupBackendKind {
            self.kind
        }
        fn lookup<'a>(&'a self, _t: &'a str, _f: &'a str) -> BoxFuture<'a, Result<f64, LookupError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let v = self.value;
            Box::pin(async move { Ok(v) })
        }
    }

    fn rules() -> Rules {
        Rules {
            mappings: vec![Mapping { ticker: "A".into(), field: "PX_YEST_CLOSE".into(), topic: "T.A".into(), mode: Mode::Snapshot }],
            recipes: vec![],
        }
    }

    #[tokio::test]
    async fn cache_first_with_ttl_and_backend_switch_refetches() {
        let (cache, _rx) = ValueCache::new();
        let term = Arc::new(Fake { kind: LookupBackendKind::Terminal, calls: AtomicUsize::new(0), value: 1.0 });
        let http = Arc::new(Fake { kind: LookupBackendKind::Http, calls: AtomicUsize::new(0), value: 2.0 });
        let lc = LookupClient::new(term.clone(), http.clone(), LookupBackendKind::Terminal, cache.clone(), Duration::from_secs(60));
        let r = rules();
        lc.refresh(&r, false).await;
        lc.refresh(&r, false).await; // fresh: no second call
        assert_eq!(term.calls.load(Ordering::SeqCst), 1);
        assert_eq!(cache.get(&"T.A".into()).unwrap().value, 1.0);
        assert_eq!(cache.get(&"T.A".into()).unwrap().source, Source::Snapshot);

        lc.set_backend(LookupBackendKind::Http);
        lc.refresh(&r, false).await;
        assert_eq!(http.calls.load(Ordering::SeqCst), 1);
        assert_eq!(cache.get(&"T.A".into()).unwrap().value, 2.0);

        // Removing the row from the rulebook drops the cached value.
        lc.refresh(&Rules::default(), false).await;
        assert!(cache.get(&"T.A".into()).is_none());
    }

    #[tokio::test]
    async fn expired_snapshot_is_refetched() {
        let (cache, _rx) = ValueCache::new();
        let term = Arc::new(Fake { kind: LookupBackendKind::Terminal, calls: AtomicUsize::new(0), value: 1.0 });
        let lc = LookupClient::new(term.clone(), term.clone(), LookupBackendKind::Terminal, cache.clone(), Duration::from_millis(1));
        lc.refresh(&rules(), false).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        lc.refresh(&rules(), false).await;
        assert_eq!(term.calls.load(Ordering::SeqCst), 2);
    }
}
