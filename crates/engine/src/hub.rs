//! WebSocket client for the hub.
//!
//! Wire protocol (JSON text frames):
//!
//! ```text
//! client -> hub  {"op":"subscribe","topic":T}
//!                {"op":"unsubscribe","topic":T}
//!                {"op":"publish","topic":T,"value":V,"ts":ms,"echo":bool}
//! hub -> client  {"op":"value","topic":T,"value":V,"ts":ms,"from":ID}
//! ```
//!
//! The hub keeps the last value per topic and sends it straight back on
//! subscribe. A publish goes to every other subscriber; it comes back to the
//! sender only if `echo` is set (used for the publisher lease, so every
//! client sees lease claims in the hub's order).
//!
//! The client:
//! - reconnects with exponential backoff and jitter,
//! - re-subscribes every topic after a reconnect (the hub then replays last values),
//! - tracks per-topic freshness (local receive time),
//! - routes system topics (`__*`) to a separate channel; other values go to the cache,
//! - drops publishes while disconnected; the publisher resends a full set
//!   when it is publisher again, so nothing stale is replayed later,
//! - pings every 5 s and treats 15 s of silence as a dead connection
//!   (catches half-open sockets).

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message;

use crate::cache::ValueCache;
use crate::types::{now_ms, CacheEntry, Source, Topic};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ClientMsg {
    Subscribe { topic: Topic },
    Unsubscribe { topic: Topic },
    Publish {
        topic: Topic,
        value: serde_json::Value,
        ts: i64,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        echo: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ServerMsg {
    Value {
        topic: Topic,
        value: serde_json::Value,
        ts: i64,
        #[serde(default)]
        from: Option<String>,
    },
    Error {
        message: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum HubState {
    Connecting { attempt: u32 },
    Connected { since: i64, connects: u32 },
    Disconnected { attempt: u32, error: String },
}

impl HubState {
    pub fn is_connected(&self) -> bool {
        matches!(self, HubState::Connected { .. })
    }
}

/// A system-topic message (`__PUBLISHER`, `__CMD`, ...).
#[derive(Debug, Clone, PartialEq)]
pub struct SystemMsg {
    pub topic: Topic,
    pub value: serde_json::Value,
    pub ts: i64,
    pub from: Option<String>,
}

#[derive(Debug)]
enum HubCmd {
    Subscribe(Topic),
    Unsubscribe(Topic),
    Publish(ClientMsg),
    Shutdown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotConnected;

#[derive(Clone)]
pub struct HubHandle {
    cmd: mpsc::UnboundedSender<HubCmd>,
    state: watch::Receiver<HubState>,
    fresh: Arc<Mutex<HashMap<Topic, i64>>>,
}

impl HubHandle {
    pub fn subscribe(&self, topic: Topic) {
        let _ = self.cmd.send(HubCmd::Subscribe(topic));
    }

    pub fn unsubscribe(&self, topic: Topic) {
        let _ = self.cmd.send(HubCmd::Unsubscribe(topic));
    }

    /// Fails fast while disconnected; the caller decides whether to resend later.
    pub fn publish(&self, topic: Topic, value: serde_json::Value, echo: bool) -> Result<(), NotConnected> {
        if !self.state.borrow().is_connected() {
            return Err(NotConnected);
        }
        self.cmd
            .send(HubCmd::Publish(ClientMsg::Publish { topic, value, ts: now_ms(), echo }))
            .map_err(|_| NotConnected)
    }

    pub fn state(&self) -> watch::Receiver<HubState> {
        self.state.clone()
    }

    /// Local receive time (epoch ms) of the last message per subscribed topic.
    pub fn freshness(&self) -> HashMap<Topic, i64> {
        self.fresh.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn shutdown(&self) {
        let _ = self.cmd.send(HubCmd::Shutdown);
    }
}

pub fn spawn(url: String, cache: ValueCache, system: mpsc::UnboundedSender<SystemMsg>) -> HubHandle {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let (state_tx, state_rx) = watch::channel(HubState::Connecting { attempt: 0 });
    let fresh = Arc::new(Mutex::new(HashMap::new()));
    let client = Client { url, cache, system, state: state_tx, fresh: fresh.clone(), subs: BTreeSet::new(), cmd: cmd_rx };
    tokio::spawn(client.run());
    HubHandle { cmd: cmd_tx, state: state_rx, fresh }
}

struct Client {
    url: String,
    cache: ValueCache,
    system: mpsc::UnboundedSender<SystemMsg>,
    state: watch::Sender<HubState>,
    fresh: Arc<Mutex<HashMap<Topic, i64>>>,
    subs: BTreeSet<Topic>,
    cmd: mpsc::UnboundedReceiver<HubCmd>,
}

enum End {
    Shutdown,
    Lost(String),
}

fn backoff(attempt: u32) -> Duration {
    let base = (250u64 << attempt.min(6)).min(10_000);
    let jitter = (now_ms() as u64) % 250; // spreads reconnects without a rand dependency
    Duration::from_millis(base + jitter)
}

impl Client {
    async fn run(mut self) {
        let mut attempt = 0u32;
        let mut connects = 0u32;
        loop {
            self.state.send_replace(HubState::Connecting { attempt });
            let conn = tokio::time::timeout(Duration::from_secs(3), tokio_tungstenite::connect_async(&self.url)).await;
            let error = match conn {
                Ok(Ok((ws, _))) => {
                    attempt = 0;
                    connects += 1;
                    tracing::info!(url = %self.url, connects, "hub connected");
                    self.state.send_replace(HubState::Connected { since: now_ms(), connects });
                    match self.serve(ws).await {
                        End::Shutdown => return,
                        End::Lost(e) => e,
                    }
                }
                Ok(Err(e)) => e.to_string(),
                Err(_) => "connect timed out".to_string(),
            };
            tracing::warn!(%error, attempt, "hub disconnected");
            self.state.send_replace(HubState::Disconnected { attempt, error });
            if !self.wait_offline(backoff(attempt)).await {
                return;
            }
            attempt = attempt.saturating_add(1);
        }
    }

    /// Back off while still tracking subscription changes. False on shutdown.
    async fn wait_offline(&mut self, d: Duration) -> bool {
        let sleep = tokio::time::sleep(d);
        tokio::pin!(sleep);
        loop {
            tokio::select! {
                _ = &mut sleep => return true,
                cmd = self.cmd.recv() => match cmd {
                    None | Some(HubCmd::Shutdown) => return false,
                    Some(HubCmd::Subscribe(t)) => { self.subs.insert(t); }
                    Some(HubCmd::Unsubscribe(t)) => { self.subs.remove(&t); }
                    Some(HubCmd::Publish(_)) => {} // dropped: see module docs
                },
            }
        }
    }

    async fn serve(
        &mut self,
        ws: tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    ) -> End {
        let (mut tx, mut rx) = ws.split();
        for t in self.subs.clone() {
            if let Err(e) = send(&mut tx, &ClientMsg::Subscribe { topic: t }).await {
                return End::Lost(e);
            }
        }
        let mut ping = tokio::time::interval(Duration::from_secs(5));
        ping.tick().await;
        let mut last_heard = Instant::now();
        loop {
            tokio::select! {
                cmd = self.cmd.recv() => {
                    let msg = match cmd {
                        None | Some(HubCmd::Shutdown) => { let _ = tx.close().await; return End::Shutdown }
                        Some(HubCmd::Subscribe(t)) => { if !self.subs.insert(t.clone()) { continue } ClientMsg::Subscribe { topic: t } }
                        Some(HubCmd::Unsubscribe(t)) => {
                            self.subs.remove(&t);
                            self.fresh.lock().unwrap_or_else(|e| e.into_inner()).remove(&t);
                            ClientMsg::Unsubscribe { topic: t }
                        }
                        Some(HubCmd::Publish(m)) => m,
                    };
                    if let Err(e) = send(&mut tx, &msg).await { return End::Lost(e) }
                }
                frame = rx.next() => {
                    last_heard = Instant::now();
                    match frame {
                        Some(Ok(Message::Text(text))) => self.on_text(&text),
                        Some(Ok(Message::Close(_))) | None => return End::Lost("closed by hub".into()),
                        Some(Ok(_)) => {} // ping/pong/binary
                        Some(Err(e)) => return End::Lost(e.to_string()),
                    }
                }
                _ = ping.tick() => {
                    if last_heard.elapsed() > Duration::from_secs(15) {
                        return End::Lost("no traffic for 15 s".into());
                    }
                    if let Err(e) = tx.send(Message::Ping(Vec::new().into())).await { return End::Lost(e.to_string()) }
                }
            }
        }
    }

    fn on_text(&self, text: &str) {
        let msg: ServerMsg = match serde_json::from_str(text) {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!(%e, %text, "bad message from hub");
                return;
            }
        };
        match msg {
            ServerMsg::Value { topic, value, ts, from } => {
                self.fresh.lock().unwrap_or_else(|e| e.into_inner()).insert(topic.clone(), now_ms());
                if topic.is_system() {
                    let _ = self.system.send(SystemMsg { topic, value, ts, from });
                } else if let Some(v) = value.as_f64() {
                    self.cache.put(topic, CacheEntry { value: v, timestamp: ts, source: Source::Remote });
                }
            }
            ServerMsg::Error { message } => tracing::warn!(%message, "hub error"),
        }
    }
}

async fn send<S>(tx: &mut S, msg: &ClientMsg) -> Result<(), String>
where
    S: SinkExt<Message> + Unpin,
    S::Error: std::fmt::Display,
{
    let text = serde_json::to_string(msg).map_err(|e| e.to_string())?;
    tx.send(Message::Text(text.into())).await.map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_format() {
        let m = ClientMsg::Publish { topic: "A".into(), value: 1.5.into(), ts: 7, echo: false };
        assert_eq!(serde_json::to_string(&m).unwrap(), r#"{"op":"publish","topic":"A","value":1.5,"ts":7}"#);
        let s: ServerMsg = serde_json::from_str(r#"{"op":"value","topic":"__PUBLISHER","value":{"owner":"a"},"ts":1}"#).unwrap();
        assert!(matches!(s, ServerMsg::Value { from: None, .. }));
    }
}
