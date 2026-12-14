//! SignalR client for the hub (JSON hub protocol over WebSocket).
//!
//! Wire format: each message is a JSON object followed by the record
//! separator `\x1e`; one WebSocket text frame may carry several.
//!
//! ```text
//! handshake      client -> hub  {"protocol":"json","version":1}
//!                hub -> client  {}            (or {"error":"..."})
//! invocations    client -> hub  {"type":1,"target":"Subscribe","arguments":[T]}
//!                               {"type":1,"target":"Unsubscribe","arguments":[T]}
//!                               {"type":1,"target":"Publish","arguments":[T,V,ts]}
//!                hub -> client  {"type":1,"target":"ReceiveValue","arguments":[T,V,ts,from]}
//! keep-alive     both ways      {"type":6}
//! close          hub -> client  {"type":7,"error":"..."}
//! ```
//!
//! This is the subset of SignalR a topic hub needs: non-blocking
//! invocations (no invocation ids or completions), WebSockets transport only
//! (so no negotiate step), JSON only (no MessagePack).
//!
//! The hub keeps the last value per topic and sends it straight back on
//! subscribe. A publish goes to every other subscriber of the topic.
//!
//! The client:
//! - reconnects with exponential backoff and jitter,
//! - re-subscribes every topic after a reconnect (the hub then replays last values),
//! - tracks per-topic freshness (local receive time),
//! - routes system topics (`__*`, e.g. remote commands) to a separate
//!   channel; other values go to the cache,
//! - drops publishes while disconnected; the publisher resends a full set on
//!   reconnect, so nothing stale is replayed later,
//! - sends a ping every 5 s and treats 15 s of silence as a dead connection
//!   (catches half-open sockets).

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message;

use crate::cache::ValueCache;
use crate::types::{now_ms, CacheEntry, Source, Topic};

/// SignalR record separator: ends every message.
pub const RS: char = '\u{1e}';
const INVOCATION: u64 = 1;
const PING: u64 = 6;
const CLOSE: u64 = 7;

/// A message we send: a non-blocking invocation of a hub method.
#[derive(Debug, Clone, PartialEq)]
pub enum ClientMsg {
    Subscribe { topic: Topic },
    Unsubscribe { topic: Topic },
    Publish { topic: Topic, value: Value, ts: i64 },
}

impl ClientMsg {
    pub fn to_json(&self) -> Value {
        let (target, args) = match self {
            ClientMsg::Subscribe { topic } => ("Subscribe", json!([topic])),
            ClientMsg::Unsubscribe { topic } => ("Unsubscribe", json!([topic])),
            ClientMsg::Publish { topic, value, ts } => ("Publish", json!([topic, value, ts])),
        };
        json!({"type": INVOCATION, "target": target, "arguments": args})
    }
}

/// Encode one message as a SignalR record.
pub fn frame(v: &Value) -> String {
    let mut s = v.to_string();
    s.push(RS);
    s
}

/// A message the hub sent us, after parsing.
#[derive(Debug, Clone, PartialEq)]
pub enum ServerMsg {
    Value { topic: Topic, value: Value, ts: i64, from: Option<String> },
    Ping,
    Close { error: Option<String> },
    Other,
}

impl ServerMsg {
    pub fn parse(record: &str) -> Result<Self, String> {
        let v: Value = serde_json::from_str(record).map_err(|e| e.to_string())?;
        Ok(match v["type"].as_u64() {
            Some(INVOCATION) if v["target"] == "ReceiveValue" => {
                let a = &v["arguments"];
                let topic = a[0].as_str().ok_or("ReceiveValue without a topic")?;
                ServerMsg::Value {
                    topic: Topic::from(topic),
                    value: a[1].clone(),
                    ts: a[2].as_i64().unwrap_or_else(now_ms),
                    from: a[3].as_str().map(String::from),
                }
            }
            Some(PING) => ServerMsg::Ping,
            Some(CLOSE) => ServerMsg::Close { error: v["error"].as_str().map(String::from) },
            _ => ServerMsg::Other,
        })
    }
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

/// A system-topic message (e.g. `__CMD`).
#[derive(Debug, Clone, PartialEq)]
pub struct SystemMsg {
    pub topic: Topic,
    pub value: Value,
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
    pub fn publish(&self, topic: Topic, value: Value) -> Result<(), NotConnected> {
        if !self.state.borrow().is_connected() {
            return Err(NotConnected);
        }
        self.cmd
            .send(HubCmd::Publish(ClientMsg::Publish { topic, value, ts: now_ms() }))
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
        if let Err(e) = handshake(&mut tx, &mut rx).await {
            return End::Lost(e);
        }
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
                        Some(Ok(Message::Text(text))) => {
                            if let Some(err) = self.on_text(&text) { return End::Lost(err) }
                        }
                        Some(Ok(Message::Close(_))) | None => return End::Lost("closed by hub".into()),
                        Some(Ok(_)) => {} // ping/pong/binary
                        Some(Err(e)) => return End::Lost(e.to_string()),
                    }
                }
                _ = ping.tick() => {
                    if last_heard.elapsed() > Duration::from_secs(15) {
                        return End::Lost("no traffic for 15 s".into());
                    }
                    let ping = frame(&json!({"type": PING}));
                    if let Err(e) = tx.send(Message::Text(ping.into())).await { return End::Lost(e.to_string()) }
                }
            }
        }
    }

    /// Handle one text frame (one or more records). Returns an error if the
    /// hub closed the connection.
    fn on_text(&self, text: &str) -> Option<String> {
        for record in text.split(RS).filter(|r| !r.is_empty()) {
            match ServerMsg::parse(record) {
                Ok(ServerMsg::Value { topic, value, ts, from }) => {
                    self.fresh.lock().unwrap_or_else(|e| e.into_inner()).insert(topic.clone(), now_ms());
                    if topic.is_system() {
                        let _ = self.system.send(SystemMsg { topic, value, ts, from });
                    } else if let Some(v) = value.as_f64() {
                        self.cache.put(topic, CacheEntry { value: v, timestamp: ts, source: Source::Remote });
                    }
                }
                Ok(ServerMsg::Close { error }) => return Some(format!("hub closed: {}", error.unwrap_or_default())),
                Ok(ServerMsg::Ping | ServerMsg::Other) => {}
                Err(e) => tracing::warn!(%e, %record, "bad message from hub"),
            }
        }
        None
    }
}

/// SignalR handshake: send the protocol, wait (up to 3 s) for `{}`.
async fn handshake<S, R>(tx: &mut S, rx: &mut R) -> Result<(), String>
where
    S: SinkExt<Message> + Unpin,
    S::Error: std::fmt::Display,
    R: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let hello = frame(&json!({"protocol": "json", "version": 1}));
    tx.send(Message::Text(hello.into())).await.map_err(|e| e.to_string())?;
    let reply = tokio::time::timeout(Duration::from_secs(3), rx.next()).await.map_err(|_| "handshake timed out".to_string())?;
    match reply {
        Some(Ok(Message::Text(t))) => {
            let first = t.split(RS).next().unwrap_or_default();
            let v: Value = serde_json::from_str(first).map_err(|e| format!("bad handshake reply: {e}"))?;
            match v.get("error").and_then(Value::as_str) {
                Some(err) => Err(format!("handshake rejected: {err}")),
                None => Ok(()),
            }
        }
        Some(Ok(_)) => Err("unexpected handshake reply".into()),
        Some(Err(e)) => Err(e.to_string()),
        None => Err("closed during handshake".into()),
    }
}

async fn send<S>(tx: &mut S, msg: &ClientMsg) -> Result<(), String>
where
    S: SinkExt<Message> + Unpin,
    S::Error: std::fmt::Display,
{
    tx.send(Message::Text(frame(&msg.to_json()).into())).await.map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_format() {
        let m = ClientMsg::Publish { topic: "A".into(), value: 1.5.into(), ts: 7 };
        assert_eq!(frame(&m.to_json()), "{\"arguments\":[\"A\",1.5,7],\"target\":\"Publish\",\"type\":1}\u{1e}");
        let s = ServerMsg::parse(r#"{"type":1,"target":"ReceiveValue","arguments":["__CMD",{"cmd":"x"},1,"client2"]}"#).unwrap();
        assert!(matches!(s, ServerMsg::Value { ref from, .. } if from.as_deref() == Some("client2")));
        assert_eq!(ServerMsg::parse(r#"{"type":6}"#).unwrap(), ServerMsg::Ping);
    }
}
