//! The market thread: one `std::thread` that owns the feed session.
//!
//! The C session is not thread-safe, so exactly one thread touches it. Other
//! parts of the app talk to it through a command channel. Its loop is:
//! drain commands, call `next_event(50 ms)`, route the event. A 50 ms pump
//! bounds how long a command waits.
//!
//! If the session dies, the thread reports `Down`, fails any in-flight
//! lookups, waits with exponential backoff, opens a new session and
//! re-subscribes everything it was following with the same corr_ids, so the
//! subscription manager's table stays valid across a terminal restart.

use std::collections::{BTreeMap, HashMap};
use std::sync::mpsc::{self as std_mpsc, RecvTimeoutError, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use serde::Serialize;
use tokio::sync::{mpsc, oneshot, watch};

use feed::{Event, FeedError, Options, Session, Tick};

use crate::lookup::LookupError;
use crate::types::now_ms;

const PUMP: Duration = Duration::from_millis(50);
/// Lookup corr_ids live in their own range so they never collide with the
/// subscription manager's ids (which start at 1).
const FIRST_REQUEST_ID: u64 = 1 << 40;

pub type LookupReply = oneshot::Sender<Result<f64, LookupError>>;

pub enum MarketCmd {
    Subscribe { corr_id: u64, ticker: String, field: String },
    Unsubscribe { corr_id: u64 },
    Request { ticker: String, field: String, reply: LookupReply },
    Shutdown,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum FeedState {
    Starting,
    Up { since: i64 },
    Down { since: i64, reason: String, restarts: u32 },
}

/// Per-subscription outcomes the manager cares about.
#[derive(Debug, Clone, PartialEq)]
pub enum MarketEvent {
    Started { corr_id: u64 },
    Failed { corr_id: u64, error: FeedError },
}

#[derive(Clone)]
pub struct MarketHandle {
    cmd: std_mpsc::Sender<MarketCmd>,
    state: watch::Receiver<FeedState>,
    join: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl MarketHandle {
    pub fn subscribe(&self, corr_id: u64, ticker: &str, field: &str) {
        let _ = self.cmd.send(MarketCmd::Subscribe { corr_id, ticker: ticker.into(), field: field.into() });
    }

    pub fn unsubscribe(&self, corr_id: u64) {
        let _ = self.cmd.send(MarketCmd::Unsubscribe { corr_id });
    }

    /// One-shot lookup through the terminal.
    pub async fn request(&self, ticker: &str, field: &str) -> Result<f64, LookupError> {
        let (tx, rx) = oneshot::channel();
        self.cmd
            .send(MarketCmd::Request { ticker: ticker.into(), field: field.into(), reply: tx })
            .map_err(|_| LookupError::Unavailable("market thread stopped".into()))?;
        match tokio::time::timeout(Duration::from_secs(5), rx).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => Err(LookupError::Unavailable("market thread dropped the request".into())),
            Err(_) => Err(LookupError::Unavailable("terminal lookup timed out".into())),
        }
    }

    pub fn state(&self) -> watch::Receiver<FeedState> {
        self.state.clone()
    }

    /// Stop the thread and wait for it (the session is dropped on that thread).
    pub fn shutdown(&self) {
        let _ = self.cmd.send(MarketCmd::Shutdown);
        if let Some(j) = self.join.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = j.join();
        }
    }
}

/// Spawn the market thread. `make_options` is called for every (re)start, so
/// tests can make the first session fail and the second succeed.
pub fn spawn(
    make_options: impl Fn(u32) -> Options + Send + 'static,
    ticks: mpsc::UnboundedSender<Tick>,
    events: mpsc::UnboundedSender<MarketEvent>,
) -> MarketHandle {
    let (cmd_tx, cmd_rx) = std_mpsc::channel();
    let (state_tx, state_rx) = watch::channel(FeedState::Starting);
    let join = std::thread::Builder::new()
        .name("market".into())
        .spawn(move || MarketThread::new(cmd_rx, ticks, events, state_tx).run(make_options))
        .expect("spawn market thread");
    MarketHandle { cmd: cmd_tx, state: state_rx, join: Arc::new(Mutex::new(Some(join))) }
}

struct MarketThread {
    cmd: std_mpsc::Receiver<MarketCmd>,
    ticks: mpsc::UnboundedSender<Tick>,
    events: mpsc::UnboundedSender<MarketEvent>,
    state: watch::Sender<FeedState>,
    /// What we are following, so a new session can re-subscribe.
    subs: BTreeMap<u64, (String, String)>,
    pending: HashMap<u64, LookupReply>,
    next_request: u64,
    restarts: u32,
}

enum Exit {
    Shutdown,
    SessionDown(String),
}

impl MarketThread {
    fn new(
        cmd: std_mpsc::Receiver<MarketCmd>,
        ticks: mpsc::UnboundedSender<Tick>,
        events: mpsc::UnboundedSender<MarketEvent>,
        state: watch::Sender<FeedState>,
    ) -> Self {
        Self { cmd, ticks, events, state, subs: BTreeMap::new(), pending: HashMap::new(), next_request: FIRST_REQUEST_ID, restarts: 0 }
    }

    fn run(mut self, make_options: impl Fn(u32) -> Options) {
        loop {
            let reason = match Session::new(&make_options(self.restarts)) {
                Ok(session) => match self.serve(session) {
                    Exit::Shutdown => break,
                    Exit::SessionDown(r) => r,
                },
                Err(e) => format!("could not open session: {e}"),
            };
            tracing::warn!(%reason, restarts = self.restarts, "feed session down");
            self.state.send_replace(FeedState::Down { since: now_ms(), reason, restarts: self.restarts });
            for (_, reply) in self.pending.drain() {
                let _ = reply.send(Err(LookupError::Unavailable("terminal session down".into())));
            }
            let backoff = Duration::from_millis((250u64 << self.restarts.min(5)).min(5_000));
            self.restarts += 1;
            if !self.wait_offline(backoff) {
                break;
            }
        }
    }

    /// Sleep for `d` while still accepting commands. Returns false on shutdown.
    fn wait_offline(&mut self, d: Duration) -> bool {
        let until = std::time::Instant::now() + d;
        loop {
            let left = until.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                return true;
            }
            match self.cmd.recv_timeout(left) {
                Ok(MarketCmd::Shutdown) | Err(RecvTimeoutError::Disconnected) => return false,
                Ok(MarketCmd::Subscribe { corr_id, ticker, field }) => {
                    self.subs.insert(corr_id, (ticker, field)); // sent when the session is back
                }
                Ok(MarketCmd::Unsubscribe { corr_id }) => {
                    self.subs.remove(&corr_id);
                }
                Ok(MarketCmd::Request { reply, .. }) => {
                    let _ = reply.send(Err(LookupError::Unavailable("terminal session down".into())));
                }
                Err(RecvTimeoutError::Timeout) => return true,
            }
        }
    }

    fn serve(&mut self, mut session: Session) -> Exit {
        let resubscribe: Vec<_> = self.subs.iter().map(|(id, (t, f))| (*id, t.clone(), f.clone())).collect();
        for (id, t, f) in resubscribe {
            self.do_subscribe(&mut session, id, t, f);
        }
        loop {
            loop {
                match self.cmd.try_recv() {
                    Ok(MarketCmd::Shutdown) | Err(TryRecvError::Disconnected) => return Exit::Shutdown,
                    Ok(MarketCmd::Subscribe { corr_id, ticker, field }) => self.do_subscribe(&mut session, corr_id, ticker, field),
                    Ok(MarketCmd::Unsubscribe { corr_id }) => {
                        self.subs.remove(&corr_id);
                        match session.unsubscribe(corr_id) {
                            Ok(()) | Err(FeedError::NotFound) => {}
                            Err(e) if e.is_fatal() => return Exit::SessionDown(e.to_string()),
                            Err(e) => tracing::warn!(corr_id, %e, "unsubscribe failed"),
                        }
                    }
                    Ok(MarketCmd::Request { ticker, field, reply }) => {
                        let id = self.next_request;
                        self.next_request += 1;
                        match session.request(id, &ticker, &field) {
                            Ok(()) => {
                                self.pending.insert(id, reply);
                            }
                            Err(e) => {
                                let _ = reply.send(Err(LookupError::from(e)));
                                if e.is_fatal() {
                                    return Exit::SessionDown(e.to_string());
                                }
                            }
                        }
                    }
                    Err(TryRecvError::Empty) => break,
                }
            }

            match session.next_event(PUMP) {
                Ok(Event::Data(tick)) => {
                    // A tick for an id we just unsubscribed can still be in
                    // flight; drop it here rather than resurrect the topic.
                    if self.subs.contains_key(&tick.corr_id) {
                        let _ = self.ticks.send(tick);
                    }
                }
                Ok(Event::Response { corr_id, result }) => {
                    if let Some(reply) = self.pending.remove(&corr_id) {
                        let r = match result {
                            Ok(l) => l.value.ok_or(LookupError::NotNumeric),
                            Err(e) => Err(LookupError::from(e)),
                        };
                        let _ = reply.send(r);
                    }
                }
                Ok(Event::Status { corr_id: Some(id), result, .. }) => match result {
                    Ok(()) => {
                        let _ = self.events.send(MarketEvent::Started { corr_id: id });
                    }
                    Err(error) => {
                        // Don't retry a subscription the terminal rejected.
                        self.subs.remove(&id);
                        let _ = self.events.send(MarketEvent::Failed { corr_id: id, error });
                    }
                },
                Ok(Event::Status { corr_id: None, result: Ok(()), text, .. }) => {
                    if text == "SessionStarted" {
                        tracing::info!(restarts = self.restarts, "feed session up");
                        self.state.send_replace(FeedState::Up { since: now_ms() });
                    }
                }
                Ok(Event::Status { corr_id: None, result: Err(e), text, .. }) => {
                    return Exit::SessionDown(format!("{text}: {e}"));
                }
                Ok(Event::Timeout) => {}
                Err(e) => return Exit::SessionDown(e.to_string()),
            }
        }
    }

    fn do_subscribe(&mut self, session: &mut Session, corr_id: u64, ticker: String, field: String) {
        match session.subscribe(corr_id, &ticker, &field) {
            Ok(()) => {
                self.subs.insert(corr_id, (ticker, field));
            }
            Err(error) => {
                // Fatal errors surface on the next next_event call.
                let _ = self.events.send(MarketEvent::Failed { corr_id, error });
            }
        }
    }
}
