//! Single-publisher lease over the hub.
//!
//! Only one instance may publish. The lease lives in one system topic,
//! `__PUBLISHER`, whose value is `{"owner": ID, "epoch": N, "ts": MS}`.
//! Owner, epoch and time are one value, so they can't tear across topics.
//!
//! Every lease message is published with `echo`, so every instance, including
//! the sender, sees all claims in the hub's single order. The rules:
//!
//! - **Owner** = owner of the latest accepted lease message.
//! - **Accept** a message if its epoch is >= the highest epoch seen. A claim
//!   uses `epoch = highest + 1`; a heartbeat repeats the owner's epoch. So a
//!   heartbeat from an old owner that was already in flight when someone
//!   claimed (lower epoch) is ignored: the epoch is a fencing token.
//! - **Publisher** = I am the owner, I'm connected, and the lease was
//!   refreshed (heard back from the hub) within the timeout.
//! - **Heartbeat** every `heartbeat` while publisher.
//! - **Claim** when the lease is expired (no lease message heard for
//!   `timeout`, measured with my own monotonic clock, so clock skew between
//!   machines doesn't matter), or when the user presses "become publisher".
//!
//! Overlap: between my claim reaching the hub and the old owner hearing it,
//! both may publish for at most one hub round trip. Topics are last-value, so
//! a duplicate publish is harmless.

use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

pub const LEASE_TOPIC: &str = "__PUBLISHER";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseValue {
    pub owner: String,
    pub epoch: u64,
    pub ts: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseAction {
    /// Publish `{owner: me, epoch, ts}` with echo.
    Send { epoch: u64 },
}

#[derive(Debug)]
pub struct Lease {
    me: String,
    heartbeat: Duration,
    timeout: Duration,
    connected: bool,
    connected_at: Option<Instant>,
    owner: Option<String>,
    epoch: u64,
    heard_at: Option<Instant>,
    last_sent: Option<Instant>,
}

impl Lease {
    pub fn new(me: impl Into<String>, heartbeat: Duration, timeout: Duration) -> Self {
        Self {
            me: me.into(),
            heartbeat,
            timeout,
            connected: false,
            connected_at: None,
            owner: None,
            epoch: 0,
            heard_at: None,
            last_sent: None,
        }
    }

    pub fn me(&self) -> &str {
        &self.me
    }
    pub fn owner(&self) -> Option<&str> {
        self.owner.as_deref()
    }
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn on_connect(&mut self, now: Instant) {
        self.connected = true;
        self.connected_at = Some(now);
        // Forget what we knew; the hub replays the current lease on subscribe.
        self.owner = None;
        self.heard_at = None;
        self.last_sent = None;
    }

    pub fn on_disconnect(&mut self) {
        self.connected = false;
        self.connected_at = None;
        self.owner = None;
        self.heard_at = None;
    }

    /// A lease message from the hub (including the echo of my own).
    pub fn on_message(&mut self, v: &LeaseValue, now: Instant) {
        if v.epoch < self.epoch {
            tracing::debug!(owner = %v.owner, epoch = v.epoch, current = self.epoch, "stale lease message ignored");
            return;
        }
        self.epoch = v.epoch;
        self.owner = Some(v.owner.clone());
        self.heard_at = Some(now);
    }

    fn expired(&self, now: Instant) -> bool {
        match self.heard_at {
            Some(t) => now.duration_since(t) > self.timeout,
            // Nothing heard since connecting: give the hub's replay one
            // heartbeat to arrive before treating the lease as vacant.
            None => self.connected_at.is_none_or(|c| now.duration_since(c) > self.heartbeat),
        }
    }

    pub fn is_publisher(&self, now: Instant) -> bool {
        self.connected && self.owner.as_deref() == Some(self.me.as_str()) && !self.expired(now)
    }

    /// Call periodically. Returns what to send, if anything.
    pub fn poll(&mut self, now: Instant) -> Option<LeaseAction> {
        if !self.connected {
            return None;
        }
        let since_sent = self.last_sent.map(|t| now.duration_since(t));
        if self.owner.as_deref() == Some(self.me.as_str()) && !self.expired(now) {
            if since_sent.is_none_or(|d| d >= self.heartbeat) {
                self.last_sent = Some(now);
                return Some(LeaseAction::Send { epoch: self.epoch });
            }
            return None;
        }
        // Don't re-claim faster than once per heartbeat while a claim is in flight.
        if self.expired(now) && since_sent.is_none_or(|d| d >= self.heartbeat) {
            return Some(self.claim(now));
        }
        None
    }

    /// "Become publisher": claim now regardless of the current owner.
    pub fn force(&mut self, now: Instant) -> Option<LeaseAction> {
        self.connected.then(|| self.claim(now))
    }

    fn claim(&mut self, now: Instant) -> LeaseAction {
        self.last_sent = Some(now);
        tracing::info!(me = %self.me, epoch = self.epoch + 1, "claiming publisher lease");
        LeaseAction::Send { epoch: self.epoch + 1 }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HB: Duration = Duration::from_millis(100);
    const TO: Duration = Duration::from_millis(300);

    fn lv(owner: &str, epoch: u64) -> LeaseValue {
        LeaseValue { owner: owner.into(), epoch, ts: 0 }
    }

    /// Simulate a hub: deliver each sent lease to every instance in order.
    fn deliver(all: &mut [&mut Lease], v: &LeaseValue, now: Instant) {
        for l in all.iter_mut() {
            l.on_message(v, now);
        }
    }

    #[test]
    fn vacant_lease_is_claimed_after_grace_then_heartbeats() {
        let t0 = Instant::now();
        let mut a = Lease::new("a", HB, TO);
        a.on_connect(t0);
        assert_eq!(a.poll(t0), None, "waits for the hub's replay first");
        let Some(LeaseAction::Send { epoch }) = a.poll(t0 + HB * 2) else { panic!() };
        assert_eq!(epoch, 1);
        assert!(!a.is_publisher(t0 + HB * 2), "not publisher until the echo arrives");
        a.on_message(&lv("a", 1), t0 + HB * 2);
        assert!(a.is_publisher(t0 + HB * 2));
        assert_eq!(a.poll(t0 + HB * 3), Some(LeaseAction::Send { epoch: 1 }), "heartbeat keeps epoch");
    }

    #[test]
    fn standby_takes_over_only_after_timeout() {
        let t0 = Instant::now();
        let mut b = Lease::new("b", HB, TO);
        b.on_connect(t0);
        b.on_message(&lv("a", 3), t0);
        assert_eq!(b.poll(t0 + HB * 2), None);
        assert!(!b.is_publisher(t0 + HB * 2));
        assert_eq!(b.poll(t0 + TO + HB), Some(LeaseAction::Send { epoch: 4 }));
    }

    #[test]
    fn force_wins_even_against_an_in_flight_heartbeat() {
        let t0 = Instant::now();
        let (mut a, mut b) = (Lease::new("a", HB, TO), Lease::new("b", HB, TO));
        a.on_connect(t0);
        b.on_connect(t0);
        deliver(&mut [&mut a, &mut b], &lv("a", 5), t0);
        assert!(a.is_publisher(t0));

        let Some(LeaseAction::Send { epoch }) = b.force(t0) else { panic!() };
        // Hub order: b's claim, then a's heartbeat that was already in flight.
        deliver(&mut [&mut a, &mut b], &lv("b", epoch), t0);
        deliver(&mut [&mut a, &mut b], &lv("a", 5), t0);
        assert!(b.is_publisher(t0));
        assert!(!a.is_publisher(t0));
        assert_eq!(a.poll(t0 + HB), None, "old owner neither heartbeats nor re-claims");
    }

    #[test]
    fn simultaneous_claims_converge_on_one_owner() {
        let t0 = Instant::now();
        let (mut a, mut b) = (Lease::new("a", HB, TO), Lease::new("b", HB, TO));
        a.on_connect(t0);
        b.on_connect(t0);
        let later = t0 + HB * 2;
        let Some(LeaseAction::Send { epoch: ea }) = a.poll(later) else { panic!() };
        let Some(LeaseAction::Send { epoch: eb }) = b.poll(later) else { panic!() };
        assert_eq!((ea, eb), (1, 1));
        // The hub picks an order; both see the same one. Last writer wins.
        deliver(&mut [&mut a, &mut b], &lv("a", 1), later);
        deliver(&mut [&mut a, &mut b], &lv("b", 1), later);
        assert_eq!(a.is_publisher(later) as u8 + b.is_publisher(later) as u8, 1);
        assert!(b.is_publisher(later));
    }

    #[test]
    fn disconnect_drops_publisher_and_lease_expires_without_echoes() {
        let t0 = Instant::now();
        let mut a = Lease::new("a", HB, TO);
        a.on_connect(t0);
        a.on_message(&lv("a", 1), t0);
        assert!(a.is_publisher(t0));
        assert!(!a.is_publisher(t0 + TO + HB), "no echo heard: assume we lost it");
        a.on_disconnect();
        assert!(!a.is_publisher(t0));
        assert_eq!(a.poll(t0), None);
    }
}
