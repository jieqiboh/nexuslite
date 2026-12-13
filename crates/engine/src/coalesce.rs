//! The channel between the market thread and the subscription manager.
//!
//! Bounded by construction: it holds at most one pending tick per corr_id,
//! so its size is capped by the number of subscriptions. When the consumer
//! falls behind, a newer tick overwrites the older one for the same id
//! ("keep latest per key"). The producer never blocks, so a slow consumer
//! can never stall `next_event` on the market thread (which would also delay
//! session status events). Dropping intermediate prices is fine here: only
//! the latest value per topic is ever published.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

use feed::Tick;

pub struct TickSender {
    shared: Arc<Shared>,
}

pub struct TickReceiver {
    shared: Arc<Shared>,
}

struct Shared {
    state: Mutex<State>,
    notify: Notify,
    senders: AtomicUsize,
}

#[derive(Default)]
struct State {
    pending: HashMap<u64, Tick>,
    /// Arrival order of keys currently pending, so the consumer sees ticks
    /// roughly in the order they first arrived.
    order: Vec<u64>,
    overwritten: u64,
    closed: bool,
}

pub fn channel() -> (TickSender, TickReceiver) {
    let shared = Arc::new(Shared { state: Mutex::new(State::default()), notify: Notify::new(), senders: AtomicUsize::new(1) });
    (TickSender { shared: shared.clone() }, TickReceiver { shared })
}

impl TickSender {
    /// Never blocks. Overwrites any pending tick for the same corr_id.
    pub fn send(&self, tick: Tick) {
        let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.pending.insert(tick.corr_id, tick).is_some() {
            st.overwritten += 1;
        } else {
            st.order.push(tick.corr_id);
        }
        drop(st);
        self.shared.notify.notify_one();
    }

    pub fn close(&self) {
        self.shared.state.lock().unwrap_or_else(|e| e.into_inner()).closed = true;
        self.shared.notify.notify_one();
    }
}

impl Clone for TickSender {
    fn clone(&self) -> Self {
        self.shared.senders.fetch_add(1, Ordering::Relaxed);
        Self { shared: self.shared.clone() }
    }
}

impl Drop for TickSender {
    fn drop(&mut self) {
        if self.shared.senders.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.close();
        }
    }
}

impl TickReceiver {
    /// Wait for at least one tick and take everything pending.
    /// Returns `None` once the sender is closed and nothing is pending.
    pub async fn recv_batch(&mut self) -> Option<Vec<Tick>> {
        loop {
            {
                let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
                if !st.order.is_empty() {
                    let order = std::mem::take(&mut st.order);
                    let mut pending = std::mem::take(&mut st.pending);
                    return Some(order.into_iter().filter_map(|id| pending.remove(&id)).collect());
                }
                if st.closed {
                    return None;
                }
            }
            self.shared.notify.notified().await;
        }
    }

    /// How many ticks were replaced by a newer one before being consumed.
    pub fn overwritten(&self) -> u64 {
        self.shared.state.lock().unwrap_or_else(|e| e.into_inner()).overwritten
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(id: u64, v: f64) -> Tick {
        Tick { corr_id: id, value: v, ts: 0 }
    }

    #[tokio::test]
    async fn keeps_latest_per_key_in_first_arrival_order() {
        let (tx, mut rx) = channel();
        tx.send(t(2, 1.0));
        tx.send(t(1, 1.0));
        tx.send(t(2, 2.0));
        tx.send(t(2, 3.0));
        let batch = rx.recv_batch().await.unwrap();
        assert_eq!(batch, vec![t(2, 3.0), t(1, 1.0)]);
        assert_eq!(rx.overwritten(), 2);
    }

    #[tokio::test]
    async fn producer_never_blocks_and_size_is_bounded_by_keys() {
        let (tx, mut rx) = channel();
        for i in 0..100_000 {
            tx.send(t(i % 3, i as f64));
        }
        assert_eq!(rx.recv_batch().await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn closes_when_last_sender_drops() {
        let (tx, mut rx) = channel();
        let tx2 = tx.clone();
        tx.send(t(1, 1.0));
        drop(tx);
        assert!(rx.recv_batch().await.is_some());
        drop(tx2);
        assert!(rx.recv_batch().await.is_none());
    }
}
