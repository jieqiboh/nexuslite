# Design decisions

Short answers to the questions that came up while planning, with the reason for each.

## Rules

- **One immutable struct in memory, replaced whole.** Shared as `watch::channel<Arc<Rules>>`. Readers take an `Arc` clone; nothing edits it in place, so there's no `Mutex`. The Excel file is the source of truth; there's no second database.
- **Parse, validate, then swap.** A bad file never replaces good rules. Every problem is collected with its sheet and row so one reload shows the whole list.
- **Columns found by header name**, not position.
- **Wait for the file to settle**: reload only after modification time and size are unchanged for one extra poll.
- **Mode column (`stream` | `snapshot`)** decides whether a row goes to the subscription manager or the lookup client.
- **Formulas are parsed at load time** (own recursive-descent parser: `+ - * /`, parentheses, unary minus, `{{TOPIC}}`). Inputs must be Market topics, so recipes can't form cycles.

## Market thread and subscriptions

- **One `std::thread` owns the C session.** `Session` is `Send` but not `Sync` and every method takes `&mut self`, so the compiler enforces single ownership.
- **The channel to the manager coalesces per corr_id.** It's bounded by the number of subscriptions, the producer never blocks (blocking would stall `next_event` and session events), and dropping intermediate prices is fine because only the latest value is ever published.
- **Subscriptions are keyed by `(ticker, field)`.** `diff()` is pure: add, remove, or change. A topic rename is a change (re-route only, no resubscribe). A field change is a remove plus an add.
- **corr_ids** start at 1 on each start. Lookup requests use a separate range from `2^40`, so they never collide.
- **Terminal restart**: the market thread re-opens the session with backoff and re-subscribes with the same corr_ids, so the manager's table stays valid.
- **Timestamps** are source time from the feed, epoch milliseconds. Snapshot timestamps are fetch time, used for the TTL.

## Cache

- `RwLock<HashMap<Topic, CacheEntry>>`. Three writers (manager, lookup client, hub client), two readers (publisher, UI). The lock is held for one map operation and never across an `.await`.
- `CacheEntry { value: f64, timestamp: i64, source: Live | Snapshot | Remote }`. A missing value is simply an absent key; staleness is derived from the timestamp.
- Built values are not cached; the UI shows the publisher's last-sent value for them.

## Publisher and lease

- **The publisher is the only sender** of data topics.
- **Last-sent map**: send only when the value differs.
- **Lease in one topic, `__PUBLISHER = {owner, epoch, ts}`**, so owner and heartbeat can't tear across two topics.
- **Lease messages are echoed by the hub**, so every instance sees every claim in the hub's single order. The latest accepted message names the owner.
- **Epoch as a fencing token**: a claim uses `highest + 1`, a heartbeat repeats its epoch, and a lower epoch is ignored. That's what lets "become publisher" win even if the old owner's heartbeat was already in flight.
- **Expiry uses the local monotonic clock** (time since a lease message was last heard), so clock skew between machines doesn't matter.
- **Not publisher**: keep subscriptions and the cache warm so failover is instant, send nothing.
- **Hub down**: the publisher can't hold the lease. Publishes are dropped rather than queued; on regaining the lease it clears last-sent and resends everything, so the hub catches up without replaying stale queued values.
- **Known overlap**: up to one hub round trip where two instances may both publish. Topics are last-value, so a duplicate is harmless.

## Hub

- Plain WebSocket JSON (in Python) instead of a C# SignalR hub: the stack stays Rust + Python, and the message shapes still map to a SignalR-style hub (subscribe / unsubscribe / publish, last value on subscribe).
- A publish is not echoed to its sender unless it asks (`echo: true`, used only for the lease).
- The client pings every 5 s and treats 15 s of silence as a dead connection, which catches half-open sockets.

## Remote commands

`__CMD = {target, from, cmd, args}`: `reload_rules`, `set_lookup_backend`, `become_publisher`, `resubscribe`. The fake hub has no authentication; a real one would need to restrict who can publish to `__CMD`.

## Known limits

- A standby instance doesn't show built values (it would need to subscribe to recipe topics as `Remote`).
- The C session pump is 50 ms, so a command can wait up to 50 ms.
- No persistence of values across restarts, by design.
