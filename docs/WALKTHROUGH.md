# Code walkthrough

This follows the data from the feed to the UI, one part at a time. For each part it names the key files and functions and explains why the design is the way it is.

**In one sentence:** a fake market feed comes in through C, a single thread owns it, ticks land in a value cache, a rulebook decides what to subscribe to and compute, and a publisher sends the results to a pub/sub hub. Only one publisher is active at a time, chosen by a lease.

## 1. The C feed: `fakefeed/`

`fakefeed.h` declares the API: `ff_init`, `ff_subscribe`, `ff_unsubscribe`, `ff_request`, `ff_next_event`, `ff_free_event`, `ff_terminate` and `ff_error_text`. Events are ticks, lookup responses, session status changes and timeouts. Failure switches: `die_after_ms` kills the session, `stall_after_ms` stops the ticks while the session stays up, and `lookup_quota` limits lookups.

*Why:* vendor market data APIs are C or C++ and pull-based (you call `next_event`). Copying that shape forces the real FFI problems: who owns each pointer, and which thread may call what.

## 2. The FFI wrapper: `crates/feed`

- `ffi.rs` holds the raw `extern "C"` declarations. It's the only place the C signatures live.
- `lib.rs` defines the safe `Session`. Every method takes `&mut self`, and the type is `Send` but not `Sync`: it can move to another thread but can't be shared, so the compiler enforces a single owner.
- `next_event` wraps the returned pointer in an `EventGuard`, copies the data into owned Rust values, and the guard's `Drop` calls `ff_free_event`. Memory is freed exactly once, on the same thread, even on early returns. `Drop for Session` calls `ff_terminate`.
- `error.rs` defines `FeedError`. Its `is_fatal()` decides whether to restart the session or just log.

*Why:* all the `unsafe` code is in one small module. Everything above it is safe Rust, and the ownership rules live in the types rather than in comments.

## 3. The market thread: `crates/engine/src/market.rs`

`spawn` starts a plain `std::thread` (not a tokio task) that owns the `Session`. `serve()` loops about every 50 ms: it drains `MarketCmd`s (subscribe, unsubscribe, request) from a channel, then pumps events. `MarketHandle` is the cheap, cloneable front door everyone else uses. `request()` returns a future that a oneshot reply resolves. If the session dies, `run()` restarts it with backoff and resubscribes with the same correlation ids, so nothing upstream notices.

*Why:* the session isn't thread-safe and its calls block. With one owner thread there are no locks, and blocking calls never stall the async runtime.

## 4. The coalescing channel: `coalesce.rs`

Ticks go from the market thread to the async side through a "latest value per corr_id" channel. `send` never blocks: if a newer tick arrives for the same id before the old one is read, it overwrites it and bumps `overwritten()`.

*Why:* for prices only the latest value matters. A normal bounded channel would either block the feed thread or drop ticks at random.

## 5. The rulebook: `rules.rs`, `loader.rs`, `formula.rs`

- The `Market` sheet maps ticker + field to a topic, with mode Stream or Snapshot. The `Composer` sheet defines a topic as a formula over other topics, such as `{{A}} - {{B}}`.
- `load_rulebook` reads the xlsx and finds columns by header name. `Rules::build` validates everything (duplicates, unknown topics, formula errors) and reports row numbers.
- `RulesSource` keeps the rules in a `watch<Arc<Rules>>`. `reload()` parses, validates, then swaps: a bad file never replaces good rules, and you get an error list instead. `watch_file` polls mtime and size and waits for them to settle, so a half-saved file isn't read.
- `formula.rs` is a small recursive-descent parser. `eval` returns `None` if any input is missing or the result isn't finite, which means "skip, don't publish".

*Why:* the rulebook is edited while the app runs. Swapping an immutable `Arc` means readers never see half a rulebook.

## 6. The subscription manager: `manager.rs`

`diff(current, desired)` is a pure function keyed by (ticker, field). It returns what to add, remove and change. A topic rename only re-routes; it doesn't resubscribe. `Manager::apply` runs the diff against the market thread, and `run` routes each tick's corr_id to its topic and writes it into the cache.

*Why:* resubscribing everything on every edit causes gaps and repeated initial values on the hub. A pure diff is also easy to unit test.

## 7. The value cache: `cache.rs`

`ValueCache` is a `RwLock<HashMap<Topic, CacheEntry>>`, where an entry holds a value, a timestamp and a source (Live, Snapshot or Remote). Every `put` also pushes the topic onto a "changed" channel and bumps a version counter.

*Why:* it's the one place every part of the app reads from. It has three writers: the manager (live ticks), the lookup client (snapshots) and the hub client (other publishers' values).

## 8. Lookups: `lookup.rs`

`LookupBackend` is one trait with two backends. `TerminalBackend` sends requests through the market thread, and `HttpBackend` uses reqwest against `fakes/fakehttp.py`. `LookupClient` checks its TTL cache first and can switch backends at runtime (`set_backend`), saving the choice to settings.

*Why:* the terminal has a lookup quota, so a second source keeps snapshot values flowing when the quota runs out.

## 9. The hub client: `hub.rs`

It connects to `fakes/fakehub.py` over WebSocket (tokio-tungstenite) and speaks small JSON messages (`ClientMsg` / `ServerMsg`: subscribe, unsubscribe, publish, value). It reconnects with exponential backoff plus jitter (`backoff()`) and resubscribes after reconnecting. It pings every 5 s and treats 15 s of silence as a dead connection. Topics starting with `__` (the lease and commands) go to a separate system channel, and the rest go into the cache. `publish` returns `NotConnected` instead of queueing.

*Why no queue:* stale prices sent after a reconnect are worse than none. The publisher resends current values instead.

## 10. The lease: `lease.rs`

Two instances run for redundancy, but only one may publish.

- **Failover:** the owner sends a heartbeat on `__PUBLISHER` (`{owner, epoch, ts}`) every 2 s. A standby that hears nothing for 6 s (on its local monotonic clock) claims the lease and starts publishing.
- **Fencing:** every claim uses the highest epoch seen plus one, and a message with a lower epoch is ignored. If the old owner was only frozen, it sees the newer epoch when it wakes up and steps down, so the two never publish at once (split brain).

`Lease` is a pure state machine: `poll(now)` returns what to send, and `force()` handles "Become publisher".

*Why one topic:* the owner and the heartbeat are the same message, so they can't disagree.

## 11. The publisher: `publisher.rs`

`Publisher::run` is one `tokio::select!` loop. It publishes raw topics as they change, computes formula topics on a timer (`publish_built`), ticks the lease, and reacts to hub reconnects and rule changes. It publishes only while `lease.is_publisher()` is true. When it becomes publisher, `check_role` clears `last_sent` and resends everything.

*Why:* it's the only part of the app that sends to the hub, so "publish only while I hold the lease" is enforced in one place.

## 12. Wiring and remote commands: `engine.rs`, `commands.rs`

`Engine::start` builds everything and connects the channels. It exposes `snapshot()` for the UIs, plus `become_publisher`, `reload_rules`, `set_lookup_backend` and `send_command`. Commands travel on `__CMD` as `{target, from, cmd, args}`, so one instance can tell another to reload, switch its lookup backend, take over or resubscribe.

## 13. Front ends

- `crates/cli`: the headless `nexuslite` binary. Its flags `--die-after-ms`, `--stall-after-ms` and `--quota` set the failure switches, for running drills by hand.
- `apps/desktop`: Tauri v2 + React. The Rust side emits a "changed" event with no payload, at most every 100 ms plus a 1 s heartbeat, and the UI then calls `get_snapshot`.

*Why no payload:* the UI always draws one consistent snapshot, and a slow UI can't fall behind a stream of events.

## 14. Tests

- `crates/feed/tests/session.rs`: the FFI wrapper.
- Unit tests in the engine: diff, formula, lease and coalescing.
- `crates/engine/tests/loader.rs`: rulebook loading.
- `crates/engine/tests/drills.rs`: 8 fault drills that start the real Python fakes, then kill the feed, stall it, restart the hub, load a v2 and a bad rulebook, fail over the lease, and switch backends by remote command.

## Known limits and how to harden them

See [DESIGN.md](DESIGN.md#known-limits) for the listed limits. Beyond those, the lease relies on the hub delivering messages in order rather than on real consensus. A production version would hold the lease in a consensus store (etcd, ZooKeeper or a Raft log) and have downstream consumers check the epoch on every write. There is also no authentication on the hub.
