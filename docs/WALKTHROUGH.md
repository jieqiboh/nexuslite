# Code walkthrough

This follows the data from the vendor SDK to the UI, one part at a time. For each part it names the key files and functions and explains why the design is the way it is.

**In one sentence:** a fake vendor C++ SDK sits behind a thin C++ shim, one Rust thread owns the session, ticks land in a value cache, an Excel rulebook decides what to subscribe to, and a publisher sends the values to a SignalR hub, which also carries remote commands.

## 1. The vendor SDK and the C++ shim: `fakefeed/`

- `vendor.hpp` / `vendor.cpp`: the fake vendor SDK, written the way a vendor C++ API looks. A `fakevendor::Session` class with `subscribe`, `unsubscribe`, `request` and a pull-based `nextEvent(timeout)`; errors are thrown as `fakevendor::Exception`. Failure switches in `Options`: `die_after_ms` kills the session, `stall_after_ms` stops ticks while the session stays up, and `lookup_quota` limits lookups.
- `shim.cpp`: the thin C++ FFI layer. It implements the C functions in `fakefeed.h` (`ff_init`, `ff_subscribe`, `ff_next_event`, `ff_free_event`, `ff_terminate`, ...) on top of the SDK. Each function runs inside `guarded()`, which turns any exception into an error code. `ff_next_event` copies the C++ event into a malloc'd `ff_event` that the caller must free.

*Why:* Rust can't call C++ directly, and a C++ exception must never unwind into Rust. The shim keeps the boundary to plain C types with explicit ownership.

## 2. The Rust FFI wrapper: `crates/feed`

- `ffi.rs` holds the raw `extern "C"` declarations. It's the only place the C signatures live.
- `lib.rs` defines the safe `Session`. Every method takes `&mut self`, and the type is `Send` but not `Sync`: it can move to another thread but can't be shared, so the compiler enforces a single owner.
- `next_event` wraps the returned pointer in an `EventGuard`, copies the data into owned Rust values, and the guard's `Drop` calls `ff_free_event`. Memory is freed exactly once, on the same thread, even on early returns. `Drop for Session` calls `ff_terminate`.
- `error.rs` defines `FeedError`. Its `is_fatal()` decides whether to restart the session or just log.
- `build.rs` compiles the SDK and shim with the `cc` crate (C++17, warnings as errors).

*Why:* all the `unsafe` code is in one small module. Everything above it is safe Rust, and the ownership rules live in the types rather than in comments.

## 3. The market data thread: `crates/engine/src/market.rs`

`spawn` starts a plain `std::thread` (not a tokio task) that owns the `Session`. `serve()` loops about every 50 ms: it drains `MarketCmd`s (subscribe, unsubscribe, request) from a channel, then pumps events and sends ticks out on a channel. `MarketHandle` is the cheap, cloneable front door everyone else uses; `request()` returns a future that a oneshot reply resolves. If the session dies, `run()` restarts it with backoff and resubscribes with the same correlation ids, so nothing upstream notices.

*Why:* the session isn't thread-safe and its calls block. With one owner thread there are no locks, and blocking calls never stall the async runtime.

## 4. The rulebook: `rules.rs`, `loader.rs`

- The `Market` sheet maps ticker + field to a topic, with mode Stream or Snapshot.
- `load_rulebook` reads the xlsx and finds columns by header name. `Rules::build` validates every row (empty cells, bad mode, duplicate topic, streamed twice, reserved `__` prefix) and reports row numbers.
- `RulesSource` keeps the rules in a `watch<Arc<Rules>>`. `reload()` parses, validates, then swaps: a bad file never replaces good rules, and you get an error list instead. `watch_file` polls mtime and size and waits for them to settle, so a half-saved file isn't read.

*Why:* the rulebook is edited while the app runs. Swapping an immutable `Arc` means readers never see half a rulebook.

## 5. Subscription diffing: `manager.rs`

`diff(current, desired)` is a pure function keyed by (ticker, field). It returns what to add, remove and change. A topic rename only re-routes; it doesn't resubscribe. `Manager::apply` runs the diff against the market thread, and `run` routes each tick's corr_id to its topic and writes it into the cache.

*Why:* resubscribing everything on every edit causes gaps and repeated initial values on the hub. A pure diff is also easy to unit test.

## 6. The value cache: `cache.rs`

`ValueCache` is a `RwLock<HashMap<Topic, CacheEntry>>`, where an entry holds a value, a timestamp and a source (Live, Snapshot or Remote). Every `put` also pushes the topic onto a "changed" channel and bumps a version counter.

*Why:* it's the one place every part of the app reads from. It has three writers: the manager (live ticks), the lookup client (snapshots) and the hub client (values other instances published).

## 7. Lookups and the alternate HTTP backend: `lookup.rs`

`LookupBackend` is one trait with two backends. `TerminalBackend` sends requests through the market thread, and `HttpBackend` uses reqwest against `fakes/fakehttp.py`. `LookupClient` checks its TTL cache first and can switch backends at runtime (`set_backend`), saving the choice to settings.

*Why:* the terminal has a lookup quota, so a second source keeps reference values flowing when the quota runs out.

## 8. The SignalR client: `hub.rs`

- **Protocol:** after the WebSocket connects, `handshake()` sends `{"protocol":"json","version":1}` and waits for `{}`. Every message is JSON followed by the record separator `\x1e`. `ClientMsg` becomes a non-blocking invocation (`Subscribe`, `Unsubscribe`, `Publish`); `ServerMsg::parse` handles the hub's `ReceiveValue` invocations, pings and close messages.
- **Topic subscription management:** the client keeps its set of subscribed topics, including while offline.
- **Reconnect recovery:** exponential backoff plus jitter (`backoff()`), then a new handshake and resubscribe of every topic; the hub replays last values.
- **Freshness tracking:** the local receive time per topic, plus a SignalR ping every 5 s and 15 s of silence treated as a dead connection.
- **Routing:** topics starting with `__` (remote commands) go to a separate system channel; everything else goes into the cache as `Remote`.
- `publish` returns `NotConnected` instead of queueing.

*Why no queue:* stale prices sent after a reconnect are worse than none. The publisher resends current values instead.

## 9. The publisher: `publisher.rs`

`Publisher::run` is one `tokio::select!` loop. When the cache reports a changed topic, it publishes it if it's a rulebook topic and differs from what it last sent. When the hub (re)connects, it clears `last_sent` and resends everything. When the rules change, it forgets topics that left the rulebook.

*Why:* it's the only part of the app that sends to the hub, so "what goes out, and when" lives in one place.

## 10. Remote commands and wiring: `commands.rs`, `engine.rs`

Commands travel on `__CMD` as `{target, from, cmd, args}`: `reload_rules`, `set_lookup_backend` and `resubscribe`. `Engine::route_system` runs the ones addressed to this instance (or to `*`) and logs each result. `Engine::start` builds every component and connects the channels; it exposes `snapshot()`, `reload_rules`, `set_lookup_backend` and `send_command` for the UI.

## 11. The desktop app: `apps/desktop`

- `src-tauri/src/main.rs`: starts the `Engine`, exposes typed Tauri commands (`get_snapshot`, `set_lookup_backend`, `reload_rules`, `send_command`), and emits a payload-less "changed" event at most every 100 ms plus a 1 s heartbeat. Environment variables set the feed's failure switches for manual drills.
- `src/`: the React + TypeScript UI. `types.ts` mirrors the Rust snapshot types, `api.ts` wraps the commands, `App.tsx` draws the tables and controls.

*Why no payload:* Rust owns all state; the UI always draws one consistent snapshot, and a slow UI can't fall behind a stream of events.

## 12. Tests

- `crates/feed/tests/session.rs`: the whole C++ shim and FFI path, including every failure switch.
- Unit tests in the engine: diff, rulebook validation, SignalR wire format, lookup TTL, settings, command format.
- `crates/engine/tests/loader.rs`: rulebook loading.
- `crates/engine/tests/drills.rs`: fault drills that start the real Python fakes (or, with `NEXUSLITE_HUB=csharp`, the C# ASP.NET Core SignalR hub in `fakes/hub-csharp`), then send one tick end to end, restart the hub, kill the feed, stall it, load a v2 and a bad rulebook, and switch another instance's lookup backend by remote command.

## Known limits

See [DESIGN.md](DESIGN.md#known-limits).
