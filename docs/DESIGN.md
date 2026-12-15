# Design decisions

The short reason behind each choice.

## FFI

- **A thin C++ shim between the vendor C++ SDK and Rust.** Rust can't bind C++ classes directly, so `shim.cpp` exposes a small C ABI (`fakefeed.h`): an opaque session, functions that return error codes, and plain C structs.
- **No exception crosses the boundary.** Every shim function runs inside `guarded()`, which catches vendor exceptions, `std::bad_alloc` and anything else, and returns a code. Unwinding into Rust is undefined behaviour.
- **Explicit ownership.** Events come out as heap copies that the caller frees with `ff_free_event`. On the Rust side an `EventGuard` frees them in `Drop`, so they are freed exactly once, on the same thread, even on early returns.
- **`Session` is `Send` but not `Sync`, and every method takes `&mut self`.** The compiler enforces "one owner at a time".

## Rules

- **Immutable `Rules` in `watch<Arc<Rules>>`.** A reload builds a new struct and swaps it in; readers clone the `Arc`, so there's no lock and nobody sees half a rulebook.
- **Parse, then validate, then swap.** A bad file never replaces good rules. Every problem is collected with its row number, so one reload shows the whole list.
- **Columns found by header name**, so reordering columns in Excel doesn't break anything.
- **The file watcher waits for mtime and size to settle** before reading, so a half-saved file isn't parsed.

## Market data thread and subscriptions

- **One `std::thread` owns the vendor session.** It isn't thread-safe and its calls block, so it stays off the async runtime. Everything else talks to it through channels.
- **Subscriptions are keyed by `(ticker, field)`; the topic is only routing.** `diff()` is a pure function: add, remove, or re-route. Unchanged rows are not resubscribed, so a rulebook edit doesn't cause gaps or repeated initial values on the hub.
- **On a session death** the thread restarts it with backoff and resubscribes with the same corr_ids, so the manager's table stays valid.
- **Lookups get their own id range** (`1 << 40` and up) so they never collide with subscription ids.

## Cache

- **One shared store with three writers**: the manager (Live), the lookup client (Snapshot) and the hub client (Remote, values other instances published).
- **Freshness is computed on read** from each entry's timestamp. Snapshots don't go stale on the stream clock; they have a TTL instead.

## Lookups

- **One trait, two backends** (terminal through the market thread, or HTTP), switchable at runtime. The terminal has a lookup quota, so the HTTP backend keeps reference values flowing when it runs out. The choice is saved to `settings.json`.

## Hub (SignalR)

- **SignalR JSON hub protocol over WebSocket**: a handshake, then records ending in `\x1e`, non-blocking invocations (`Subscribe`, `Unsubscribe`, `Publish`; the hub calls `ReceiveValue`), and ping messages. This is the subset a topic hub needs: no invocation ids, WebSockets transport only (so no negotiate step), JSON only.
- **Two hubs, same contract.** `fakes/fakehub.py` hand-rolls the protocol and has failure switches; `fakes/hub-csharp` is a real ASP.NET Core SignalR hub (one group per topic, last-value replay) where the framework does the handshake, framing and pings. The fault drills pass against both (`NEXUSLITE_HUB=csharp`), which shows the client speaks real SignalR, not just my own fake.
- **Reconnect with exponential backoff and jitter**, then resubscribe everything; the hub replays last values on subscribe.
- **Ping every 5 s; 15 s of silence means dead**, which catches half-open sockets.
- **Publishes are dropped while disconnected, not queued.** Stale prices replayed after a reconnect are worse than none. On every connect the publisher clears its last-sent map and resends current values.
- **System topics (`__*`) are routed separately** from market values and never touch the cache.

## Remote commands

`__CMD = {target, from, cmd, args}`: `reload_rules`, `set_lookup_backend`, `resubscribe`. A command runs only on the instance it targets (or on all, with `*`), and each result is logged for the UI.

## UI

- **Rust owns all state.** The UI calls typed Tauri commands and listens for a payload-less "changed" event (at most every 100 ms, plus a 1 s heartbeat), then fetches one consistent snapshot. A slow UI can't fall behind a stream of events.

## Known limits

- The fake hub has no authentication, so anyone connected can publish to `__CMD`. A real hub would authorise that.
- If two instances run against the same rulebook, both publish. A production setup would need a rule for which instance is active.
- The vendor session pump is 50 ms, so a command can wait up to 50 ms.
- No persistence of values across restarts, by design.
