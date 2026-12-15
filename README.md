# nexuslite

A small desktop app in Rust for configuring and publishing market data. It exercises the patterns of a real trading desktop app:

- **A vendor C++ SDK behind a thin C++ FFI layer.** Rust binds only a small C ABI; the shim catches every C++ exception at the boundary and hands out heap copies that Rust frees explicitly.
- **A dedicated market data thread** that owns the (not thread-safe) vendor session, with **streaming subscriptions** kept in line with an Excel rulebook by **subscription diffing**, and an **alternate HTTP backend** for reference lookups.
- **A persistent SignalR WebSocket client** with topic subscription management, reconnect recovery, freshness tracking, and dedicated routing for system topics and remote commands.
- **Tauri + React + TypeScript**, with Rust owning all state and business logic and the UI driven through typed Tauri commands and backend events.

Every outside system is a fake under my control, each with failure switches, so the failure paths can be drilled and tested.

![desktop app](docs/screenshot.png)

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): components, threads, one tick end to end
- [docs/DESIGN.md](docs/DESIGN.md): the design decisions and why
- [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md): a guided tour of the code, from the feed to the UI

## At a glance

```mermaid
flowchart LR
    XL[("Rulebook<br/>(Excel)")]
    FEED["Vendor SDK (C++)<br/>+ thin C++ shim"]
    HTTP["HTTP lookup<br/>service"]
    HUB[("Pub/sub hub<br/>(SignalR)")]

    subgraph APP["nexuslite (Tauri desktop app)"]
        direction LR
        FFI["Rust FFI wrapper<br/>+ market data thread"]
        RULES["Rules loader<br/>+ subscription diff"]
        LOOK["Lookup client<br/>(terminal or HTTP)"]
        CACHE[("Value cache")]
        PUB["Publisher"]
        HC["SignalR client"]
        UI["React UI"]
    end

    FEED -- ticks --> FFI
    XL -- reload --> RULES
    RULES -- subscribe / unsubscribe --> FFI
    FFI -- ticks --> CACHE
    HTTP --> LOOK
    LOOK -- snapshots --> CACHE
    CACHE -- changed --> PUB
    PUB -- publish --> HC
    HC <--> HUB
    HC -- remote commands --> RULES
    CACHE -- events --> UI
    UI -- typed commands --> LOOK
```

Inputs come in on the left, everything meets in the value cache, and only the publisher sends to the hub.

## Layout

```
fakefeed/                fake vendor SDK in C++ (vendor.hpp/.cpp) + thin C++ shim (shim.cpp) exposing the C ABI in fakefeed.h
crates/feed/             the only crate with `unsafe`: safe Rust Session over the C ABI
crates/engine/           market thread, subscription manager, cache, rules, lookups,
                         SignalR hub client, publisher, remote commands
apps/desktop/            Tauri v2 app (src-tauri/) + React/TypeScript UI (src/)
fakes/fakehub.py         SignalR-style topic hub (JSON hub protocol), last value per topic (Python)
fakes/hub-csharp/        the same hub as a real ASP.NET Core SignalR server (C#, ~50 lines)
fakes/fakehttp.py        snapshot-only reference data service (Python, stdlib)
tools/make_rulebooks.py  generates the example rulebooks
rulebooks/               toy_rules.xlsx, toy_rules_v2.xlsx (one row added, one removed), toy_rules_bad.xlsx
data/data.json           tickers and values shared by the fake terminal and fake HTTP service
settings.json            the only settings saved between runs
```

## Run it

Needs Rust (stable), a C++17 compiler, Python 3.10+, Node 20+ and the [Tauri prerequisites](https://v2.tauri.app/start/prerequisites/) (WebKitGTK on Linux).

```sh
pip install -r requirements.txt

# terminal 1: the hub (and optionally the HTTP lookup service)
python3 fakes/fakehub.py            # ws://127.0.0.1:9000/hub
# or the real SignalR server in C# (.NET 8 SDK):
# dotnet run --project fakes/hub-csharp -- --urls http://127.0.0.1:9000
python3 fakes/fakehttp.py           # http://127.0.0.1:9100 (only for the http lookup backend)

# terminal 2: the desktop app
cd apps/desktop && npm install && NEXUSLITE_ID=alice npm run tauri dev

# optional terminal 3: a second instance, to send it remote commands from the first
NEXUSLITE_ID=bob npm run tauri dev

# just the FFI layer: print raw ticks from the fake SDK
cargo run -p feed --bin print_ticks -- --fast --secs 5
```

Edit or replace `rulebooks/toy_rules.xlsx` while it runs (try copying `toy_rules_v2.xlsx` over it) and watch subscriptions change without a restart. Copy `toy_rules_bad.xlsx` over it and the errors are listed while the old rules stay live.

### Failure switches

| Fake | Switch | What it shows |
|---|---|---|
| vendor SDK | `NEXUSLITE_DIE_AFTER_MS=3000` | session dies; the market thread restarts it and re-subscribes with the same corr_ids |
| vendor SDK | `NEXUSLITE_STALL_AFTER_MS=3000` | ticks stop, session up; topics go stale and the feed shows "stalled" |
| vendor SDK | `NEXUSLITE_QUOTA=0` | lookups fail with "quota exceeded"; switch the lookup backend to HTTP |
| fakehub | `--kill-every 10`, or kill and restart it | client reconnects with backoff, re-subscribes and resends everything |
| fakehttp | `--delay-ms`, `--fail-every N`, `--unknown TICKER` | slow, 500s, unknown securities |

## Tests

```sh
cargo test
cargo clippy --all-targets -- -D warnings
```

- Unit tests: `diff()`, rulebook validation, the SignalR wire format, the lookup TTL, settings round trip, remote command format.
- FFI tests (`crates/feed/tests`): every failure switch through the C++ shim and the safe wrapper; the session moving to another thread.
- Fault drills (`crates/engine/tests/drills.rs`) run the engine against the real Python fakes: one tick end to end to the hub, hub restart (reconnect, resubscribe, resend), terminal dies and recovers, stalled feed warning, rulebook v2 diff with no restart, bad rulebook rejected, a remote command switching another instance's lookup backend to HTTP. They skip themselves if Python or `websockets` is missing.
