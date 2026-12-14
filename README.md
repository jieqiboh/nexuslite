# nexuslite

A small market-data relay in Rust that exercises the patterns of a real trading desktop app: a vendor C API behind a thin FFI layer on a dedicated thread, streaming subscriptions kept in sync with an Excel rulebook by diffing, a WebSocket hub client with reconnect recovery and freshness tracking, a single-publisher lease, remote commands, and a Tauri + React UI where Rust owns all state.

Every outside system is a fake under my control, each with failure switches, so the failure paths can be drilled and tested.

![desktop app](docs/screenshot.png)

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): components, threads, one tick end to end (mermaid diagram)
- [docs/DESIGN.md](docs/DESIGN.md): the design decisions and why
- [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md): a guided tour of the code, from the feed to the UI

## At a glance

```mermaid
flowchart LR
    XL[("Rulebook<br/>(Excel)")]
    FEED["Market feed<br/>(C library)"]
    HTTP["HTTP lookup<br/>service"]
    HUB[("Pub/sub hub<br/>(WebSocket)")]

    subgraph APP["nexuslite instance"]
        direction LR
        FFI["FFI wrapper<br/>+ market thread"]
        RULES["Rules loader<br/>+ subscription diff"]
        LOOK["Lookup client"]
        CACHE[("Value cache")]
        PUB["Publisher<br/>+ lease"]
        HC["Hub client"]
        UI["Desktop UI<br/>(Tauri + React)"]
    end

    FEED -- ticks --> FFI
    XL -- reload --> RULES
    RULES -- subscribe / unsubscribe --> FFI
    FFI -- latest values --> CACHE
    HTTP --> LOOK
    LOOK -- snapshots --> CACHE
    CACHE -- changed --> PUB
    PUB -- publish --> HC
    HC <--> HUB
    HC -- other publishers' values --> CACHE
    CACHE --> UI
    UI -- commands --> PUB
```

Inputs come in on the left, everything meets in the value cache, and only the publisher sends to the hub.

## Layout

```
fakefeed/                C library standing in for a vendor terminal API
crates/feed/             the only crate with `unsafe`: safe Session over fakefeed
crates/engine/           market thread, subscription manager, cache, rules, lookups,
                         hub client, publisher + lease, remote commands
crates/cli/              `nexuslite`: headless runner that prints a status table
apps/desktop/            Tauri v2 app (src-tauri/) + React/TypeScript UI (src/)
fakes/fakehub.py         WebSocket JSON hub, last value per topic (Python)
fakes/fakehttp.py        snapshot-only reference data service (Python, stdlib)
tools/make_rulebooks.py  generates the example rulebooks
rulebooks/               toy_rules.xlsx, toy_rules_v2.xlsx (one row added, one removed), toy_rules_bad.xlsx
data/data.json           tickers and values shared by the fake terminal and fake HTTP service
settings.json            the only settings saved between runs
```

## Run it

Needs Rust (stable), a C compiler, Python 3.10+ and, for the desktop app, Node 20+ and the [Tauri prerequisites](https://v2.tauri.app/start/prerequisites/) (WebKitGTK on Linux).

```sh
pip install -r requirements.txt

# terminal 1: the hub (and optionally the HTTP lookup service)
python3 fakes/fakehub.py            # ws://127.0.0.1:9000/hub
python3 fakes/fakehttp.py           # http://127.0.0.1:9100 (only for the http lookup backend)

# terminal 2 and 3: two instances; one becomes publisher, the other stands by
cargo run --bin nexuslite -- --id alice --fast
cargo run --bin nexuslite -- --id bob --fast

# or the desktop app
cd apps/desktop && npm install && NEXUSLITE_ID=carol npm run tauri dev
```

Edit or replace `rulebooks/toy_rules.xlsx` while it runs (try copying `toy_rules_v2.xlsx` over it) and watch subscriptions change without a restart. Copy `toy_rules_bad.xlsx` over it and the errors are listed while the old rules stay live.

### Failure switches

| Fake | Switch | What it shows |
|---|---|---|
| fakefeed | `nexuslite --die-after-ms 3000` | session dies; market thread restarts it and re-subscribes with the same corr_ids |
| fakefeed | `nexuslite --stall-after-ms 3000` | ticks stop, session up; topics go stale and the feed shows "stalled" |
| fakefeed | `nexuslite --quota 0` | lookups fail with "quota exceeded"; old snapshot values kept |
| fakehub | `--kill-every 10`, or kill and restart it | client reconnects with backoff, re-subscribes, re-claims the lease and resends everything |
| fakehub | `--delay __PUBLISHER=500` | slow lease replies |
| fakehttp | `--delay-ms`, `--fail-every N`, `--unknown TICKER` | slow, 500s, unknown securities |

## Tests

```sh
cargo test                                   # 52 tests
cargo clippy --all-targets -- -D warnings
```

- Unit tests: `diff()`, the formula parser (precedence, "missing input means skip", divide by zero), rulebook validation, the coalescing channel, the lease state machine (takeover against an in-flight heartbeat, simultaneous claims), the lookup TTL, settings round trip.
- FFI tests (`crates/feed/tests`): every C failure switch through the safe wrapper; the session moving to another thread.
- Fault drills (`crates/engine/tests/drills.rs`) run the engine against the real Python fakes: one tick end to end to the hub, hub restart (reconnect + re-claim + resend), terminal dies and recovers, stalled feed warning, rulebook v2 diff with no restart, bad rulebook rejected, two instances with takeover and failover, remote command switching the lookup backend to HTTP. They skip themselves if Python or `websockets` is missing.

## Build order

1. Fake C feed + FFI wrapper; print ticks (`cargo run --bin print_ticks -- --fast`)
2. Market thread + coalescing channel into the value cache
3. Fake hub + WebSocket client with reconnect
4. Rules struct + loader (validate, swap); publisher with placeholders and the timed cycle
5. Diff-based subscription changes when the rulebook changes
6. Tauri UI and events
7. Single-publisher rule with lease
8. Remote commands, HTTP lookup backend toggle
