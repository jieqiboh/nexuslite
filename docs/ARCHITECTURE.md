# Architecture

nexuslite is a small desktop app for configuring and publishing market data. A fake vendor SDK (C++, behind a thin C++ shim with a C ABI) streams prices; the app maps them to hub topics using an Excel rulebook and publishes them to a SignalR hub. Other instances can send it remote commands through the hub.

Every outside system is a fake under my control, with failure switches for drills.

![desktop app](screenshot.png)

## Components

```mermaid
flowchart LR
    subgraph EXT["Outside systems (all fake)"]
        SDK["Vendor SDK (C++)<br/>vendor.cpp"]
        SHIM["Thin C++ shim<br/>shim.cpp: C ABI, catches exceptions"]
        FH["fakehttp<br/>snapshots only (Python)"]
        HUB["fakehub<br/>SignalR hub: Python fake or<br/>real ASP.NET Core (C#)<br/>last value per topic"]
        XL["Excel rulebook<br/>Market sheet"]
        SET["settings.json"]
    end

    subgraph CONN["Connectors"]
        FFI["feed crate<br/>unsafe FFI, copy + free"]
        MT["Market data thread<br/>std::thread owns the session"]
        WS["SignalR client<br/>handshake, reconnect, backoff,<br/>freshness, system topics"]
        LOAD["Rulebook loader<br/>parse, validate, then swap"]
    end

    subgraph LOGIC["Logic"]
        SM["Subscription manager<br/>corr_id table, pure diff()"]
        LC["Lookup client<br/>one trait, two backends, TTL"]
        CMD["Remote commands<br/>__CMD handler"]
    end

    subgraph MEM["Memory"]
        VC["Value cache<br/>RwLock&lt;HashMap&lt;Topic, CacheEntry&gt;&gt;"]
        RULES["Rules<br/>watch::channel&lt;Arc&lt;Rules&gt;&gt;"]
    end

    P["Publisher<br/>only sender to the hub<br/>last-sent map"]

    subgraph UI["Screen"]
        TAURI["Typed Tauri commands + events"]
        REACT["React UI"]
    end

    SDK <--> SHIM
    SHIM <-->|"C ABI"| FFI
    FFI <--> MT
    MT -->|"ticks"| SM
    SM -->|"subscribe / unsubscribe"| MT
    LC -->|"lookups"| MT
    FH -->|"snapshots"| LC
    XL --> LOAD
    SET --> LOAD
    LOAD -->|"validated rules (swap)"| RULES
    RULES -->|"stream rows"| SM
    RULES -->|"snapshot rows"| LC
    SM -->|"Live"| VC
    LC -->|"Snapshot"| VC
    WS -->|"Remote (others' values)"| VC
    VC -->|"changed (mpsc)"| P
    P -->|"publish"| WS
    WS -->|"__CMD"| CMD
    CMD -->|"reload, backend, resubscribe"| LOAD
    WS <-->|"SignalR records over WebSocket"| HUB
    VC -->|"snapshot"| TAURI
    TAURI -->|"reload, backend toggle, send command"| LC
    TAURI <-->|"invoke / changed event"| REACT
```

## Threads and tasks

| What | Runs on | Talks through |
|---|---|---|
| Market data thread | its own `std::thread` (the vendor session is not thread-safe) | `std::sync::mpsc` commands in; `tokio::mpsc` ticks and events out; `watch<FeedState>` |
| Subscription manager | Tokio task | tick channel, `watch<Arc<Rules>>`, market events |
| Lookup client | Tokio task | `watch<Arc<Rules>>`, oneshot replies from the market thread, HTTP |
| Rulebook watcher | Tokio task | polls mtime and size, swaps into `watch<Arc<Rules>>` |
| SignalR client | Tokio task | WebSocket; `watch<HubState>`; system topics to an mpsc |
| Publisher | Tokio task | cache "changed" mpsc, hub state, rules |
| System router | Tokio task | runs `__CMD` remote commands addressed to this instance |

## One tick, end to end

1. The vendor SDK produces a `fakevendor::Event` for `MKT.USSFVF1 = 4.220`, `corr_id = 1`, with a source timestamp. The shim copies it into a heap `ff_event`.
2. The market thread copies that into a Rust `Tick`, frees the C event (in a drop guard), and sends the tick to the manager.
3. The manager maps `1 -> MKT.USSFVF1` and writes `{4.220, ts, Live}` to the cache.
4. The cache sends `MKT.USSFVF1` on the "changed" channel.
5. The publisher sees `4.220 != 4.213` in its last-sent map and sends `{"type":1,"target":"Publish","arguments":["MKT.USSFVF1",4.22,ts]}` to the hub.

## What survives a restart

Only the Excel rulebook and `settings.json`. Everything else is rebuilt.
