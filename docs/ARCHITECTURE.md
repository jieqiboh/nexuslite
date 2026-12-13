# Architecture

nexuslite is a small market-data relay. A fake vendor terminal (a C library) streams prices; the app maps them to hub topics using an Excel rulebook, builds derived values from formulas, and publishes everything to a WebSocket hub. Several instances can run at once; a lease makes sure only one publishes.

Every outside system is a fake under my control, with failure switches for drills.

![desktop app](screenshot.png)

## Components

```mermaid
flowchart LR
    subgraph EXT["Outside systems (all fake)"]
        FF["fakefeed<br/>C library"]
        FH["fakehttp<br/>snapshots only (Python)"]
        HUB["fakehub<br/>WebSocket JSON hub (Python)<br/>last value per topic"]
        XL["Excel rulebook<br/>Market + Composer sheets"]
        SET["settings.json"]
    end

    subgraph CONN["Connectors"]
        FFI["feed crate<br/>unsafe FFI, copy + free"]
        MT["Market thread<br/>std::thread owns the session"]
        WS["Hub client<br/>reconnect, backoff,<br/>freshness, system topics"]
        LOAD["Rulebook loader<br/>parse, validate, then swap"]
    end

    subgraph LOGIC["Logic"]
        SM["Subscription manager<br/>corr_id table, pure diff()"]
        LC["Lookup client<br/>one trait, two backends, TTL"]
    end

    subgraph MEM["Memory"]
        VC["Value cache<br/>RwLock&lt;HashMap&lt;Topic, CacheEntry&gt;&gt;"]
        RULES["Rules<br/>watch::channel&lt;Arc&lt;Rules&gt;&gt;"]
    end

    subgraph PUB["Publishing"]
        P["Publisher<br/>only sender to the hub<br/>last-sent map, lease"]
    end

    subgraph UI["Screen"]
        TAURI["Tauri commands + events"]
        REACT["React UI"]
    end

    FF <-->|"ticks + answers"| FFI
    FFI <--> MT
    MT -->|"ticks (coalescing channel)"| SM
    SM -->|"subscribe / unsubscribe"| MT
    LC -->|"lookups"| MT
    FH -->|"snapshots"| LC
    XL --> LOAD
    SET --> LOAD
    LOAD -->|"validated rules (swap)"| RULES
    RULES -->|"stream rows"| SM
    RULES -->|"snapshot rows"| LC
    RULES -->|"formulas"| P
    SM -->|"Live"| VC
    LC -->|"Snapshot"| VC
    WS -->|"Remote (others' values)"| VC
    VC -->|"changed (mpsc)"| P
    P -->|"publish"| WS
    WS -->|"__PUBLISHER"| P
    WS <-->|"JSON frames"| HUB
    VC -->|"snapshot"| TAURI
    P -->|"status"| TAURI
    TAURI -->|"become publisher, toggles"| P
    TAURI <-->|"invoke / changed event"| REACT
```

## Threads and tasks

| What | Runs on | Talks through |
|---|---|---|
| Market thread | its own `std::thread` (the C session is not thread-safe) | `std::sync::mpsc` commands in; coalescing channel and `tokio::mpsc` events out; `watch<FeedState>` |
| Subscription manager | Tokio task | coalescing channel, `watch<Arc<Rules>>`, market events |
| Lookup client | Tokio task | `watch<Arc<Rules>>`, oneshot replies from the market thread, HTTP |
| Rulebook watcher | Tokio task | polls mtime and size, swaps into `watch<Arc<Rules>>` |
| Hub client | Tokio task | WebSocket; `watch<HubState>`; system topics to an mpsc |
| Publisher | Tokio task | cache "changed" mpsc, interval timer, lease messages, commands |
| System router | Tokio task | splits `__PUBLISHER` to the publisher and `__CMD` to the command handler |

## One tick, end to end

1. fakefeed emits `MKT.USSFVF1 = 4.220` for `corr_id = 1` with a source timestamp.
2. The market thread copies the event out of C, frees it, and pushes the `Tick` into the coalescing channel (latest per corr_id; never blocks).
3. The manager maps `1 -> MKT.USSFVF1` and writes `{4.220, ts, Live}` to the cache.
4. The cache sends `MKT.USSFVF1` on the "changed" channel.
5. The publisher (if it holds the lease) sees `4.220 != 4.213` in its last-sent map and publishes it.
6. On the next 5 s cycle it evaluates `CALC.SPREAD = {{MKT.USSFVF2}} - {{MKT.USSFVF1}} = 0.085`, which differs from the last sent `0.092`, so it publishes that too. If an input is missing, or the result isn't finite, it skips.

## What survives a restart

Only the Excel rulebook and `settings.json`. Everything else is rebuilt.
