# nexuslite

A small market-data relay that exercises the same patterns as a real trading desktop app, with every outside system replaced by a fake under my control. The build plan lives outside this repo.

## Status

| Step | What | State |
|---|---|---|
| 1 | Fake C feed + FFI wrapper; print ticks | done |
| 2 | Market thread + channel into the value cache | next |
| 3 | Fake hub + WebSocket client with reconnect | |
| 4 | Rules struct + loader; publisher with placeholders and timed cycle | |
| 5 | Diff-based subscription changes when the rulebook changes | |
| 6 | Tauri UI and events | |
| 7 | Single-publisher rule with lease | |
| 8 | Stretch: remote commands, HTTP backend toggle | |

## Layout

```
fakefeed/            C library standing in for a vendor terminal API
  fakefeed.h           opaque session, async subscribe/request, next_event(timeout) pump
  fakefeed.c           random-walk ticks, fixed lookups, failure switches
crates/feed/         the only crate with `unsafe`
  build.rs             compiles fakefeed.c with the `cc` crate (-Wall -Wextra -Werror)
  src/ffi.rs           raw extern "C" declarations
  src/lib.rs           safe Session, Event, Tick; copies and frees C buffers
  src/error.rs         C return codes as a Rust enum
  src/bin/print_ticks.rs   step 1 demo
  tests/session.rs     behaviour tests, including the failure switches
data/data.json       tickers and values (shared later with the fake HTTP service)
```

## Run

```sh
cargo run --bin print_ticks -- --fast --secs 5
cargo run --bin print_ticks -- --fast --quota 1            # second lookup fails
cargo run --bin print_ticks -- --fast --die-after-ms 1500  # session dies
cargo run --bin print_ticks -- --fast --stall-after-ms 1500 # ticks stop, session stays up
cargo test
```

## FFI rules (step 1)

- Strings to C are `CString`s that outlive the call; C copies anything it keeps.
- Every event from C is copied into owned Rust values, then freed once by a drop guard, even if copying panics.
- The session pointer is freed once, in `Drop`.
- The C session is not thread-safe but has no thread affinity, so `Session` is `Send` but not `Sync`, and every method takes `&mut self`. Step 2 moves it onto one dedicated thread.
- Timestamps are source time (stamped by the feed), Unix epoch milliseconds.
