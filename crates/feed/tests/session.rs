//! Behaviour tests for the fakefeed session through the safe wrapper.
//! Ticks run at 5-15 ms so the suite stays fast.

use std::time::{Duration, Instant};

use feed::{Event, FeedError, Instrument, Options, Session};

const T1: &str = "USSFVF1 TRSO Curncy";
const T2: &str = "USSFVF2 TRSO Curncy";

fn inst(ticker: &str, field: &str, value: &str) -> Instrument {
    Instrument { ticker: ticker.into(), field: field.into(), value: value.into() }
}

fn opts() -> Options {
    Options {
        instruments: vec![
            inst(T1, "LAST_PRICE", "4.213"),
            inst(T2, "LAST_PRICE", "4.305"),
            inst(T1, "PX_YEST_CLOSE", "4.190"),
            inst(T1, "MATURITY", "2031-12-15"),
        ],
        tick_min: Duration::from_millis(5),
        tick_max: Duration::from_millis(15),
        seed: 42,
        ..Options::default()
    }
}

/// Collect events until `pred` matches or `within` passes.
fn wait_for(s: &mut Session, within: Duration, mut pred: impl FnMut(&Event) -> bool) -> Vec<Event> {
    let stop = Instant::now() + within;
    let mut seen = Vec::new();
    while Instant::now() < stop {
        match s.next_event(Duration::from_millis(20)) {
            Ok(ev) => {
                let hit = pred(&ev);
                seen.push(ev);
                if hit {
                    return seen;
                }
            }
            Err(e) => panic!("unexpected error {e}; seen {seen:?}"),
        }
    }
    panic!("condition not met within {within:?}; seen {seen:?}");
}

fn ticks_for(events: &[Event], id: u64) -> Vec<f64> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::Data(t) if t.corr_id == id => Some(t.value),
            _ => None,
        })
        .collect()
}

#[test]
fn session_starts_and_first_tick_is_the_reference_value() {
    let mut s = Session::new(&opts()).unwrap();
    s.subscribe(1, T1, "LAST_PRICE").unwrap();
    let evs = wait_for(&mut s, Duration::from_secs(1), |e| matches!(e, Event::Data(_)));
    assert!(matches!(&evs[0], Event::Status { corr_id: None, result: Ok(()), text, .. } if text == "SessionStarted"));
    assert!(evs.iter().any(|e| matches!(e, Event::Status { corr_id: Some(1), result: Ok(()), .. })));
    assert_eq!(ticks_for(&evs, 1), vec![4.213]);
}

#[test]
fn ticks_random_walk_and_carry_source_timestamps() {
    let mut s = Session::new(&opts()).unwrap();
    s.subscribe(7, T1, "LAST_PRICE").unwrap();
    let mut n = 0;
    let evs = wait_for(&mut s, Duration::from_secs(2), |e| {
        n += matches!(e, Event::Data(_)) as usize;
        n >= 20
    });
    let vals = ticks_for(&evs, 7);
    assert!(vals.iter().any(|v| *v != 4.213), "value never moved: {vals:?}");
    assert!(vals.iter().all(|v| (v - 4.213).abs() < 0.5), "walk drifted too far: {vals:?}");
    let now_ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
    for e in &evs {
        if let Event::Data(t) = e {
            assert!((now_ms - t.ts).abs() < 5_000, "ts {} is not epoch ms", t.ts);
        }
    }
}

#[test]
fn unknown_security_is_reported_async_with_its_corr_id() {
    let mut s = Session::new(&opts()).unwrap();
    s.subscribe(3, "NOPE Curncy", "LAST_PRICE").unwrap();
    wait_for(&mut s, Duration::from_secs(1), |e| {
        matches!(e, Event::Status { corr_id: Some(3), result: Err(FeedError::UnknownSecurity), .. })
    });
}

#[test]
fn text_fields_cannot_stream_but_can_be_looked_up() {
    let mut s = Session::new(&opts()).unwrap();
    s.subscribe(1, T1, "MATURITY").unwrap();
    s.request(2, T1, "MATURITY").unwrap();
    let evs = wait_for(&mut s, Duration::from_secs(1), |e| matches!(e, Event::Response { .. }));
    assert!(evs.iter().any(|e| matches!(e, Event::Status { corr_id: Some(1), result: Err(FeedError::NotNumeric), .. })));
    match evs.last().unwrap() {
        Event::Response { corr_id: 2, result: Ok(l) } => {
            assert_eq!(l.text, "2031-12-15");
            assert_eq!(l.value, None);
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn lookup_returns_fixed_value_and_quota_is_enforced() {
    let mut o = opts();
    o.lookup_quota = Some(1);
    let mut s = Session::new(&o).unwrap();
    s.request(10, T1, "PX_YEST_CLOSE").unwrap();
    s.request(11, T1, "PX_YEST_CLOSE").unwrap();
    let mut responses = Vec::new();
    wait_for(&mut s, Duration::from_secs(1), |e| {
        if let Event::Response { corr_id, result } = e {
            responses.push((*corr_id, result.clone()));
        }
        responses.len() == 2
    });
    assert_eq!(responses[0].0, 10);
    assert_eq!(responses[0].1.as_ref().unwrap().value, Some(4.19));
    assert_eq!(responses[1], (11, Err(FeedError::QuotaExceeded)));
}

#[test]
fn unsubscribe_stops_ticks_for_that_id_only() {
    let mut s = Session::new(&opts()).unwrap();
    s.subscribe(1, T1, "LAST_PRICE").unwrap();
    s.subscribe(2, T2, "LAST_PRICE").unwrap();
    wait_for(&mut s, Duration::from_secs(1), |e| matches!(e, Event::Data(t) if t.corr_id == 1));
    s.unsubscribe(1).unwrap();
    let mut n2 = 0;
    let evs = wait_for(&mut s, Duration::from_secs(2), |e| {
        n2 += matches!(e, Event::Data(t) if t.corr_id == 2) as usize;
        n2 >= 10
    });
    assert!(ticks_for(&evs, 1).is_empty(), "id 1 still ticking after unsubscribe");
    assert_eq!(s.unsubscribe(1), Err(FeedError::NotFound));
}

#[test]
fn duplicate_and_zero_corr_ids_are_rejected() {
    let mut s = Session::new(&opts()).unwrap();
    s.subscribe(5, T1, "LAST_PRICE").unwrap();
    assert_eq!(s.subscribe(5, T2, "LAST_PRICE"), Err(FeedError::DuplicateId));
    assert_eq!(s.subscribe(0, T2, "LAST_PRICE"), Err(FeedError::InvalidArg));
}

#[test]
fn interior_nul_never_reaches_c() {
    let mut s = Session::new(&opts()).unwrap();
    assert_eq!(s.subscribe(1, "bad\0ticker", "LAST_PRICE"), Err(FeedError::InvalidArg));
}

#[test]
fn die_after_reports_termination_once_then_errors() {
    let mut o = opts();
    o.die_after = Some(Duration::from_millis(100));
    let mut s = Session::new(&o).unwrap();
    s.subscribe(1, T1, "LAST_PRICE").unwrap();
    wait_for(&mut s, Duration::from_secs(1), |e| {
        matches!(e, Event::Status { corr_id: None, result: Err(FeedError::SessionDown), .. })
    });
    assert_eq!(s.next_event(Duration::from_millis(10)), Err(FeedError::SessionDown));
    assert_eq!(s.subscribe(2, T2, "LAST_PRICE"), Err(FeedError::SessionDown));
    assert!(FeedError::SessionDown.is_fatal());
}

#[test]
fn stall_stops_ticks_but_session_stays_up() {
    let mut o = opts();
    o.stall_after = Some(Duration::from_millis(100));
    let mut s = Session::new(&o).unwrap();
    s.subscribe(1, T1, "LAST_PRICE").unwrap();
    std::thread::sleep(Duration::from_millis(150));
    // Drain whatever was queued or due before the stall.
    while !matches!(s.next_event(Duration::from_millis(0)).unwrap(), Event::Timeout) {}
    for _ in 0..5 {
        assert_eq!(s.next_event(Duration::from_millis(20)).unwrap(), Event::Timeout);
    }
    // Still alive: lookups keep working.
    s.request(9, T1, "PX_YEST_CLOSE").unwrap();
    assert!(matches!(s.next_event(Duration::from_millis(20)).unwrap(), Event::Response { corr_id: 9, result: Ok(_) }));
}

#[test]
fn next_event_honours_its_timeout() {
    let mut s = Session::new(&opts()).unwrap();
    s.next_event(Duration::ZERO).unwrap(); // SessionStarted
    let t0 = Instant::now();
    assert_eq!(s.next_event(Duration::from_millis(50)).unwrap(), Event::Timeout);
    let took = t0.elapsed();
    assert!(took >= Duration::from_millis(45) && took < Duration::from_millis(500), "{took:?}");
}

#[test]
fn session_can_move_to_another_thread() {
    // Compile-time check that Session: Send, plus a run on a worker thread,
    // which is how the market thread will own it in step 2.
    let mut s = Session::new(&opts()).unwrap();
    s.subscribe(1, T1, "LAST_PRICE").unwrap();
    let got = std::thread::spawn(move || {
        wait_for(&mut s, Duration::from_secs(1), |e| matches!(e, Event::Data(_))).len()
    })
    .join()
    .unwrap();
    assert!(got >= 1);
}

#[test]
fn data_file_parses_numbers_and_strings() {
    let json = r#"{"instruments":[{"ticker":"A","field":"F","value":1.5},{"ticker":"A","field":"M","value":"2030-01-01"}]}"#;
    let v = feed::parse_instruments(json).unwrap();
    assert_eq!(v[0].value, "1.5");
    assert_eq!(v[1].value, "2030-01-01");
}
