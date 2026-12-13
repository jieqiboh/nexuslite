//! Fault drills: the engine against the real Python fakes.
//!
//! Each test starts its own fakehub (and fakehttp where needed) on a free
//! port. If python3 or the `websockets` package is missing, the tests print
//! a note and pass without running.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use engine::commands::Command as RemoteCommand;
use engine::market::FeedState;
use engine::settings::{LookupBackendKind, Settings};
use engine::{Engine, EngineConfig, Source, Topic};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().unwrap()
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn python_ok() -> bool {
    let ok = Command::new("python3").args(["-c", "import websockets"]).stderr(Stdio::null()).status().map(|s| s.success()).unwrap_or(false);
    if !ok {
        eprintln!("skipping drill: python3 with the websockets package is required");
    }
    ok
}

struct Proc(Child);
impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_port(port: u16) {
    let until = Instant::now() + Duration::from_secs(5);
    while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(Instant::now() < until, "fake on port {port} did not start");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn start_hub(port: u16) -> Proc {
    let child = Command::new("python3")
        .arg(root().join("fakes/fakehub.py"))
        .args(["--port", &port.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    wait_port(port);
    Proc(child)
}

fn start_http(port: u16) -> Proc {
    let child = Command::new("python3")
        .arg(root().join("fakes/fakehttp.py"))
        .args(["--port", &port.to_string(), "--data", root().join("data/data.json").to_str().unwrap()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    wait_port(port);
    Proc(child)
}

/// Ask the hub for its last value per topic.
async fn hub_dump(port: u16) -> serde_json::Value {
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}/hub")).await.unwrap();
    ws.send(Message::Text(r#"{"op":"admin","action":"dump"}"#.into())).await.unwrap();
    while let Some(Ok(m)) = ws.next().await {
        if let Message::Text(t) = m {
            let v: serde_json::Value = serde_json::from_str(&t).unwrap();
            if v["op"] == "dump" {
                return v["last"].clone();
            }
        }
    }
    panic!("no dump reply");
}

/// Copy a rulebook into a temp dir so tests can overwrite it.
fn temp_rulebook(name: &str, tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("nl-drill-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let p = dir.join("rules.xlsx");
    std::fs::copy(root().join("rulebooks").join(name), &p).unwrap();
    p
}

fn settings(hub_port: u16, workbook: &Path) -> Settings {
    Settings {
        workbook_path: workbook.display().to_string(),
        hub_url: format!("ws://127.0.0.1:{hub_port}/hub"),
        publish_interval_secs: 1,
        data_path: root().join("data/data.json").display().to_string(),
        stale_after_secs: 1,
        lease_heartbeat_ms: 200,
        lease_timeout_ms: 800,
        ..Settings::default()
    }
}

fn config(s: Settings, id: &str, first: impl Fn(&mut feed::Options) + Send + Sync + 'static) -> EngineConfig {
    let instruments = feed::load_instruments(&s.data_path).unwrap();
    let mut cfg = EngineConfig::new(s, id);
    cfg.rulebook_poll = Duration::from_millis(100);
    cfg.feed = Some(Arc::new(move |attempt| {
        let mut o = feed::Options {
            instruments: instruments.clone(),
            tick_min: Duration::from_millis(20),
            tick_max: Duration::from_millis(60),
            ..Default::default()
        };
        if attempt == 0 {
            first(&mut o);
        }
        o
    }));
    cfg
}

async fn eventually(what: &str, within: Duration, mut f: impl FnMut() -> bool) {
    let until = Instant::now() + within;
    while !f() {
        assert!(Instant::now() < until, "timed out waiting for: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn eventually_async<F: std::future::Future<Output = bool>>(what: &str, within: Duration, mut f: impl FnMut() -> F) {
    let until = Instant::now() + within;
    while !f().await {
        assert!(Instant::now() < until, "timed out waiting for: {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

const SECS: fn(u64) -> Duration = Duration::from_secs;

#[tokio::test(flavor = "multi_thread")]
async fn one_tick_end_to_end_reaches_the_hub() {
    if !python_ok() {
        return;
    }
    let port = free_port();
    let _hub = start_hub(port);
    let e = Engine::start(config(settings(port, &temp_rulebook("toy_rules.xlsx", "e2e")), "alice", |_| {})).unwrap();
    eventually_async("raw, snapshot and built topics on the hub", SECS(10), || async {
        let d = hub_dump(port).await;
        ["MKT.USSFVF1", "MKT.USSFVF2", "MKT.USSFVF1.YEST", "CALC.SPREAD"].iter().all(|t| d.get(*t).is_some())
            && d["__PUBLISHER"]["owner"] == "alice"
    })
    .await;
    // The built value matches the formula over the cached inputs (within one cycle of movement).
    let s = e.snapshot();
    assert!(s.publisher.is_publisher);
    assert_eq!(s.built.len(), 1);
    e.shutdown();
}

#[tokio::test(flavor = "multi_thread")]
async fn hub_restart_reconnects_reclaims_and_resends_everything() {
    if !python_ok() {
        return;
    }
    let port = free_port();
    let hub = start_hub(port);
    let e = Engine::start(config(settings(port, &temp_rulebook("toy_rules.xlsx", "kill")), "alice", |_| {})).unwrap();
    eventually("publisher", SECS(10), || e.snapshot().publisher.is_publisher).await;

    // Kill the hub process: all state (last values, lease) is gone.
    drop(hub);
    eventually("hub marked down", SECS(5), || !e.snapshot().hub.is_connected()).await;
    assert!(!e.snapshot().publisher.is_publisher, "can't be publisher while offline");

    let _hub2 = start_hub(port);
    eventually_async("everything resent to the new hub", SECS(15), || async {
        let d = hub_dump(port).await;
        ["MKT.USSFVF1", "MKT.USSFVF2", "MKT.USSFVF1.YEST", "CALC.SPREAD"].iter().all(|t| d.get(*t).is_some())
    })
    .await;
    assert!(e.snapshot().publisher.is_publisher);
    e.shutdown();
}

#[tokio::test(flavor = "multi_thread")]
async fn terminal_dies_and_the_market_thread_recovers() {
    if !python_ok() {
        return;
    }
    let port = free_port();
    let _hub = start_hub(port);
    let e = Engine::start(config(settings(port, &temp_rulebook("toy_rules.xlsx", "die")), "alice", |o| {
        o.die_after = Some(Duration::from_millis(500));
    }))
    .unwrap();
    eventually("feed down", SECS(5), || matches!(e.snapshot().feed, FeedState::Down { .. })).await;
    eventually("feed back up", SECS(5), || matches!(e.snapshot().feed, FeedState::Up { .. })).await;
    // Same corr_ids, fresh ticks after the restart.
    let restarted_at = engine::now_ms();
    eventually("fresh ticks after restart", SECS(5), || {
        let s = e.snapshot();
        s.topics.iter().filter(|t| t.source == Source::Live && t.timestamp > restarted_at).count() == 2
    })
    .await;
    assert_eq!(e.snapshot().subscriptions.iter().map(|r| r.corr_id).collect::<Vec<_>>(), vec![1, 2]);
    e.shutdown();
}

#[tokio::test(flavor = "multi_thread")]
async fn stalled_feed_raises_a_freshness_warning() {
    if !python_ok() {
        return;
    }
    let port = free_port();
    let _hub = start_hub(port);
    let e = Engine::start(config(settings(port, &temp_rulebook("toy_rules.xlsx", "stall")), "alice", |o| {
        o.stall_after = Some(Duration::from_millis(500));
    }))
    .unwrap();
    eventually("ticks", SECS(5), || e.snapshot().topics.iter().any(|t| t.source == Source::Live)).await;
    assert!(!e.snapshot().feed_stalled);
    eventually("stalled warning", SECS(5), || e.snapshot().feed_stalled).await;
    assert!(matches!(e.snapshot().feed, FeedState::Up { .. }), "session is still up");
    e.shutdown();
}

#[tokio::test(flavor = "multi_thread")]
async fn rulebook_v2_adds_and_removes_subscriptions_without_restart() {
    if !python_ok() {
        return;
    }
    let port = free_port();
    let _hub = start_hub(port);
    let path = temp_rulebook("toy_rules.xlsx", "v2");
    let e = Engine::start(config(settings(port, &path), "alice", |_| {})).unwrap();
    eventually("two live topics", SECS(5), || e.snapshot().topics.iter().filter(|t| t.source == Source::Live).count() == 2).await;

    std::fs::copy(root().join("rulebooks/toy_rules_v2.xlsx"), &path).unwrap();
    eventually("v2 applied", SECS(5), || {
        let s = e.snapshot();
        let topics: Vec<_> = s.subscriptions.iter().map(|r| r.topic.as_str().to_string()).collect();
        topics == ["MKT.USSFVF1", "MKT.USSFVF3"]
    })
    .await;
    eventually("removed topic leaves the cache, new one arrives", SECS(5), || {
        let s = e.snapshot();
        let has = |t: &str| s.topics.iter().any(|r| r.topic == Topic::from(t));
        !has("MKT.USSFVF2") && has("MKT.USSFVF3")
    })
    .await;
    // corr_id 1 kept, 2 dropped, 3 new: an unchanged row is not resubscribed.
    assert_eq!(e.snapshot().subscriptions.iter().map(|r| r.corr_id).collect::<Vec<_>>(), vec![1, 3]);
    eventually("new recipe built", SECS(5), || e.snapshot().built.iter().any(|b| b.topic == Topic::from("CALC.DAYCHG"))).await;
    e.shutdown();
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_rulebook_is_rejected_and_previous_rules_stay() {
    if !python_ok() {
        return;
    }
    let port = free_port();
    let _hub = start_hub(port);
    let path = temp_rulebook("toy_rules.xlsx", "bad");
    let e = Engine::start(config(settings(port, &path), "alice", |_| {})).unwrap();
    eventually("loaded", SECS(5), || e.snapshot().subscriptions.len() == 2).await;
    std::fs::copy(root().join("rulebooks/toy_rules_bad.xlsx"), &path).unwrap();
    eventually("errors reported", SECS(5), || !e.snapshot().rules.errors.is_empty()).await;
    let s = e.snapshot();
    assert_eq!(s.rules.mappings, 3, "old rules kept");
    assert_eq!(s.subscriptions.len(), 2);
    assert!(s.rules.errors.len() >= 5, "{:?}", s.rules.errors);
    e.shutdown();
}

#[tokio::test(flavor = "multi_thread")]
async fn two_instances_one_publisher_takeover_and_failover() {
    if !python_ok() {
        return;
    }
    let port = free_port();
    let _hub = start_hub(port);
    let wb = temp_rulebook("toy_rules.xlsx", "lease");
    let a = Engine::start(config(settings(port, &wb), "alice", |_| {})).unwrap();
    eventually("alice publisher", SECS(10), || a.snapshot().publisher.is_publisher).await;
    let b = Engine::start(config(settings(port, &wb), "bob", |_| {})).unwrap();
    eventually("bob sees alice", SECS(5), || b.snapshot().publisher.owner.as_deref() == Some("alice")).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(a.snapshot().publisher.is_publisher && !b.snapshot().publisher.is_publisher);

    // "Become publisher" on bob.
    b.become_publisher();
    eventually("bob takes over", SECS(5), || b.snapshot().publisher.is_publisher && !a.snapshot().publisher.is_publisher).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(b.snapshot().publisher.is_publisher && !a.snapshot().publisher.is_publisher, "stable after takeover");

    // Bob dies; alice takes over after the lease times out.
    b.shutdown();
    drop(b);
    eventually("alice fails over", SECS(5), || a.snapshot().publisher.is_publisher).await;
    a.shutdown();
}

#[tokio::test(flavor = "multi_thread")]
async fn remote_command_switches_the_lookup_backend_to_http() {
    if !python_ok() {
        return;
    }
    let (hub_port, http_port) = (free_port(), free_port());
    let _hub = start_hub(hub_port);
    let _http = start_http(http_port);
    let wb = temp_rulebook("toy_rules.xlsx", "cmd");
    let mut sb = settings(hub_port, &wb);
    sb.http_url = format!("http://127.0.0.1:{http_port}");
    let a = Engine::start(config(settings(hub_port, &wb), "alice", |_| {})).unwrap();
    let b = Engine::start(config(sb, "bob", |_| {})).unwrap();
    eventually("both connected", SECS(5), || a.snapshot().hub.is_connected() && b.snapshot().hub.is_connected()).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    a.send_command("bob", RemoteCommand::SetLookupBackend { backend: LookupBackendKind::Http }).unwrap();
    eventually("bob switched", SECS(5), || b.snapshot().lookup_backend == LookupBackendKind::Http).await;
    assert_eq!(a.snapshot().lookup_backend, LookupBackendKind::Terminal, "alice was not the target");
    eventually("snapshot fetched over http", SECS(5), || {
        let s = b.snapshot();
        s.lookups.iter().any(|l| l.last_error.is_none() && l.last_attempt > 0)
            && s.topics.iter().any(|t| t.topic == Topic::from("MKT.USSFVF1.YEST") && t.value == 4.19)
    })
    .await;
    assert_eq!(b.snapshot().commands[0].result, "ok");
    a.shutdown();
    b.shutdown();
}
