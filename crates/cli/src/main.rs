//! nexuslite [--settings settings.json] [--id NAME] [--fast]
//!           [--die-after-ms N] [--stall-after-ms N] [--quota N] [--quiet]
//!
//! Runs the engine without a UI and prints a status table every second.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use engine::market::FeedState;
use engine::settings::Settings;
use engine::{Engine, EngineConfig};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut settings_path = PathBuf::from("settings.json");
    let mut id = format!("cli-{}", std::process::id());
    let (mut fast, mut quiet) = (false, false);
    let (mut die_after, mut stall_after, mut quota) = (None, None, None);
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let mut val = || args.next().ok_or_else(|| format!("{a} needs a value"));
        match a.as_str() {
            "--settings" => settings_path = PathBuf::from(val()?),
            "--id" => id = val()?,
            "--fast" => fast = true,
            "--quiet" => quiet = true,
            "--die-after-ms" => die_after = Some(Duration::from_millis(val()?.parse()?)),
            "--stall-after-ms" => stall_after = Some(Duration::from_millis(val()?.parse()?)),
            "--quota" => quota = Some(val()?.parse()?),
            "-h" | "--help" => {
                println!("{}", include_str!("main.rs").lines().take(4).collect::<Vec<_>>().join("\n"));
                return Ok(());
            }
            other => return Err(format!("unknown argument {other}").into()),
        }
    }

    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .with_writer(std::io::stderr)
        .init();

    let settings = if settings_path.exists() { Settings::load(&settings_path)? } else { Settings::default() };
    let instruments = feed::load_instruments(&settings.data_path)?;
    let mut cfg = EngineConfig::new(settings, id);
    cfg.settings_path = Some(settings_path);
    cfg.feed = Some(Arc::new(move |attempt| {
        let mut o = feed::Options { instruments: instruments.clone(), lookup_quota: quota, ..Default::default() };
        if fast {
            o.tick_min = Duration::from_millis(100);
            o.tick_max = Duration::from_millis(300);
        }
        // Failure switches only apply to the first session, so restarts recover.
        if attempt == 0 {
            o.die_after = die_after;
            o.stall_after = stall_after;
        }
        o
    }));

    let rt = tokio::runtime::Runtime::new()?;
    rt.block_on(async move {
        let engine = Engine::start(cfg)?;
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => break,
                _ = tick.tick() => if !quiet { print_status(&engine) },
            }
        }
        engine.shutdown();
        Ok::<_, Box<dyn std::error::Error>>(())
    })
}

fn print_status(engine: &Engine) {
    let s = engine.snapshot();
    let feed = match &s.feed {
        FeedState::Starting => "starting".to_string(),
        FeedState::Up { .. } if s.feed_stalled => "UP but STALLED (no fresh ticks)".to_string(),
        FeedState::Up { .. } => "up".to_string(),
        FeedState::Down { reason, restarts, .. } => format!("DOWN ({reason}, restarts {restarts})"),
    };
    let hub = serde_json::to_value(&s.hub).ok().and_then(|v| v["state"].as_str().map(String::from)).unwrap_or_default();
    let role = if s.publisher.is_publisher { "PUBLISHER".to_string() } else { format!("standby (owner {})", s.publisher.owner.as_deref().unwrap_or("none")) };
    println!(
        "\n[{}] feed {} | hub {} | {} epoch {} | sent {} | rules {}m/{}r{} | lookups via {:?}",
        s.me,
        feed,
        hub,
        role,
        s.publisher.epoch,
        s.publisher.sent,
        s.rules.mappings,
        s.rules.recipes,
        if s.rules.errors.is_empty() { String::new() } else { format!(" ({} errors)", s.rules.errors.len()) },
        s.lookup_backend,
    );
    for t in &s.topics {
        println!("  {:<22} {:>9.3}  {:>6} ms  {:?}{}", t.topic.as_str(), t.value, t.age_ms, t.source, if t.stale { "  STALE" } else { "" });
    }
    for b in &s.built {
        println!("  {:<22} {:>9.3}  built", b.topic.as_str(), b.value);
    }
    for e in s.rules.errors.iter().take(5) {
        println!("  rulebook: {e}");
    }
}
