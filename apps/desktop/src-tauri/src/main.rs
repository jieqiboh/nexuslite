//! Tauri shell around the engine.
//!
//! Rust owns all state. The UI calls thin typed commands and listens for a
//! payload-less "changed" event, then refetches a snapshot. Events are
//! throttled to 10 per second, plus one per second so ages keep moving.

#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use engine::commands::Command;
use engine::settings::{LookupBackendKind, Settings};
use engine::{Engine, EngineConfig, Snapshot};
use tauri::{Emitter, Manager, State};

struct AppState(Arc<Engine>);

#[tauri::command]
fn get_snapshot(state: State<'_, AppState>) -> Snapshot {
    state.0.snapshot()
}

#[tauri::command]
fn set_lookup_backend(state: State<'_, AppState>, backend: LookupBackendKind) {
    state.0.set_lookup_backend(backend);
}

#[tauri::command]
fn reload_rules(state: State<'_, AppState>) -> Result<(), Vec<String>> {
    state.0.reload_rules()
}

#[tauri::command]
fn send_command(state: State<'_, AppState>, target: String, command: Command) -> Result<(), String> {
    state.0.send_command(&target, command)
}

/// Find settings.json: $NEXUSLITE_SETTINGS, else the nearest one walking up
/// from the current directory (so `npm run tauri dev` finds the repo's file).
fn settings_path() -> PathBuf {
    if let Ok(p) = std::env::var("NEXUSLITE_SETTINGS") {
        return PathBuf::from(p);
    }
    let cwd = std::env::current_dir().unwrap_or_default();
    cwd.ancestors().map(|d| d.join("settings.json")).find(|p| p.exists()).unwrap_or_else(|| cwd.join("settings.json"))
}

/// Make relative paths in settings relative to the settings file's folder.
fn resolve(base: &Path, p: &str) -> String {
    let path = Path::new(p);
    if path.is_absolute() { p.to_string() } else { base.join(path).display().to_string() }
}

fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    tauri::Builder::default()
        .setup(|app| {
            let path = settings_path();
            let mut settings = if path.exists() { Settings::load(&path)? } else { Settings::default() };
            let base = path.parent().map(Path::to_path_buf).unwrap_or_default();
            settings.workbook_path = resolve(&base, &settings.workbook_path);
            settings.data_path = resolve(&base, &settings.data_path);
            let id = std::env::var("NEXUSLITE_ID").unwrap_or_else(|_| format!("desktop-{}", std::process::id()));

            // Failure switches for the fake feed, applied to the first session only.
            let env_ms = |k: &str| std::env::var(k).ok().and_then(|v| v.parse::<u64>().ok()).map(Duration::from_millis);
            let (die, stall) = (env_ms("NEXUSLITE_DIE_AFTER_MS"), env_ms("NEXUSLITE_STALL_AFTER_MS"));
            let quota = std::env::var("NEXUSLITE_QUOTA").ok().and_then(|v| v.parse::<u32>().ok());
            let instruments = feed::load_instruments(&settings.data_path)?;

            let mut cfg = EngineConfig::new(settings, id);
            cfg.settings_path = Some(path);
            cfg.feed = Some(Arc::new(move |attempt| feed::Options {
                instruments: instruments.clone(),
                die_after: if attempt == 0 { die } else { None },
                stall_after: if attempt == 0 { stall } else { None },
                lookup_quota: quota,
                ..feed::Options::default()
            }));
            let engine = tauri::async_runtime::block_on(async { Engine::start(cfg) })?;
            let engine = Arc::new(engine);
            app.manage(AppState(engine.clone()));

            // Forward "something changed" to the UI, throttled.
            let handle = app.handle().clone();
            tauri::async_runtime::spawn(async move {
                let mut changed = engine.changed();
                let mut beat = tokio::time::interval(Duration::from_secs(1));
                loop {
                    tokio::select! {
                        r = changed.changed() => if r.is_err() { break },
                        _ = beat.tick() => {},
                    }
                    let _ = handle.emit("changed", ());
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            });
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![get_snapshot, set_lookup_backend, reload_rules, send_command])
        .on_window_event(|window, event| {
            if let tauri::WindowEvent::Destroyed = event {
                if let Some(s) = window.app_handle().try_state::<AppState>() {
                    s.0.shutdown();
                }
            }
        })
        .run(tauri::generate_context!())
        .expect("error while running nexuslite");
}
