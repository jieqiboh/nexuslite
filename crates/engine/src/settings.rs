//! `settings.json`: the only state saved between runs besides the rulebook.

use std::path::Path;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LookupBackendKind {
    Terminal,
    Http,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub workbook_path: String,
    pub hub_url: String,
    pub publish_interval_secs: u64,
    pub lookup_backend: LookupBackendKind,
    pub http_url: String,
    /// Path to the fake terminal's reference data.
    pub data_path: String,
    /// How long a snapshot stays valid before the lookup client refetches.
    pub lookup_ttl_secs: u64,
    /// A topic older than this is shown as stale.
    pub stale_after_secs: u64,
    /// Publisher lease: heartbeat period and how long silence means "expired".
    pub lease_heartbeat_ms: u64,
    pub lease_timeout_ms: u64,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            workbook_path: "rulebooks/toy_rules.xlsx".into(),
            hub_url: "ws://127.0.0.1:9000/hub".into(),
            publish_interval_secs: 5,
            lookup_backend: LookupBackendKind::Terminal,
            http_url: "http://127.0.0.1:9100".into(),
            data_path: "data/data.json".into(),
            lookup_ttl_secs: 60,
            stale_after_secs: 10,
            lease_heartbeat_ms: 2000,
            lease_timeout_ms: 6000,
        }
    }
}

impl Settings {
    pub fn load(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))
    }

    pub fn save(&self, path: &Path) -> Result<(), String> {
        let text = serde_json::to_string_pretty(self).map_err(|e| e.to_string())?;
        // Write then rename, so a crash mid-write can't leave a torn file.
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, text).map_err(|e| format!("{}: {e}", tmp.display()))?;
        std::fs::rename(&tmp, path).map_err(|e| format!("{}: {e}", path.display()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_file_uses_defaults_and_round_trips() {
        let s: Settings = serde_json::from_str(r#"{"lookup_backend":"http","publish_interval_secs":2}"#).unwrap();
        assert_eq!(s.lookup_backend, LookupBackendKind::Http);
        assert_eq!(s.publish_interval_secs, 2);
        assert_eq!(s.hub_url, Settings::default().hub_url);
        let dir = std::env::temp_dir().join(format!("nl-settings-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("settings.json");
        s.save(&p).unwrap();
        assert_eq!(Settings::load(&p).unwrap(), s);
    }
}
