//! Remote commands over the `__CMD` system topic.
//!
//! Value: `{"target": ID or "*", "cmd": NAME, "args": {...}, "from": ID}`.
//! Supported: `reload_rules`, `set_lookup_backend {"backend": "terminal"|"http"}`,
//! `become_publisher`, `resubscribe`.
//!
//! The hub has no authentication in this toy; a real deployment would need
//! the hub to authorise who may publish to `__CMD`.

use serde::{Deserialize, Serialize};

use crate::settings::LookupBackendKind;

pub const CMD_TOPIC: &str = "__CMD";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "cmd", content = "args", rename_all = "snake_case")]
pub enum Command {
    ReloadRules,
    SetLookupBackend { backend: LookupBackendKind },
    BecomePublisher,
    Resubscribe,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pub target: String,
    pub from: String,
    #[serde(flatten)]
    pub command: Command,
}

impl Envelope {
    pub fn is_for(&self, me: &str) -> bool {
        self.target == "*" || self.target == me
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct CommandLog {
    pub at: i64,
    pub from: String,
    pub command: Command,
    pub result: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_wire_format() {
        let e = Envelope { target: "*".into(), from: "ops".into(), command: Command::SetLookupBackend { backend: LookupBackendKind::Http } };
        let j = serde_json::to_string(&e).unwrap();
        assert_eq!(j, r#"{"target":"*","from":"ops","cmd":"set_lookup_backend","args":{"backend":"http"}}"#);
        let back: Envelope = serde_json::from_str(r#"{"target":"b","from":"a","cmd":"reload_rules"}"#).unwrap();
        assert_eq!(back.command, Command::ReloadRules);
        assert!(back.is_for("b") && !back.is_for("c"));
    }
}
