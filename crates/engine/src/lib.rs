//! nexuslite engine.
//!
//! Data flow (one tick):
//! fakefeed -> market thread -> channel -> subscription manager
//! -> value cache -> publisher -> hub client -> hub.

pub mod cache;
pub mod commands;
pub mod engine;
pub mod hub;
pub mod loader;
pub mod lookup;
pub mod manager;
pub mod market;
pub mod publisher;
pub mod rules;
pub mod settings;
pub mod types;

pub use engine::{Engine, EngineConfig, Snapshot};
pub use types::{now_ms, CacheEntry, Source, Topic};
