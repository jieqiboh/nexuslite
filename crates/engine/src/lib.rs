//! nexuslite engine.
//!
//! Data flow (one tick):
//! fakefeed -> market thread -> coalescing channel -> subscription manager
//! -> value cache -> publisher -> hub client -> hub.

pub mod cache;
pub mod coalesce;
pub mod formula;
pub mod loader;
pub mod lookup;
pub mod manager;
pub mod market;
pub mod rules;
pub mod settings;
pub mod types;

pub use types::{now_ms, CacheEntry, Source, Topic};
pub mod commands;
pub mod engine;
pub mod hub;
pub mod lease;
pub mod publisher;

pub use engine::{Engine, EngineConfig, Snapshot};
