//! Rulebook loader and watcher.
//!
//! - Columns are found by header name (case-insensitive), not position, so
//!   reordering columns in Excel doesn't break anything.
//! - Parse first, then swap: a new `Rules` is only sent on the watch channel
//!   after it fully validates. A bad file leaves the old rules in place and
//!   the error is reported in the status.
//! - The watcher polls modification time and size, and only reads once both
//!   have been stable for one extra poll, so a file still being saved (or
//!   copied over a network share) isn't read half-written.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use calamine::{open_workbook_auto, Data, Range, Reader};
use tokio::sync::watch;

use crate::rules::{RawMapping, RawRecipe, RuleError, Rules, COMPOSER_SHEET, MARKET_SHEET};
use crate::types::now_ms;

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct RulesStatus {
    pub path: String,
    /// When the current rules were swapped in (epoch ms), 0 if never.
    pub loaded_at: i64,
    pub mappings: usize,
    pub recipes: usize,
    /// Problems from the most recent load attempt; empty if it succeeded.
    pub errors: Vec<String>,
}

pub fn load_rulebook(path: &Path) -> Result<Rules, Vec<RuleError>> {
    let file_err = |msg: String| vec![RuleError { sheet: "file".into(), row: 0, msg }];
    let mut wb = open_workbook_auto(path).map_err(|e| file_err(format!("{}: {e}", path.display())))?;

    let market = wb
        .worksheet_range(MARKET_SHEET)
        .map_err(|e| file_err(format!("sheet '{MARKET_SHEET}': {e}")))?;
    // Composer is optional: a rulebook with no built values is valid.
    let composer = wb.worksheet_range(COMPOSER_SHEET).ok();

    let (maps, mut errs) = read_market(&market);
    let (recipes, errs2) = composer.as_ref().map(read_composer).unwrap_or_default();
    errs.extend(errs2);
    if !errs.is_empty() {
        return Err(errs);
    }
    Rules::build(&maps, &recipes)
}

fn cell_text(d: &Data) -> String {
    match d {
        Data::Empty => String::new(),
        Data::String(s) => s.clone(),
        Data::Float(f) => f.to_string(),
        Data::Int(i) => i.to_string(),
        Data::Bool(b) => b.to_string(),
        other => other.to_string(),
    }
}

/// Map wanted header names to column indexes. Header row is the first row.
fn columns(range: &Range<Data>, sheet: &str, wanted: &[&str]) -> Result<Vec<usize>, Vec<RuleError>> {
    let header: Vec<String> = range
        .rows()
        .next()
        .map(|r| r.iter().map(|c| cell_text(c).trim().to_ascii_lowercase()).collect())
        .unwrap_or_default();
    let mut idx = Vec::new();
    let mut errs = Vec::new();
    for w in wanted {
        match header.iter().position(|h| h == &w.to_ascii_lowercase()) {
            Some(i) => idx.push(i),
            None => errs.push(RuleError { sheet: sheet.into(), row: 1, msg: format!("missing column '{w}'") }),
        }
    }
    if errs.is_empty() {
        Ok(idx)
    } else {
        Err(errs)
    }
}

fn get(row: &[Data], i: usize) -> String {
    row.get(i).map(cell_text).unwrap_or_default()
}

fn read_market(range: &Range<Data>) -> (Vec<RawMapping>, Vec<RuleError>) {
    let cols = match columns(range, MARKET_SHEET, &["Ticker", "Field", "Topic", "Mode"]) {
        Ok(c) => c,
        Err(e) => return (Vec::new(), e),
    };
    let rows = range
        .rows()
        .enumerate()
        .skip(1)
        .map(|(i, r)| RawMapping {
            row: i + 1,
            ticker: get(r, cols[0]),
            field: get(r, cols[1]),
            topic: get(r, cols[2]),
            mode: get(r, cols[3]),
        })
        .collect();
    (rows, Vec::new())
}

fn read_composer(range: &Range<Data>) -> (Vec<RawRecipe>, Vec<RuleError>) {
    let cols = match columns(range, COMPOSER_SHEET, &["Topic", "Formula"]) {
        Ok(c) => c,
        Err(e) => return (Vec::new(), e),
    };
    let rows = range
        .rows()
        .enumerate()
        .skip(1)
        .map(|(i, r)| RawRecipe { row: i + 1, topic: get(r, cols[0]), formula: get(r, cols[1]) })
        .collect();
    (rows, Vec::new())
}

/// Owns the rules watch channel and the rulebook status.
#[derive(Clone)]
pub struct RulesSource {
    tx: Arc<watch::Sender<Arc<Rules>>>,
    status: Arc<Mutex<RulesStatus>>,
    path: Arc<Mutex<PathBuf>>,
}

impl RulesSource {
    pub fn new(path: PathBuf) -> Self {
        let (tx, _) = watch::channel(Arc::new(Rules::default()));
        let status = RulesStatus { path: path.display().to_string(), ..Default::default() };
        Self { tx: Arc::new(tx), status: Arc::new(Mutex::new(status)), path: Arc::new(Mutex::new(path)) }
    }

    pub fn subscribe(&self) -> watch::Receiver<Arc<Rules>> {
        self.tx.subscribe()
    }

    pub fn current(&self) -> Arc<Rules> {
        self.tx.borrow().clone()
    }

    pub fn status(&self) -> RulesStatus {
        self.status.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Install already-validated rules (used by tests and `reload`).
    pub fn swap(&self, rules: Rules) {
        let mut st = self.status.lock().unwrap_or_else(|e| e.into_inner());
        st.loaded_at = now_ms();
        st.mappings = rules.mappings.len();
        st.recipes = rules.recipes.len();
        st.errors.clear();
        drop(st);
        self.tx.send_replace(Arc::new(rules));
    }

    /// Read, validate and swap. On failure, keep the old rules.
    pub fn reload(&self) -> Result<(), Vec<String>> {
        let path = self.path.lock().unwrap_or_else(|e| e.into_inner()).clone();
        match load_rulebook(&path) {
            Ok(rules) => {
                tracing::info!(path = %path.display(), mappings = rules.mappings.len(), recipes = rules.recipes.len(), "rulebook loaded");
                self.swap(rules);
                Ok(())
            }
            Err(errs) => {
                let msgs: Vec<String> = errs.iter().map(|e| e.to_string()).collect();
                tracing::warn!(path = %path.display(), errors = ?msgs, "rulebook rejected; keeping previous rules");
                self.status.lock().unwrap_or_else(|e| e.into_inner()).errors = msgs.clone();
                Err(msgs)
            }
        }
    }

    /// Poll the file and reload when it changes and has settled.
    pub async fn watch_file(self, poll: Duration) {
        let mut last_loaded: Option<(SystemTime, u64)> = None;
        let mut candidate: Option<(SystemTime, u64)> = None;
        loop {
            let path = self.path.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let stamp = std::fs::metadata(&path).ok().and_then(|m| Some((m.modified().ok()?, m.len())));
            match stamp {
                Some(s) if Some(s) != last_loaded => {
                    if candidate == Some(s) {
                        // Unchanged for a full poll: settled. Try it once.
                        let _ = self.reload();
                        last_loaded = Some(s);
                        candidate = None;
                    } else {
                        candidate = Some(s);
                    }
                }
                Some(_) => candidate = None,
                None => {
                    if last_loaded.is_none() {
                        let mut st = self.status.lock().unwrap_or_else(|e| e.into_inner());
                        let msg = format!("{}: file not found", path.display());
                        if st.errors != [msg.clone()] {
                            tracing::warn!("{msg}");
                            st.errors = vec![msg];
                        }
                    }
                }
            }
            tokio::time::sleep(poll).await;
        }
    }
}
