//! The rulebook in memory: one immutable, validated struct.
//!
//! Shared as `watch::channel<Arc<Rules>>`: a reload sends a whole new
//! `Rules`, readers take a cheap snapshot with `borrow().clone()` (an Arc
//! clone), and nobody ever edits it in place, so there is no `Mutex`.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use serde::Serialize;

use crate::formula::Formula;
use crate::types::Topic;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    /// Streamed: goes to the subscription manager.
    Stream,
    /// One-shot reference value: goes to the lookup client.
    Snapshot,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Mapping {
    pub ticker: String,
    pub field: String,
    pub topic: Topic,
    pub mode: Mode,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Recipe {
    pub topic: Topic,
    pub formula: Formula,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Rules {
    pub mappings: Vec<Mapping>,
    pub recipes: Vec<Recipe>,
}

pub type SharedRules = Arc<Rules>;

/// One problem found while validating, with where it came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleError {
    pub sheet: String,
    /// 1-based spreadsheet row (row 1 is the header); 0 if not row-specific.
    pub row: usize,
    pub msg: String,
}

impl fmt::Display for RuleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.row == 0 {
            write!(f, "{}: {}", self.sheet, self.msg)
        } else {
            write!(f, "{} row {}: {}", self.sheet, self.row, self.msg)
        }
    }
}

/// A raw row before validation, as read from the sheet.
#[derive(Debug, Clone, Default)]
pub struct RawMapping {
    pub row: usize,
    pub ticker: String,
    pub field: String,
    pub topic: String,
    pub mode: String,
}

#[derive(Debug, Clone, Default)]
pub struct RawRecipe {
    pub row: usize,
    pub topic: String,
    pub formula: String,
}

pub const MARKET_SHEET: &str = "Market";
pub const COMPOSER_SHEET: &str = "Composer";

impl Rules {
    pub fn streams(&self) -> impl Iterator<Item = &Mapping> {
        self.mappings.iter().filter(|m| m.mode == Mode::Stream)
    }

    pub fn snapshots(&self) -> impl Iterator<Item = &Mapping> {
        self.mappings.iter().filter(|m| m.mode == Mode::Snapshot)
    }

    pub fn is_mapping_topic(&self, t: &Topic) -> bool {
        self.mappings.iter().any(|m| &m.topic == t)
    }

    /// Validate raw rows. Collects every problem instead of stopping at the
    /// first, so one reload shows the whole list.
    pub fn build(raw_maps: &[RawMapping], raw_recipes: &[RawRecipe]) -> Result<Rules, Vec<RuleError>> {
        let mut errs = Vec::new();
        let mut err = |sheet: &str, row: usize, msg: String| errs.push(RuleError { sheet: sheet.into(), row, msg });

        let mut topics: HashMap<String, (String, usize)> = HashMap::new();
        let mut stream_keys: HashSet<(String, String)> = HashSet::new();
        let mut mappings = Vec::new();

        for r in raw_maps {
            let (ticker, field, topic, mode) = (r.ticker.trim(), r.field.trim(), r.topic.trim(), r.mode.trim());
            if ticker.is_empty() && field.is_empty() && topic.is_empty() && mode.is_empty() {
                continue; // fully blank row
            }
            let mut ok = true;
            for (name, v) in [("Ticker", ticker), ("Field", field), ("Topic", topic)] {
                if v.is_empty() {
                    err(MARKET_SHEET, r.row, format!("{name} is empty"));
                    ok = false;
                }
            }
            let mode = match mode.to_ascii_lowercase().as_str() {
                "stream" => Some(Mode::Stream),
                "snapshot" => Some(Mode::Snapshot),
                other => {
                    err(MARKET_SHEET, r.row, format!("Mode must be 'stream' or 'snapshot', got '{other}'"));
                    None
                }
            };
            if topic.starts_with("__") {
                err(MARKET_SHEET, r.row, format!("topic '{topic}' uses the reserved '__' prefix"));
                ok = false;
            }
            if !topic.is_empty() {
                if let Some((sheet, row)) = topics.get(topic) {
                    err(MARKET_SHEET, r.row, format!("topic '{topic}' already used on {sheet} row {row}"));
                    ok = false;
                } else {
                    topics.insert(topic.to_string(), (MARKET_SHEET.into(), r.row));
                }
            }
            if mode == Some(Mode::Stream) && !stream_keys.insert((ticker.to_string(), field.to_string())) {
                err(MARKET_SHEET, r.row, format!("'{ticker} {field}' is streamed twice"));
                ok = false;
            }
            if let (true, Some(mode)) = (ok, mode) {
                mappings.push(Mapping { ticker: ticker.into(), field: field.into(), topic: Topic::from(topic), mode });
            }
        }

        let mut recipes = Vec::new();
        for r in raw_recipes {
            let (topic, text) = (r.topic.trim(), r.formula.trim());
            if topic.is_empty() && text.is_empty() {
                continue;
            }
            if topic.is_empty() {
                err(COMPOSER_SHEET, r.row, "Topic is empty".into());
                continue;
            }
            if topic.starts_with("__") {
                err(COMPOSER_SHEET, r.row, format!("topic '{topic}' uses the reserved '__' prefix"));
                continue;
            }
            if let Some((sheet, row)) = topics.get(topic) {
                err(COMPOSER_SHEET, r.row, format!("topic '{topic}' already used on {sheet} row {row}"));
                continue;
            }
            topics.insert(topic.to_string(), (COMPOSER_SHEET.into(), r.row));
            let formula = match Formula::parse(text) {
                Ok(f) => f,
                Err(e) => {
                    err(COMPOSER_SHEET, r.row, format!("formula '{text}': {e}"));
                    continue;
                }
            };
            // Inputs must be market topics. No recipe-of-recipe, so no cycles.
            let mut ok = true;
            for input in formula.inputs() {
                if !mappings.iter().any(|m| m.topic == input) {
                    err(COMPOSER_SHEET, r.row, format!("formula reads '{input}', which is not a Market topic"));
                    ok = false;
                }
            }
            if ok {
                recipes.push(Recipe { topic: Topic::from(topic), formula });
            }
        }

        if errs.is_empty() {
            Ok(Rules { mappings, recipes })
        } else {
            Err(errs)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(row: usize, t: &str, f: &str, topic: &str, mode: &str) -> RawMapping {
        RawMapping { row, ticker: t.into(), field: f.into(), topic: topic.into(), mode: mode.into() }
    }
    fn r(row: usize, topic: &str, f: &str) -> RawRecipe {
        RawRecipe { row, topic: topic.into(), formula: f.into() }
    }

    #[test]
    fn worked_example_builds() {
        let rules = Rules::build(
            &[
                m(2, "USSFVF1 TRSO Curncy", "LAST_PRICE", "MKT.USSFVF1", "stream"),
                m(3, "USSFVF2 TRSO Curncy", "LAST_PRICE", "MKT.USSFVF2", "Stream"),
                m(4, "USSFVF1 TRSO Curncy", "PX_YEST_CLOSE", "MKT.USSFVF1.YEST", "snapshot"),
                m(5, "", "", "", ""),
            ],
            &[r(2, "CALC.SPREAD", "{{MKT.USSFVF2}} - {{MKT.USSFVF1}}")],
        )
        .unwrap();
        assert_eq!(rules.streams().count(), 2);
        assert_eq!(rules.snapshots().count(), 1);
        assert_eq!(rules.recipes.len(), 1);
    }

    #[test]
    fn bad_rows_are_all_reported_with_row_numbers() {
        let errs = Rules::build(
            &[
                m(2, "A", "LAST_PRICE", "T.A", "stream"),
                m(3, "A", "LAST_PRICE", "T.A2", "stream"), // streamed twice
                m(4, "B", "LAST_PRICE", "T.A", "stream"),  // duplicate topic
                m(5, "C", "", "T.C", "stream"),            // empty field
                m(6, "D", "LAST_PRICE", "T.D", "weekly"),  // bad mode
                m(7, "E", "LAST_PRICE", "__X", "stream"),  // reserved
            ],
            &[
                r(2, "CALC.X", "{{T.A}} +"),        // parse error
                r(3, "CALC.Y", "{{NOPE}} * 2"),     // unknown input
                r(4, "T.A", "1"),                   // clashes with Market topic
            ],
        )
        .unwrap_err();
        let rows: Vec<_> = errs.iter().map(|e| (e.sheet.as_str(), e.row)).collect();
        assert_eq!(
            rows,
            vec![("Market", 3), ("Market", 4), ("Market", 5), ("Market", 6), ("Market", 7), ("Composer", 2), ("Composer", 3), ("Composer", 4)]
        );
    }

    #[test]
    fn same_ticker_field_can_be_stream_and_snapshot() {
        Rules::build(&[m(2, "A", "F", "T1", "stream"), m(3, "A", "F", "T2", "snapshot")], &[]).unwrap();
    }
}
