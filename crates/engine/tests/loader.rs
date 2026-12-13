//! Rulebook loading from the generated .xlsx files in rulebooks/.

use std::path::Path;

use engine::loader::load_rulebook;
use engine::rules::Mode;

fn book(name: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../rulebooks").join(name)
}

#[test]
fn worked_example_loads() {
    let r = load_rulebook(&book("toy_rules.xlsx")).unwrap();
    assert_eq!(r.mappings.len(), 3);
    assert_eq!(r.mappings[2].mode, Mode::Snapshot);
    assert_eq!(r.recipes[0].topic.as_str(), "CALC.SPREAD");
}

#[test]
fn bad_rows_file_reports_every_row() {
    let errs = load_rulebook(&book("toy_rules_bad.xlsx")).unwrap_err();
    let text: Vec<String> = errs.iter().map(|e| e.to_string()).collect();
    for want in ["Market row 3", "Market row 4", "Market row 5", "Composer row 2", "Composer row 3"] {
        assert!(text.iter().any(|t| t.starts_with(want)), "missing {want} in {text:#?}");
    }
}

#[test]
fn missing_file_is_an_error_not_a_panic() {
    assert!(load_rulebook(&book("nope.xlsx")).is_err());
}
