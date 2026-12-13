use serde::Deserialize;
use std::path::Path;

/// One reference value the fake terminal knows. Loaded from `data.json`,
/// which the fake HTTP service will share.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Instrument {
    pub ticker: String,
    pub field: String,
    /// Kept as text: numbers stream, text (e.g. a maturity date) is lookup-only.
    #[serde(deserialize_with = "number_or_string")]
    pub value: String,
}

#[derive(Debug, Deserialize)]
struct DataFile {
    instruments: Vec<Instrument>,
}

fn number_or_string<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    match serde_json::Value::deserialize(d)? {
        serde_json::Value::String(s) => Ok(s),
        serde_json::Value::Number(n) => Ok(n.to_string()),
        other => Err(serde::de::Error::custom(format!("value must be a number or string, got {other}"))),
    }
}

pub fn parse_instruments(json: &str) -> Result<Vec<Instrument>, serde_json::Error> {
    Ok(serde_json::from_str::<DataFile>(json)?.instruments)
}

pub fn load_instruments(path: impl AsRef<Path>) -> Result<Vec<Instrument>, Box<dyn std::error::Error>> {
    let path = path.as_ref();
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(parse_instruments(&text)?)
}
