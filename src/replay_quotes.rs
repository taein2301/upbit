use crate::domain::Quote;
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use std::{
    fs::File,
    io::{BufReader, Write},
    path::Path,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedQuote {
    received_at: DateTime<Utc>,
    quote: Quote,
}

pub fn run(path: &Path, symbol: &str) -> Result<()> {
    ensure!(!symbol.trim().is_empty(), "expected a symbol");
    let file = BufReader::new(File::open(path).context("cannot open recorded quotes")?);
    let records = serde_json::Deserializer::from_reader(file).into_iter::<RecordedQuote>();
    let mut last = None;
    let mut out = std::io::stdout().lock();
    for (index, record) in records.enumerate() {
        let record = record.with_context(|| format!("invalid quote record {}", index + 1))?;
        ensure!(
            last.is_none_or(|time| time <= record.received_at),
            "record {} has an out-of-order arrival timestamp",
            index + 1
        );
        last = Some(record.received_at);
        let valid = record.quote.valid(symbol, record.received_at);
        let event = serde_json::json!({
            "received_at": record.received_at,
            "quote": record.quote,
            "valid": valid,
        });
        serde_json::to_writer(&mut out, &event)?;
        writeln!(out)?;
    }
    ensure!(last.is_some(), "quote recording is empty");
    Ok(())
}
