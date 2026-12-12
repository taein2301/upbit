use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Local};
use log::Record;
use std::fmt::Write;

pub(super) enum Field {
    Literal(String),
    Time(String),
    Level,
    Message,
}

pub(super) struct LogFormat(pub(super) Vec<Field>);

impl LogFormat {
    pub(super) fn parse(mut input: &str) -> Result<Self> {
        let mut fields = Vec::new();
        while let Some(index) = input.find(['{', '}']) {
            fields.push(Field::Literal(input[..index].into()));
            input = &input[index..];
            if input.starts_with("{{") || input.starts_with("}}") {
                fields.push(Field::Literal(input[..1].into()));
                input = &input[2..];
                continue;
            }
            let Some((token, rest)) = input.strip_prefix('{').and_then(|s| s.split_once('}'))
            else {
                bail!("unmatched brace in logging.format");
            };
            fields.push(match token {
                "level" => Field::Level,
                "message" => Field::Message,
                "time" => Field::Time("%+".into()),
                _ => {
                    let pattern = token
                        .strip_prefix("time:")
                        .context("unsupported field in logging.format")?;
                    Field::Time(time_pattern(pattern)?)
                }
            });
            input = rest;
        }
        if !input.is_empty() {
            fields.push(Field::Literal(input.into()));
        }
        Ok(Self(fields))
    }

    pub(super) fn render(&self, record: &Record<'_>, level: &str, now: DateTime<Local>) -> String {
        let message = record.args().to_string();
        let mut output = String::new();
        for line in message.split('\n') {
            for field in &self.0 {
                match field {
                    Field::Literal(s) => output.push_str(s),
                    Field::Level => output.push_str(level),
                    Field::Message => output.push_str(line.strip_suffix('\r').unwrap_or(line)),
                    Field::Time(pattern) => {
                        write!(output, "{}", now.format(pattern)).expect("write to String")
                    }
                }
            }
            output.push('\n');
        }
        output
    }
}

// Translate the supported Loguru date and time tokens just once at startup.
fn time_pattern(mut input: &str) -> Result<String> {
    const TOKENS: [(&str, &str); 7] = [
        ("YYYY", "%Y"),
        ("MM", "%m"),
        ("DD", "%d"),
        ("HH", "%H"),
        ("mm", "%M"),
        ("ss", "%S"),
        ("SSS", "%3f"),
    ];
    ensure!(!input.is_empty(), "empty time pattern in logging.format");
    let mut pattern = String::new();
    while let Some(ch) = input.chars().next() {
        if let Some((token, item)) = TOKENS.iter().find(|(token, _)| input.starts_with(token)) {
            pattern.push_str(item);
            input = &input[token.len()..];
        } else {
            ensure!(
                !ch.is_ascii_alphabetic() && !matches!(ch, '{' | '}'),
                "unsupported time token in logging.format"
            );
            if ch == '%' {
                pattern.push('%');
            }
            pattern.push(ch);
            input = &input[ch.len_utf8()..];
        }
    }
    Ok(pattern)
}
