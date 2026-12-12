use super::*;
use chrono::{Duration, NaiveTime, TimeZone};
use std::fs;
use tempfile::tempdir;

#[test]
fn renders_configured_fields_without_reinterpreting_message_braces() {
    let time = Local.with_ymd_and_hms(2026, 5, 12, 1, 23, 45).unwrap();
    let record = Record::builder()
        .args(format_args!("주문 {{level}}"))
        .build();
    for (pattern, expected) in [
        ("[{time:HH:mm:ss}]{message}", "[01:23:45]주문 {level}\n"),
        (
            "{{{level}}} {time:YYYY-MM-DD} {message}",
            "{INFO} 2026-05-12 주문 {level}\n",
        ),
    ] {
        assert_eq!(
            LogFormat::parse(pattern)
                .unwrap()
                .render(&record, "INFO", time),
            expected
        );
    }
    for pattern in ["{unknown}", "{message", "{time:ABC}", "}"] {
        assert!(LogFormat::parse(pattern).is_err());
    }
}

#[test]
fn multiline_telegram_messages_show_the_time_and_level_on_every_line() {
    let time = Local.with_ymd_and_hms(2026, 5, 12, 1, 23, 45).unwrap();
    let record = Record::builder()
        .args(format_args!("텔레그램 답장\n처리 완료"))
        .build();
    let output = LogFormat::parse(DEFAULT_FORMAT)
        .unwrap()
        .render(&record, "INFO", time);
    assert_eq!(
        output,
        "[01:23:45][INFO] 텔레그램 답장\n[01:23:45][INFO] 처리 완료\n"
    );
}

#[test]
fn rotates_at_the_configured_minute_and_keeps_existing_archives_after_restart() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("test.log");
    let rotation = NaiveTime::from_hms_opt(8, 30, 0).unwrap();
    let cutoff = Local.with_ymd_and_hms(2026, 5, 12, 8, 30, 0).unwrap();
    let before = cutoff - Duration::seconds(1);
    let (log, _) = RotatingFile::open(path.clone(), Rotation::Daily(rotation), None)?;
    fs::write(&path, "overnight\n")?;
    fs::File::options()
        .write(true)
        .open(&path)?
        .set_modified(before.into())?;
    log.append(before, "before cutoff\n")?;
    assert_eq!(fs::read_to_string(&path)?, "overnight\nbefore cutoff\n");
    fs::File::options()
        .write(true)
        .open(&path)?
        .set_modified(before.into())?;
    let saved = dir.path().join("test.log_20260511");
    fs::write(&saved, "previous archive\n")?;
    let (restarted, _) = RotatingFile::open(path.clone(), Rotation::Daily(rotation), None)?;
    restarted.append(cutoff, "at cutoff\n")?;
    assert_eq!(fs::read_to_string(saved)?, "previous archive\n");
    assert_eq!(
        fs::read_to_string(dir.path().join("test.log_20260511.1"))?,
        "overnight\nbefore cutoff\n"
    );
    assert_eq!(fs::read_to_string(path)?, "at cutoff\n");
    Ok(())
}

#[test]
fn size_rotation_counts_bytes_and_retention_only_removes_expired_archives() -> Result<()> {
    use std::os::unix::fs::symlink;
    let dir = tempdir()?;
    let path = dir.path().join("test.log");
    let now = Local::now();
    let archived = |age: i64| {
        format!(
            "test.log_{}",
            (now.date_naive() - Duration::days(age)).format("%Y%m%d")
        )
    };
    let old = archived(6);
    let keep = archived(5);
    for name in [
        &old,
        &format!("{old}.1"),
        &keep,
        "other.log_20000101",
        &format!("{old}.tmp"),
    ] {
        fs::write(dir.path().join(name), "archive")?;
    }
    symlink(&path, dir.path().join(format!("{old}.2")))?;
    let (log, _) = RotatingFile::open(
        path.clone(),
        Rotation::parse("6 B")?,
        Some(retention_days("5 days")?),
    )?;
    assert!(!dir.path().join(&old).exists());
    assert!(!dir.path().join(format!("{old}.1")).exists());
    for name in [
        &keep,
        "other.log_20000101",
        &format!("{old}.tmp"),
        &format!("{old}.2"),
    ] {
        assert!(dir.path().join(name).symlink_metadata().is_ok());
    }
    log.append(now, "가나")?;
    assert!(!dir.path().join(archived(0)).exists());
    log.append(now, "a")?;
    log.append(now, "one oversized record")?;
    assert_eq!(fs::read_to_string(dir.path().join(archived(0)))?, "가나");
    assert_eq!(
        fs::read_to_string(dir.path().join(format!("{}.1", archived(0))))?,
        "a"
    );
    assert_eq!(fs::read_to_string(&path)?, "one oversized record");
    assert!(matches!(
        Rotation::parse("100 MB")?,
        Rotation::Bytes(100_000_000)
    ));
    assert_eq!(retention_days("2 weeks")?, 14);
    for bad in ["0 B", "25:00", "18446744073709551615 GB"] {
        assert!(Rotation::parse(bad).is_err());
    }
    for bad in ["-1 days", "0 days", "3 hours"] {
        assert!(retention_days(bad).is_err());
    }
    Ok(())
}
