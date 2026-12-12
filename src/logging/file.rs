use anyhow::{Context, Result, bail};
use chrono::{DateTime, Local, NaiveDate, NaiveTime, TimeZone};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::{
        fd::AsFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
};

#[derive(Clone, Copy)]
pub(super) enum Rotation {
    Daily(NaiveTime),
    Bytes(u64),
}

impl Rotation {
    pub(super) fn parse(input: &str) -> Result<Self> {
        let input = input.trim();
        if let Ok(time) = NaiveTime::parse_from_str(input, "%H:%M")
            && time.format("%H:%M").to_string() == input
        {
            return Ok(Self::Daily(time));
        }
        let expected = "logging.rotation must be HH:MM or a positive size such as 100 MB";
        let (value, unit) = quantity(input).context(expected)?;
        let bytes = match unit.to_ascii_uppercase().as_str() {
            "B" => 1,
            "KB" => 1_000,
            "MB" => 1_000_000,
            "GB" => 1_000_000_000,
            "KIB" => 1 << 10,
            "MIB" => 1 << 20,
            "GIB" => 1 << 30,
            _ => bail!("{expected}"),
        };
        Ok(Self::Bytes(value.checked_mul(bytes).context(expected)?))
    }

    fn period(self, time: DateTime<Local>) -> NaiveDate {
        let date = time.date_naive();
        let Self::Daily(cutoff) = self else {
            return date;
        };
        let reached = Local
            .from_local_datetime(&date.and_time(cutoff))
            .earliest()
            .map_or_else(|| time.time() >= cutoff, |at| time >= at);
        if reached {
            date
        } else {
            date.pred_opt().unwrap_or(date)
        }
    }
}

fn quantity(input: &str) -> Option<(u64, &str)> {
    let input = input.trim();
    let end = input.find(|c: char| !c.is_ascii_digit())?;
    let value = input[..end].parse().ok()?;
    (value > 0).then_some((value, input[end..].trim()))
}

pub(super) fn retention_days(input: &str) -> Result<u64> {
    let expected = "logging.retention must be a positive duration in days or weeks";
    let (value, unit) = quantity(input).context(expected)?;
    match unit.to_ascii_lowercase().as_str() {
        "day" | "days" => Ok(value),
        "week" | "weeks" => value.checked_mul(7).context(expected),
        _ => bail!("{expected}"),
    }
}

pub(super) struct RotatingFile {
    pub(super) path: PathBuf,
    rotation: Rotation,
    retention: Option<u64>,
}

fn open_append(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
}

impl RotatingFile {
    pub(super) fn open(
        path: PathBuf,
        rotation: Rotation,
        retention: Option<u64>,
    ) -> Result<(Self, bool)> {
        let directory = path.parent().context("missing log directory")?;
        fs::create_dir_all(directory)
            .with_context(|| format!("cannot create {}", directory.display()))?;
        let active = open_append(&path)
            .with_context(|| format!("cannot open log file {}", path.display()))?
            .metadata()?;
        // launchd can already redirect stderr to this file. Keep only the rotating writer in that case.
        let redirected = io::stderr()
            .as_fd()
            .try_clone_to_owned()
            .and_then(|fd| File::from(fd).metadata())
            .is_ok_and(|stderr| (stderr.dev(), stderr.ino()) == (active.dev(), active.ino()));
        let file = Self {
            path,
            rotation,
            retention,
        };
        if retention.is_some() {
            let guard = open_append(&file.path.with_extension("log.lock"))?;
            guard.lock()?;
            file.prune(Local::now().date_naive());
        }
        Ok((file, !redirected))
    }

    fn prune(&self, today: NaiveDate) {
        let Some(days) = self.retention else { return };
        if let Err(error) = self.remove_expired(today, days) {
            let _ = writeln!(
                io::stderr().lock(),
                "cannot clean log archives for {}: {error:#}",
                self.path.display()
            );
        }
    }

    fn remove_expired(&self, today: NaiveDate, days: u64) -> Result<()> {
        let prefix = format!(
            "{}_",
            self.path
                .file_name()
                .context("missing log name")?
                .to_string_lossy()
        );
        for entry in fs::read_dir(self.path.parent().context("missing log directory")?)? {
            let entry = entry?;
            let filename = entry.file_name();
            let Some(suffix) = filename.to_str().and_then(|s| s.strip_prefix(&prefix)) else {
                continue;
            };
            let date = match suffix.split_once('.') {
                Some((date, index))
                    if !index.is_empty() && index.bytes().all(|b| b.is_ascii_digit()) =>
                {
                    date
                }
                None => suffix,
                _ => continue,
            };
            if date.len() == 8
                && date.bytes().all(|b| b.is_ascii_digit())
                && let Ok(archived) = NaiveDate::parse_from_str(date, "%Y%m%d")
                && archived
                    .checked_add_days(chrono::Days::new(days))
                    .is_some_and(|expiry| expiry < today)
                && entry.file_type()?.is_file()
            {
                fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    }

    pub(super) fn append(&self, now: DateTime<Local>, line: &str) -> io::Result<()> {
        // A second start can log before acquiring the account lock. Serialize rotation and append across processes.
        let guard = open_append(&self.path.with_extension("log.lock"))?;
        guard.lock()?;
        let mut active = open_append(&self.path)?;
        let metadata = active.metadata()?;
        let previous = self.rotation.period(metadata.modified()?.into());
        let rotate = match self.rotation {
            Rotation::Daily(_) => previous < self.rotation.period(now),
            Rotation::Bytes(limit) => metadata.len().saturating_add(line.len() as u64) > limit,
        };
        if metadata.len() != 0 && rotate {
            let suffix = format!("log_{}", previous.format("%Y%m%d"));
            let mut archive = self.path.with_extension(&suffix);
            for index in 1.. {
                match fs::symlink_metadata(&archive) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => break,
                    Err(e) => return Err(e),
                    Ok(_) => (),
                }
                archive = self.path.with_extension(format!("{suffix}.{index}"));
            }
            fs::rename(&self.path, archive)?;
            active = open_append(&self.path)?;
            self.prune(now.date_naive());
        }
        active.write_all(line.as_bytes())
    }
}
