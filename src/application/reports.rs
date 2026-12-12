//! Report windows are determined in the market's timezone and persisted in UTC.
mod scheduler;
pub use scheduler::run_scheduler;

use anyhow::{Context, Result, ensure};
use bigdecimal::BigDecimal;
use chrono::{DateTime, NaiveDate, NaiveTime, TimeDelta, TimeZone, Utc};
use chrono_tz::{GapInfo, Tz};
use sqlx::{Connection, PgConnection};

pub(crate) const VALUATION_BASIS: &str = "원화 잔고와 보유 코인 평가액 합계";

/// Independently verified KRW amounts for one authenticated account.
#[derive(Default)]
pub struct StartupAssets {
    pub canonical_account: String,
    pub total: Option<BigDecimal>,
    pub positions: Option<BigDecimal>,
    pub buying_power: Option<BigDecimal>,
}

/// Keep successful fields on a temporary read failure. Authentication and
/// account mismatches must still reach the broker session's failure latch.
pub async fn startup_component<T>(
    label: &str,
    read: impl Future<Output = Result<T>>,
) -> Result<Option<T>> {
    match tokio::time::timeout(std::time::Duration::from_secs(5), read).await {
        Ok(Ok(value)) => Ok(Some(value)),
        Ok(Err(error)) if error.is::<super::FatalBrokerError>() => Err(error),
        Ok(Err(error)) => {
            log::warn!("시작 알림 {label} 조회 실패 · {error:#}");
            Ok(None)
        }
        Err(_) => {
            log::warn!("시작 알림 {label} 조회 시간 초과 · 5초");
            Ok(None)
        }
    }
}

#[derive(Clone, Debug)]
pub struct AccountValuation {
    pub canonical_account: String,
    pub observed_at: DateTime<Utc>,
    pub currency: String,
    pub equity: BigDecimal,
    /// The authenticated broker field or endpoint supplying account equity.
    pub source: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReportKind {
    MidnightSettlement,
    Daily,
    Evening,
    SessionStart(String),
    SessionEnd(String),
}

impl ReportKind {
    fn storage_key(&self) -> String {
        match self {
            Self::MidnightSettlement => "midnight_settlement".into(),
            Self::Daily => "daily".into(),
            Self::Evening => "evening".into(),
            Self::SessionStart(name) => format!("session-start/{name}"),
            Self::SessionEnd(name) => format!("session-end/{name}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReportSlot {
    pub kind: ReportKind,
    /// Trading date, which can differ from the UTC date at cutoff.
    pub day: NaiveDate,
    /// Daily: preceding trading close. Evening: same-day morning baseline.
    /// Session: beginning of the summary interval.
    pub period_start: DateTime<Utc>,
    pub cutoff: DateTime<Utc>,
}

impl ReportSlot {
    /// The previous Korean calendar day closes at midnight, including weekends.
    pub fn midnight_settlement(now: DateTime<Utc>) -> Option<Self> {
        let seoul = chrono_tz::Asia::Seoul;
        let today = now.with_timezone(&seoul).date_naive();
        let midnight = |date: NaiveDate| {
            seoul
                .from_local_datetime(&date.and_time(NaiveTime::MIN))
                .single()
                .map(|at| at.to_utc())
        };
        let cutoff = midnight(today)?;
        if now >= cutoff + TimeDelta::minutes(1) {
            return None;
        }
        let day = today.pred_opt()?;
        Some(Self {
            kind: ReportKind::MidnightSettlement,
            day,
            period_start: midnight(day)?,
            cutoff,
        })
    }

    fn validate(&self) -> Result<()> {
        ensure!(self.period_start <= self.cutoff, "inverted report interval");
        if let ReportKind::SessionStart(name) | ReportKind::SessionEnd(name) = &self.kind {
            ensure!(!name.trim().is_empty(), "empty report session name");
        } else {
            ensure!(
                self.period_start < self.cutoff,
                "empty account report interval"
            );
        }
        Ok(())
    }
}

/// An adapter can provide holiday, early close, DST and session-boundary rules.
/// Return slots whose cutoff occurs on the requested *local civil date*.
/// Supply the actual preceding trading close, including across closures.
pub trait ReportCalendar {
    fn slots_for(&self, date: NaiveDate, timezone: Tz) -> Result<Vec<ReportSlot>>;
}

#[derive(Clone, Debug)]
pub struct ReportSchedule {
    pub timezone: Tz,
    pub daily: NaiveTime,
    pub evening: NaiveTime,
}

impl Default for ReportSchedule {
    fn default() -> Self {
        Self {
            timezone: chrono_tz::Asia::Seoul,
            daily: NaiveTime::from_hms_opt(8, 40, 0).unwrap(),
            evening: NaiveTime::from_hms_opt(17, 0, 0).unwrap(),
        }
    }
}

impl ReportSchedule {
    fn local(&self, date: NaiveDate, time: NaiveTime) -> Result<DateTime<Utc>> {
        let wall = date.and_time(time);
        // Use the earlier occurrence when clocks repeat and the first valid
        // instant after a skipped local time when clocks advance.
        self.timezone
            .from_local_datetime(&wall)
            .earliest()
            .or_else(|| GapInfo::new(&wall, &self.timezone).and_then(|gap| gap.end))
            .map(|at| at.to_utc())
            .context("report cutoff is outside the supported timezone range")
    }

    pub fn due(
        &self,
        now: DateTime<Utc>,
        full: bool,
        calendar: Option<&dyn ReportCalendar>,
    ) -> Result<Vec<ReportSlot>> {
        let date = now.with_timezone(&self.timezone).date_naive();
        let slots = if let Some(calendar) = calendar {
            let mut slots = calendar.slots_for(date, self.timezone)?;
            let start = now - TimeDelta::minutes(1);
            let earlier = start.with_timezone(&self.timezone).date_naive();
            if earlier != date {
                slots.extend(calendar.slots_for(earlier, self.timezone)?);
            }
            slots
        } else {
            let cutoff = self.local(date, self.daily)?;
            let prior = date.pred_opt().context("report date out of range")?;
            vec![
                ReportSlot {
                    kind: ReportKind::Daily,
                    day: date,
                    period_start: self.local(prior, self.daily)?,
                    cutoff,
                },
                ReportSlot {
                    kind: ReportKind::Evening,
                    day: date,
                    period_start: cutoff,
                    cutoff: self.local(date, self.evening)?,
                },
            ]
        };
        let mut due = Vec::new();
        for slot in slots {
            slot.validate()?;
            if (full || slot.kind == ReportKind::Daily)
                && (TimeDelta::zero()..TimeDelta::minutes(1)).contains(&(now - slot.cutoff))
            {
                due.push(slot);
            }
        }
        Ok(due)
    }
}

pub async fn pending(db: &mut PgConnection, scope: &str, slot: &ReportSlot) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT FROM report_checkpoints WHERE account_key=$1 AND kind=$2
         AND (cutoff=$3 OR report_day=$4))",
    )
    .bind(scope)
    .bind(slot.kind.storage_key())
    .bind(slot.cutoff)
    .bind(slot.day)
    .fetch_one(db)
    .await?)
}

async fn save_valuation(
    db: &mut PgConnection,
    scope: &str,
    canonical_account: &str,
    slot: &ReportSlot,
    value: &AccountValuation,
    now: DateTime<Utc>,
) -> Result<Option<&'static str>> {
    if value.canonical_account != canonical_account
        || canonical_account.trim().is_empty()
        || value.currency.trim().is_empty()
        || value.currency.trim() != value.currency
        || value.source.trim().is_empty()
        || value.observed_at < slot.cutoff
        || value.observed_at > now
        || value.observed_at - slot.cutoff >= TimeDelta::minutes(1)
    {
        return Ok(Some("평가액 계좌·통화·출처·시각 확인 실패"));
    }
    let mut tx = db.begin().await?;
    sqlx::query(
        "INSERT INTO account_report_currency(account_key,currency) VALUES($1,$2)
         ON CONFLICT (account_key) DO NOTHING",
    )
    .bind(scope)
    .bind(&value.currency)
    .execute(&mut *tx)
    .await?;
    let currency: String =
        sqlx::query_scalar("SELECT currency FROM account_report_currency WHERE account_key=$1")
            .bind(scope)
            .fetch_one(&mut *tx)
            .await?;
    if currency != value.currency {
        return Ok(Some("계좌 통화 변경 감지"));
    }
    let row = sqlx::query(
        "INSERT INTO account_valuations(account_key,observed_at,currency,equity,source)
         VALUES($1,$2,$3,$4,$5) ON CONFLICT(account_key,observed_at)
         DO UPDATE SET observed_at=excluded.observed_at
         WHERE (account_valuations.currency,account_valuations.equity,account_valuations.source)=
         (excluded.currency,excluded.equity,excluded.source)",
    )
    .bind(scope)
    .bind(value.observed_at)
    .bind(&value.currency)
    .bind(&value.equity)
    .bind(&value.source)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok((row.rows_affected() != 1).then_some("같은 관측 시각에 서로 다른 평가액 수신"))
}

#[derive(sqlx::FromRow)]
struct StoredValuation {
    equity: BigDecimal,
    observed_at: DateTime<Utc>,
}

async fn stored_valuation(
    db: &mut PgConnection,
    scope: &str,
    cutoff: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<Option<StoredValuation>> {
    Ok(sqlx::query_as(
        "SELECT v.equity,v.observed_at FROM account_valuations v
         JOIN account_report_currency c USING(account_key,currency)
         WHERE v.account_key=$1 AND v.observed_at >= $2 AND v.observed_at < $3
         AND v.observed_at <= $4 AND trim(v.source) <> ''
         ORDER BY v.observed_at LIMIT 1",
    )
    .bind(scope)
    .bind(cutoff)
    .bind(cutoff + TimeDelta::minutes(1))
    .bind(now)
    .fetch_optional(db)
    .await?)
}

#[derive(sqlx::FromRow)]
struct FillSummary {
    buy_orders: i64,
    sell_orders: i64,
    buy_value: Option<BigDecimal>,
    sell_value: Option<BigDecimal>,
    fees: Option<BigDecimal>,
}

async fn fills(
    db: &mut PgConnection,
    scope: &str,
    slot: &ReportSlot,
    currency: Option<&str>,
) -> Result<FillSummary> {
    Ok(
        sqlx::query_as("SELECT * FROM report_fill_totals($1,$2,$3,$4,$5)")
            .bind(scope)
            .bind(slot.period_start)
            .bind(slot.cutoff)
            .bind(currency)
            .bind(slot.kind == ReportKind::MidnightSettlement)
            .fetch_one(db)
            .await?,
    )
}

pub(crate) fn amount(value: Option<&BigDecimal>, currency: Option<&str>) -> String {
    let (Some(value), Some(currency)) = (value, currency) else {
        return "확인불가".into();
    };
    let number = if currency == "KRW" {
        value.with_scale(0)
    } else {
        value.normalized()
    }
    .to_plain_string();
    let (integer, fraction) = number.split_at(number.find('.').unwrap_or(number.len()));
    let sign_len = usize::from(integer.starts_with('-'));
    let mut grouped = String::new();
    for (index, digit) in integer.char_indices() {
        if index > sign_len && (integer.len() - index).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    let unit = if currency == "KRW" { "원" } else { currency };
    format!("{grouped}{fraction} {unit}")
}

enum ValuationRead {
    Stored,
    Fresh(AccountValuation),
    Unavailable(&'static str),
    Invalid(&'static str),
}

/// Atomically reserve an at-most-once notification before handing text to the
/// transport. A skipped evening comparison is also checkpointed.
pub async fn claim(
    db: &mut PgConnection,
    scope: &str,
    canonical_account: &str,
    slot: &ReportSlot,
    valuation: Option<&AccountValuation>,
    now: DateTime<Utc>,
) -> Result<Option<String>> {
    let read = valuation.cloned().map_or(
        ValuationRead::Unavailable("평가액 조회 실패"),
        ValuationRead::Fresh,
    );
    claim_observation(db, scope, canonical_account, slot, read, now).await
}

async fn claim_observation(
    db: &mut PgConnection,
    scope: &str,
    canonical_account: &str,
    slot: &ReportSlot,
    valuation: ValuationRead,
    now: DateTime<Utc>,
) -> Result<Option<String>> {
    slot.validate()?;
    ensure!(
        (TimeDelta::zero()..TimeDelta::minutes(1)).contains(&(now - slot.cutoff)),
        "report outside cutoff window"
    );
    // Commit the broker observation independently so a restart or a failed report
    // transaction can reuse it during this slot or as tomorrow's baseline.
    let invalid = match valuation {
        ValuationRead::Fresh(ref value) => {
            save_valuation(db, scope, canonical_account, slot, value, now).await?
        }
        ValuationRead::Invalid(reason) => Some(reason),
        _ => None,
    };
    let mut tx = db.begin().await?;
    if !pending(&mut tx, scope, slot).await? {
        return Ok(None);
    }
    let current = if invalid.is_none() {
        stored_valuation(&mut tx, scope, slot.cutoff, now).await?
    } else {
        None
    };
    let issue = current.is_none().then(|| {
        invalid.unwrap_or(match valuation {
            ValuationRead::Unavailable(reason) => reason,
            _ => "평가액 저장 기록 없음",
        })
    });
    let currency: Option<String> =
        sqlx::query_scalar("SELECT currency FROM account_report_currency WHERE account_key=$1")
            .bind(scope)
            .fetch_optional(&mut *tx)
            .await?;
    // The live adapter settles in KRW, including before its first successful valuation.
    let unit = currency
        .as_deref()
        .or_else(|| scope.starts_with("upbit:production:").then_some("KRW"));
    let reference = match &slot.kind {
        ReportKind::MidnightSettlement => ReportKind::MidnightSettlement.storage_key(),
        ReportKind::SessionEnd(name) => ReportKind::SessionStart(name.clone()).storage_key(),
        _ => ReportKind::Daily.storage_key(),
    };
    let checkpoint: Option<(Option<BigDecimal>, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT equity,currency,valuation_issue FROM report_checkpoints WHERE account_key=$1
         AND kind=$2 AND cutoff=$3 AND ($4::date IS NULL OR report_day=$4)",
    )
    .bind(scope)
    .bind(reference)
    .bind(slot.period_start)
    .bind((slot.kind == ReportKind::Evening).then_some(slot.day))
    .fetch_optional(&mut *tx)
    .await?;
    let mut baseline = match checkpoint {
        None => Err("같은 시각의 보고 기록 없음".to_owned()),
        Some((_, _, Some(issue))) => Err(issue),
        Some((None, _, _)) => Err("보고서에 평가액 기록 없음".to_owned()),
        Some((Some(equity), Some(currency), _)) if Some(currency.as_str()) == unit => Ok(equity),
        _ => Err("평가 통화 불일치".to_owned()),
    };
    if baseline.is_err()
        && matches!(
            slot.kind,
            ReportKind::Daily | ReportKind::Evening | ReportKind::MidnightSettlement
        )
        && let Some(sample) = stored_valuation(&mut tx, scope, slot.period_start, now).await?
    {
        baseline = Ok(sample.equity);
    }
    let prior = baseline.as_ref().ok();
    let stats = fills(&mut tx, scope, slot, unit).await?;
    let equity = current.as_ref().map(|v| &v.equity);
    let delta = equity
        .zip(prior)
        .map(|(latest, previous)| latest - previous);
    let send = slot.kind != ReportKind::MidnightSettlement
        && (slot.kind != ReportKind::Evening || delta.as_ref().is_some_and(|d| d != 0));
    let row = sqlx::query(
        "INSERT INTO report_checkpoints(account_key,kind,report_day,cutoff,period_start,currency,equity,
         valuation_at,prior_equity,buy_orders,sell_orders,buy_value,sell_value,attempted,valuation_issue,fees)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16) ON CONFLICT DO NOTHING",
    )
    .bind(scope)
    .bind(slot.kind.storage_key())
    .bind(slot.day)
    .bind(slot.cutoff)
    .bind(slot.period_start)
    .bind(unit)
    .bind(equity)
    .bind(current.as_ref().map(|v| v.observed_at))
    .bind(prior)
    .bind(stats.buy_orders)
    .bind(stats.sell_orders)
    .bind(&stats.buy_value)
    .bind(&stats.sell_value)
    .bind(send)
    .bind(issue)
    .bind(&stats.fees)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    if row.rows_affected() == 0 || !send {
        return Ok(None);
    }
    let percent = match (delta.as_ref(), prior) {
        (Some(d), Some(p)) if p > 0 => format!("{}%", ((d * 100u8) / p).round(2)),
        (Some(_), Some(p)) => format!("계산불가 (기준 평가액 {})", amount(Some(p), unit)),
        _ => "확인불가".into(),
    };
    let (title, baseline_label) = match &slot.kind {
        ReportKind::MidnightSettlement => return Ok(None),
        ReportKind::Daily => ("📊 일일 계좌 보고".into(), "전일평가액"),
        ReportKind::Evening => ("🌙 저녁 평가 비교".into(), "아침평가액"),
        ReportKind::SessionStart(name) => (format!("🔔 {name} 세션 시작"), "기준평가액"),
        ReportKind::SessionEnd(name) => (format!("🏁 {name} 세션 종료"), "기준평가액"),
    };
    let mut message = format!(
        "{title} : {}\n{baseline_label} : {}\n현재평가액 : {}\n평가액 증감 : {}\n증감률 : {percent}\n매수 체결 : {}건 ({})\n매도 체결 : {}건 ({})\n체결 수수료 : {}\n평가 기준 : {VALUATION_BASIS}",
        slot.day,
        amount(prior, unit),
        amount(equity, unit),
        amount(delta.as_ref(), unit),
        stats.buy_orders,
        amount(stats.buy_value.as_ref(), unit),
        stats.sell_orders,
        amount(stats.sell_value.as_ref(), unit),
        amount(stats.fees.as_ref(), unit),
    );
    if let Some(reason) = issue {
        message.push_str(&format!("\n⚠️ 평가 상태 : {reason}"));
    }
    if stats.fees.is_none() {
        message.push_str("\n수수료 기준 : 보고 기간의 체결 수수료를 같은 통화로 확인할 수 없음");
    }
    if slot.kind == ReportKind::Daily
        && let Err(reason) = baseline
    {
        message.push_str(&format!("\n비교 기준 : 전일 {reason}"));
    }
    Ok(Some(message))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_report_amounts_with_grouped_digits_and_currency() {
        for (value, currency, expected) in [
            ("3000000", "KRW", "3,000,000 원"),
            ("-1234567.8900", "USD", "-1,234,567.89 USD"),
            ("-123", "KRW", "-123 원"),
            ("0", "KRW", "0 원"),
            ("1e-8", "KRW", "0 원"),
            ("-1234.99", "KRW", "-1,234 원"),
        ] {
            let value = value.parse::<BigDecimal>().unwrap();
            assert_eq!(amount(Some(&value), Some(currency)), expected);
        }
    }
}
