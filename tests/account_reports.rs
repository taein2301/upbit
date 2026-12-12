use anyhow::{Result, ensure};
use bigdecimal::BigDecimal;
use chrono::{DateTime, NaiveDate, NaiveTime, TimeDelta, TimeZone, Utc};
use chrono_tz::{America::New_York, Tz};
use sqlx::{Connection, PgConnection, Row};
use std::sync::atomic::{AtomicUsize, Ordering};
use trading_runtime::application::{
    reconcile::{self, AccountSnapshot, OpenOrder},
    reports::{self, AccountValuation, ReportCalendar, ReportKind, ReportSchedule, ReportSlot},
};

const ACCOUNT: &str = "venue:live:account";
const ID: &str = "account";

struct Database {
    db: PgConnection,
    schema: String,
}

impl Database {
    async fn new() -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let schema = format!(
            "upbit_report_test_{}_{}_{}",
            std::process::id(),
            Utc::now().timestamp_micros(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let mut db =
            PgConnection::connect(&std::env::var("UPBIT_INTEGRATION_DATABASE_URL")?).await?;
        sqlx::query(&format!("CREATE SCHEMA {schema}"))
            .execute(&mut db)
            .await?;
        sqlx::query(&format!("SET search_path TO {schema}"))
            .execute(&mut db)
            .await?;
        sqlx::migrate!().run(&mut db).await?;
        Ok(Self { db, schema })
    }

    async fn done(mut self) -> Result<()> {
        sqlx::query(&format!("DROP SCHEMA {} CASCADE", self.schema))
            .execute(&mut self.db)
            .await?;
        Ok(())
    }
}

fn snapshot(symbol: &str, holding: i64, observed_at: DateTime<Utc>) -> AccountSnapshot {
    AccountSnapshot {
        acquisition_cost: None,
        symbol: symbol.into(),
        canonical_account: ID.into(),
        holding: holding.into(),
        observed_at,
        available: None,
        open_orders: vec![],
    }
}

async fn reconcile(
    db: &mut PgConnection,
    snapshot: &AccountSnapshot,
) -> Result<reconcile::Reconciliation> {
    reconcile::apply(
        db,
        ACCOUNT,
        ID,
        &snapshot.symbol,
        snapshot,
        snapshot.observed_at,
    )
    .await
}

#[tokio::test]
async fn only_two_independent_empty_observations_with_an_unchanged_basis_can_correct() -> Result<()>
{
    let mut test = Database::new().await?;
    let db = &mut test.db;
    let at = Utc::now();
    let a = snapshot("A", 5, at);
    assert!(!reconcile(db, &a).await?.blocked);
    let mut zero = snapshot("A", 0, at + TimeDelta::seconds(1));
    assert!(reconcile(db, &zero).await?.blocked);
    assert!(reconcile(db, &zero).await?.blocked);
    reconcile::unavailable(db, ACCOUNT, "A", zero.observed_at).await?;
    zero.observed_at += TimeDelta::seconds(1);
    assert!(reconcile(db, &zero).await?.blocked);
    // A confirmed sell changes the original baseline and invalidates the pair.
    insert_order(db, "A", "SELL", 1).await?;
    fill(db, "A", 1, 10, "filled").await?;
    zero.observed_at += TimeDelta::seconds(1);
    assert!(reconcile(db, &zero).await?.blocked);
    zero.observed_at += TimeDelta::seconds(1);
    // Even a manual basis change and restoration between reads breaks continuity.
    for balance in [3, 4] {
        sqlx::query("UPDATE account_positions SET holding=$1 WHERE symbol='A'")
            .bind(BigDecimal::from(balance))
            .execute(&mut *db)
            .await?;
    }
    assert!(reconcile(db, &zero).await?.blocked);
    zero.observed_at += TimeDelta::seconds(1);
    assert!(reconcile(db, &zero).await?.corrected);
    assert!(!reconcile(db, &zero).await?.corrected);
    let corrected: Vec<BigDecimal> = sqlx::query_scalar(
        "SELECT prior_holding FROM reconciliations WHERE action='zero_corrected'",
    )
    .fetch_all(db)
    .await?;
    assert_eq!(corrected, vec![BigDecimal::from(4)]);
    test.done().await
}

async fn insert_order(
    db: &mut PgConnection,
    symbol: &str,
    side: &str,
    quantity: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO order_intents(account_key,client_order_id,symbol,side,kind,quantity,currency,outcome,broker_order_id)
         VALUES($1,$2,$2,$3,'MARKET',$4,'USD','accepted',$2)",
    )
    .bind(ACCOUNT)
    .bind(symbol)
    .bind(side)
    .bind(BigDecimal::from(quantity))
    .execute(&mut *db)
    .await?;
    sqlx::query(
        "INSERT INTO orders(account_key,client_order_id,broker_order_id,order_quantity)
         VALUES($1,$2,$2,$3)",
    )
    .bind(ACCOUNT)
    .bind(symbol)
    .bind(BigDecimal::from(quantity))
    .execute(db)
    .await?;
    Ok(())
}

async fn fill(
    db: &mut PgConnection,
    symbol: &str,
    cumulative: i64,
    average: i64,
    status: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE orders SET filled=$2,average_price=$3,status=$4,remaining=order_quantity-$2,
         turnover=$2*$3, turnover_currency='USD', turnover_source='venue.total_trade_value',
         fees=$2*0.25, fee_currency='USD', fee_source='venue.cumulative_commissions'
         WHERE broker_order_id=$1",
    )
    .bind(symbol)
    .bind(BigDecimal::from(cumulative))
    .bind(BigDecimal::from(average))
    .bind(status)
    .execute(db)
    .await?;
    Ok(())
}

#[tokio::test]
async fn foreign_orders_unknown_acceptance_and_untrusted_data_block_only_their_symbol() -> Result<()>
{
    let mut test = Database::new().await?;
    let db = &mut test.db;
    let at = Utc::now();
    let mut a = snapshot("A", 0, at);
    a.open_orders.push(OpenOrder {
        broker_order_id: "external".into(),
        remaining: 3.into(),
    });
    assert!(reconcile(db, &a).await?.blocked);
    let b = snapshot("B", 2, at);
    assert!(!reconcile(db, &b).await?.blocked);
    assert_eq!(reconcile::blocked_symbols(db, ACCOUNT).await?[0].0, "A");
    a.open_orders.clear();
    a.observed_at += TimeDelta::seconds(1);
    sqlx::query(
        "INSERT INTO order_intents(account_key,client_order_id,symbol,side,kind,quantity,currency)
         VALUES($1,'pending','A','BUY','MARKET',1,'USD')",
    )
    .bind(ACCOUNT)
    .execute(&mut *db)
    .await?;
    assert!(reconcile(db, &a).await?.blocked);
    sqlx::query("UPDATE order_intents SET outcome='rejected' WHERE client_order_id='pending'")
        .execute(&mut *db)
        .await?;
    insert_order(db, "A", "BUY", 3).await?;
    a.observed_at += TimeDelta::seconds(1);
    a.open_orders.push(OpenOrder {
        broker_order_id: "A".into(),
        remaining: 2.into(),
    });
    assert!(reconcile(db, &a).await?.blocked);
    a.open_orders[0].remaining = 3.into();
    a.observed_at += TimeDelta::seconds(1);
    assert!(!reconcile(db, &a).await?.blocked);
    assert!(
        reconcile::apply(db, ACCOUNT, ID, "B", &b, at + TimeDelta::seconds(60))
            .await?
            .blocked
    );
    let mut invalid = b.clone();
    invalid.canonical_account = "foreign-account".into();
    assert!(reconcile(db, &invalid).await?.blocked);
    assert_eq!(reconcile::blocked_symbols(db, ACCOUNT).await?.len(), 1);
    test.done().await
}

fn valuation(at: DateTime<Utc>, n: i64, currency: &str) -> AccountValuation {
    AccountValuation {
        observed_at: at,
        canonical_account: ID.into(),
        equity: n.into(),
        currency: currency.into(),
        source: "account.total_equity".into(),
    }
}

fn slot(kind: ReportKind, start: DateTime<Utc>, end: DateTime<Utc>) -> ReportSlot {
    ReportSlot {
        kind,
        day: end.date_naive(),
        period_start: start,
        cutoff: end,
    }
}

#[tokio::test]
async fn first_failed_valuation_still_reports_confirmed_krw_fills() -> Result<()> {
    let mut test = Database::new().await?;
    let scope = "upbit:production:account";
    let at = Utc::now();
    sqlx::query(
        "INSERT INTO order_fill_changes(account_key,broker_order_id,side,confirmed_at,
         prior_filled,cumulative_filled,turnover,turnover_currency,fees,fee_currency)
         VALUES ($1,'sale','SELL',$2,0,1,10000,'KRW',5,'KRW')",
    )
    .bind(scope)
    .bind(at)
    .execute(&mut test.db)
    .await?;
    let daily = slot(ReportKind::Daily, at - TimeDelta::days(1), at);
    let message = reports::claim(&mut test.db, scope, ID, &daily, None, at)
        .await?
        .unwrap();
    assert!(
        message.contains("매수 체결 : 0건 (0 원)\n매도 체결 : 1건 (10,000 원)\n체결 수수료 : 5 원"),
        "{message}"
    );
    assert!(message.contains("평가액 조회 실패"), "{message}");
    assert!(
        message.contains("전일 같은 시각의 보고 기록 없음"),
        "{message}"
    );
    // Early deployments stored no currency on a failed first observation.
    sqlx::query("UPDATE report_checkpoints SET currency=NULL WHERE account_key=$1")
        .bind(scope)
        .execute(&mut test.db)
        .await?;
    let next = at + TimeDelta::days(1);
    let message = reports::claim(
        &mut test.db,
        scope,
        ID,
        &slot(ReportKind::Daily, at, next),
        Some(&valuation(next, 0, "KRW")),
        next,
    )
    .await?
    .unwrap();
    assert!(
        message.contains("비교 기준 : 전일 평가액 조회 실패"),
        "{message}"
    );
    assert!(message.contains("현재평가액 : 0 원"), "{message}");
    let after = next + TimeDelta::days(1);
    let message = reports::claim(
        &mut test.db,
        scope,
        ID,
        &slot(ReportKind::Daily, next, after),
        Some(&valuation(after, 10000, "KRW")),
        after,
    )
    .await?
    .unwrap();
    assert!(
        message.contains("평가액 증감 : 10,000 원\n증감률 : 계산불가 (기준 평가액 0 원)"),
        "{message}"
    );
    test.done().await
}

#[tokio::test]
async fn report_failure_preserves_samples_for_restart_and_tomorrows_comparison() -> Result<()> {
    let mut test = Database::new().await?;
    let db = &mut test.db;
    let morning = Utc::now();
    let next = morning + TimeDelta::days(1);
    let previous = slot(ReportKind::Daily, morning - TimeDelta::days(1), morning);
    let today = slot(ReportKind::Daily, morning, next);
    sqlx::query(
        "ALTER TABLE report_checkpoints ADD CONSTRAINT interrupt_report CHECK (NOT attempted)",
    )
    .execute(&mut *db)
    .await?;
    for (round, at, equity) in [(&previous, morning, 6964), (&today, next, 7000)] {
        let observed = at + TimeDelta::seconds(5);
        assert!(
            reports::claim(
                db,
                ACCOUNT,
                ID,
                round,
                Some(&valuation(observed, equity, "KRW")),
                observed
            )
            .await
            .is_err()
        );
    }
    sqlx::query("ALTER TABLE report_checkpoints DROP CONSTRAINT interrupt_report")
        .execute(&mut *db)
        .await?;
    // Earlier candidates must not be selected unless account, currency, time and source match.
    sqlx::query("INSERT INTO account_report_currency VALUES ('other','KRW')")
        .execute(&mut *db)
        .await?;
    sqlx::query(
        "INSERT INTO account_valuations VALUES
        ('other',$2,'KRW',1,'broker'),($1,$2,'USD',2,'broker'),
        ($1,$2 + interval '1 second','KRW',3,''),($1,$2 - interval '1 second','KRW',4,'broker')",
    )
    .bind(ACCOUNT)
    .bind(morning)
    .execute(&mut *db)
    .await?;
    let report = reports::claim(db, ACCOUNT, ID, &today, None, next + TimeDelta::seconds(10))
        .await?
        .unwrap();
    assert!(
        report.contains("전일평가액 : 6,964 원\n현재평가액 : 7,000 원\n평가액 증감 : 36 원"),
        "{report}"
    );
    assert!(!report.contains("평가 상태"), "{report}");
    assert!(!reports::pending(db, ACCOUNT, &today).await?);
    test.done().await
}

#[tokio::test]
async fn dashboard_settlements_use_korean_midnight_and_recover_missed_days() -> Result<()> {
    let mut test = Database::new().await?;
    let db = &mut test.db;
    let seoul = chrono_tz::Asia::Seoul;
    let day = Utc::now().with_timezone(&seoul).date_naive() - TimeDelta::days(4);
    let start = day
        .and_time(NaiveTime::MIN)
        .and_local_timezone(seoul)
        .unwrap()
        .to_utc();
    let end = start + TimeDelta::days(1);
    let opening = ReportSlot::midnight_settlement(start).unwrap();
    let closing = ReportSlot::midnight_settlement(end + TimeDelta::seconds(59)).unwrap();
    assert_eq!(
        (closing.day, closing.period_start, closing.cutoff),
        (day, start, end)
    );
    assert!(ReportSlot::midnight_settlement(end - TimeDelta::microseconds(1)).is_none());
    assert!(ReportSlot::midnight_settlement(end + TimeDelta::minutes(1)).is_none());
    assert!(
        reports::claim(
            db,
            ACCOUNT,
            ID,
            &opening,
            Some(&valuation(start, 1000, "USD")),
            start
        )
        .await?
        .is_none()
    );

    // One order fills across midnight. The amount and fee are cumulative.
    sqlx::query(
        "INSERT INTO order_fill_changes(account_key,broker_order_id,side,confirmed_at,prior_filled,
            cumulative_filled,prior_turnover,prior_turnover_currency,turnover,turnover_currency,
            prior_fees,prior_fee_currency,fees,fee_currency)
         VALUES ($1,'a','BUY',$2,0,1,NULL,NULL,10,'USD',NULL,NULL,1,'USD'),
                ($1,'a','BUY',$3,1,2,10,'USD',30,'USD',1,'USD',3,'USD')",
    )
    .bind(ACCOUNT)
    .bind(start)
    .bind(end)
    .execute(&mut *db)
    .await?;
    let close = valuation(end, 1025, "USD");
    for _ in 0..2 {
        assert!(
            reports::claim(db, ACCOUNT, ID, &closing, Some(&close), end)
                .await?
                .is_none()
        );
        sqlx::query("SELECT backfill_daily_settlements($1)")
            .bind(ACCOUNT)
            .execute(&mut *db)
            .await?;
    }
    let rows = sqlx::query(
        "SELECT settlement_date, buy_orders, buy_value, fees, closing_equity, equity_change_pct, valuation_issue
         FROM daily_settlements WHERE account_key=$1 AND settlement_date BETWEEN $2 AND $2::date+2
         ORDER BY settlement_date"
    ).bind(ACCOUNT).bind(day).fetch_all(&mut *db).await?;
    assert_eq!(rows.len(), 3);
    for (row, (count, gross, fee)) in rows.iter().zip([(1_i64, 10, 1), (1, 20, 2), (0, 0, 0)]) {
        assert_eq!(row.get::<i64, _>("buy_orders"), count);
        assert_eq!(
            row.get::<BigDecimal, _>("buy_value"),
            BigDecimal::from(gross)
        );
        assert_eq!(row.get::<BigDecimal, _>("fees"), BigDecimal::from(fee));
    }
    assert_eq!(
        rows[0].get::<BigDecimal, _>("closing_equity"),
        BigDecimal::from(1025)
    );
    assert_eq!(
        rows[0].get::<BigDecimal, _>("equity_change_pct"),
        BigDecimal::from(25) / 10
    );
    assert!(
        rows[1]
            .get::<Option<BigDecimal>, _>("closing_equity")
            .is_none()
    );
    assert!(
        rows[1]
            .get::<Option<String>, _>("valuation_issue")
            .is_some()
    );
    test.done().await
}

#[tokio::test]
async fn checkpoints_count_orders_once_and_add_only_confirmed_fill_increments() -> Result<()> {
    let mut test = Database::new().await?;
    let db = &mut test.db;
    let morning = Utc::now()
        .date_naive()
        .and_hms_opt(8, 40, 0)
        .unwrap()
        .and_utc();
    let yesterday = morning - TimeDelta::days(1);
    let previous = slot(ReportKind::Daily, yesterday - TimeDelta::days(1), yesterday);
    let first = reports::claim(
        db,
        ACCOUNT,
        ID,
        &previous,
        Some(&valuation(yesterday, 1000, "USD")),
        yesterday,
    )
    .await?
    .unwrap();
    assert!(first.starts_with(&format!(
        "📊 일일 계좌 보고 : {}\n전일평가액 : 확인불가\n현재평가액 : 1,000 USD\n",
        previous.day
    )));
    insert_order(db, "A", "BUY", 3).await?;
    fill(db, "A", 1, 10, "partially_filled").await?;
    fill(db, "A", 1, 10, "partially_filled").await?;
    fill(db, "A", 3, 12, "filled").await?;
    insert_order(db, "B", "SELL", 2).await?;
    fill(db, "B", 2, 15, "filled").await?;
    sqlx::query("UPDATE order_fill_changes SET confirmed_at=$1")
        .bind(morning - TimeDelta::seconds(1))
        .execute(&mut *db)
        .await?;
    let today = slot(ReportKind::Daily, yesterday, morning);
    let message = reports::claim(
        db,
        ACCOUNT,
        ID,
        &today,
        Some(&valuation(morning, 1050, "USD")),
        morning,
    )
    .await?
    .unwrap();
    assert!(
        message.contains("평가액 증감 : 50 USD\n증감률 : 5.00%"),
        "{message}"
    );
    assert!(
        message.contains("매수 체결 : 1건 (36 USD)\n매도 체결 : 1건 (30 USD)"),
        "{message}"
    );
    assert!(message.contains("체결 수수료 : 1.25 USD"), "{message}");
    assert!(!reports::pending(db, ACCOUNT, &today).await?);
    assert!(
        reports::claim(db, ACCOUNT, ID, &today, None, morning)
            .await?
            .is_none()
    );
    let evening = morning + TimeDelta::hours(8);
    let closing = slot(ReportKind::Evening, morning, evening);
    assert!(
        reports::claim(
            db,
            ACCOUNT,
            ID,
            &closing,
            Some(&valuation(evening, 1052, "USD")),
            evening
        )
        .await?
        .unwrap()
        .contains("아침평가액 : 1,050 USD")
    );
    let next = morning + TimeDelta::days(1);
    let tomorrow = slot(ReportKind::Daily, morning, next);
    let message = reports::claim(
        db,
        ACCOUNT,
        ID,
        &tomorrow,
        Some(&valuation(next, 9999, "JPY")),
        next,
    )
    .await?
    .unwrap();
    assert!(message.contains("통화 변경 감지") && message.contains("현재평가액 : 확인불가"));
    let close = next + TimeDelta::hours(8);
    assert!(
        reports::claim(
            db,
            ACCOUNT,
            ID,
            &slot(ReportKind::Evening, next, close),
            Some(&valuation(close, 1040, "USD")),
            close
        )
        .await?
        .is_none()
    );
    let row =
        sqlx::query("SELECT count(*) AS count, max(currency) AS currency FROM account_valuations")
            .fetch_one(db)
            .await?;
    assert_eq!(row.try_get::<i64, _>("count")?, 4);
    assert_eq!(row.try_get::<&str, _>("currency")?, "USD");
    test.done().await
}

struct EarlyClose;
impl ReportCalendar for EarlyClose {
    fn slots_for(&self, date: NaiveDate, tz: Tz) -> Result<Vec<ReportSlot>> {
        if date != NaiveDate::from_ymd_opt(2026, 11, 27).unwrap() {
            return Ok(vec![]);
        }
        ensure!(tz == New_York);
        let cutoff = tz
            .with_ymd_and_hms(2026, 11, 27, 13, 0, 0)
            .unwrap()
            .to_utc();
        let prior = tz
            .with_ymd_and_hms(2026, 11, 25, 16, 0, 0)
            .unwrap()
            .to_utc();
        Ok(vec![slot(ReportKind::Daily, prior, cutoff)])
    }
}

#[test]
fn schedules_follow_dst_early_closes_and_the_whole_first_minute() -> Result<()> {
    let schedule = ReportSchedule {
        timezone: New_York,
        daily: NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
        ..ReportSchedule::default()
    };
    let summer_close = Utc.with_ymd_and_hms(2026, 7, 6, 20, 0, 59).unwrap();
    assert_eq!(schedule.due(summer_close, true, None)?.len(), 1);
    let winter_close = Utc.with_ymd_and_hms(2026, 12, 7, 21, 0, 0).unwrap();
    assert_eq!(schedule.due(winter_close, false, None)?.len(), 1);
    assert!(
        schedule
            .due(winter_close + TimeDelta::minutes(1), true, None)?
            .is_empty()
    );
    let early = Utc.with_ymd_and_hms(2026, 11, 27, 18, 0, 0).unwrap();
    assert_eq!(schedule.due(early, true, Some(&EarlyClose))?.len(), 1);
    assert!(
        schedule
            .due(early - TimeDelta::days(1), true, Some(&EarlyClose))?
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn first_position_waits_for_preexisting_partial_fill_before_capturing_broker_balance()
-> Result<()> {
    let mut test = Database::new().await?;
    let db = &mut test.db;
    insert_order(db, "A", "BUY", 3).await?;
    let mut a = snapshot("A", 8, Utc::now());
    a.open_orders.push(OpenOrder {
        broker_order_id: "A".into(),
        remaining: 2.into(),
    });
    assert!(reconcile(db, &a).await?.blocked);
    fill(db, "A", 1, 10, "partially_filled").await?;
    a.observed_at += TimeDelta::seconds(1);
    assert!(!reconcile(db, &a).await?.blocked);
    fill(db, "A", 3, 12, "filled").await?;
    a.holding = 10.into();
    a.observed_at += TimeDelta::seconds(1);
    a.open_orders.clear();
    assert!(!reconcile(db, &a).await?.blocked);
    test.done().await
}

#[tokio::test]
async fn report_intervals_use_broker_notional_and_preserve_missing_fee_or_amount() -> Result<()> {
    let mut test = Database::new().await?;
    let db = &mut test.db;
    let morning = Utc::now();
    let next = morning + TimeDelta::days(1);
    insert_order(db, "FUT", "BUY", 3).await?;
    // Each of these contracts is quoted per unit, with 100 units per contract.
    fill(db, "FUT", 1, 10, "partially_filled").await?;
    sqlx::query("UPDATE orders SET turnover=1000 WHERE broker_order_id='FUT'")
        .execute(&mut *db)
        .await?;
    fill(db, "FUT", 3, 12, "filled").await?;
    sqlx::query("UPDATE orders SET turnover=3600 WHERE broker_order_id='FUT'")
        .execute(&mut *db)
        .await?;
    insert_order(db, "EQUITY", "SELL", 2).await?;
    fill(db, "EQUITY", 2, 15, "filled").await?;
    sqlx::query("UPDATE orders SET turnover=NULL,fees=NULL WHERE broker_order_id='EQUITY'")
        .execute(&mut *db)
        .await?;
    sqlx::query("UPDATE order_fill_changes SET confirmed_at=CASE WHEN cumulative_filled=1 THEN $1 ELSE $2 END")
        .bind(morning).bind(next).execute(&mut *db).await?;
    let msg = reports::claim(
        db,
        ACCOUNT,
        ID,
        &slot(ReportKind::Daily, morning, next),
        Some(&valuation(next, 1400, "USD")),
        next,
    )
    .await?
    .unwrap();
    assert!(
        msg.contains("매수 체결 : 1건 (2,600 USD)\n매도 체결 : 1건 (확인불가)"),
        "{msg}"
    );
    assert!(msg.contains("체결 수수료 : 확인불가"));
    test.done().await
}

struct ReportingBroker {
    close: DateTime<Utc>,
    valuations: std::cell::Cell<usize>,
    calendar_unavailable: std::cell::Cell<bool>,
}

impl ReportCalendar for ReportingBroker {
    fn slots_for(&self, date: NaiveDate, tz: Tz) -> Result<Vec<ReportSlot>> {
        anyhow::ensure!(
            !self.calendar_unavailable.replace(false),
            "calendar temporarily unavailable"
        );
        Ok(if date == self.close.with_timezone(&tz).date_naive() {
            vec![slot(
                ReportKind::Daily,
                self.close - TimeDelta::days(1),
                self.close,
            )]
        } else {
            vec![]
        })
    }
}

impl trading_runtime::application::Broker for ReportingBroker {
    async fn account_identity(&self) -> Result<trading_runtime::application::Identity> {
        unreachable!("reporting only uses valuation reads")
    }
    async fn submit(
        &self,
        _: &trading_runtime::domain::OrderIntent,
    ) -> Result<trading_runtime::application::SubmitOutcome> {
        unreachable!("reporting only uses valuation reads")
    }
    async fn lookup(&self, _: &str) -> Result<Option<String>> {
        unreachable!("reporting only uses valuation reads")
    }
    async fn fetch(&self, _: &str) -> Result<trading_runtime::domain::OrderUpdate> {
        unreachable!("reporting only uses valuation reads")
    }
    async fn cancel(&self, _: &str) -> Result<()> {
        unreachable!("reporting only uses valuation reads")
    }
    fn report_calendar(&self) -> Option<&dyn ReportCalendar> {
        Some(self)
    }
    async fn valuation(&self) -> Result<AccountValuation> {
        self.valuations.set(self.valuations.get() + 1);
        anyhow::ensure!(self.valuations.get() > 1, "temporary read error");
        Ok(valuation(Utc::now(), 100, "USD"))
    }
}

#[tokio::test]
async fn scheduler_commits_before_delivery_and_skips_a_claimed_round_after_restart() -> Result<()> {
    use tokio::{
        sync::{mpsc, watch},
        time::{Duration, timeout},
    };
    use trading_runtime::{
        adapters::telegram::{NotificationKind, NotificationMode},
        config::Storage,
    };

    let mut test = Database::new().await?;
    let storage = Storage::new(
        std::env::var("UPBIT_INTEGRATION_DATABASE_URL")?,
        test.schema.clone(),
    )?;
    let broker = ReportingBroker {
        close: Utc::now(),
        valuations: Default::default(),
        calendar_unavailable: true.into(),
    };
    let schedule = ReportSchedule::default();
    let (_mode, mode) = watch::channel(NotificationMode::Full);
    let (tx, mut rx) = mpsc::channel(1);
    let worker =
        reports::run_scheduler(&storage, ACCOUNT, ID, &broker, &schedule, mode.clone(), tx);
    let consumer = async {
        let (kind, _) = timeout(Duration::from_secs(5), rx.recv()).await?.unwrap();
        assert_eq!(kind, NotificationKind::RuntimeError);
        let (kind, text) = timeout(Duration::from_secs(5), rx.recv()).await?.unwrap();
        assert_eq!(kind, NotificationKind::DailyReport, "{text}");
        assert!(text.contains("현재평가액 : 100 USD"), "{text}");
        let committed: bool =
            sqlx::query_scalar("SELECT attempted FROM report_checkpoints WHERE kind='daily'")
                .fetch_one(&mut test.db)
                .await?;
        assert!(committed);
        drop(rx);
        Ok::<_, anyhow::Error>(())
    };
    tokio::try_join!(worker, consumer)?;
    let (tx, mut rx) = mpsc::channel(1);
    let restarted = reports::run_scheduler(&storage, ACCOUNT, ID, &broker, &schedule, mode, tx);
    let consumer = async {
        assert!(
            timeout(Duration::from_millis(1100), rx.recv())
                .await
                .is_err()
        );
        drop(rx);
        Ok::<_, anyhow::Error>(())
    };
    tokio::try_join!(restarted, consumer)?;
    assert_eq!(broker.valuations.get(), 2);
    test.done().await
}
