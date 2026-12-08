use super::*;
use application::{
    AmendmentEvidence,
    reconcile::{AccountSnapshot, OpenOrder},
};
use chrono::{Duration, Utc};
use domain::{Kind, OrderTerms, Side, Status};
use std::cell::RefCell;

struct Venue {
    probe: Probe,
    order: RefCell<Option<(String, BigDecimal)>>,
    in_place: bool,
    price_changes: bool,
    prices_read: Cell<u32>,
    revisions: Cell<u32>,
    lost_ack: bool,
}

impl Venue {
    fn new(account: &str) -> Self {
        Self {
            probe: Probe::new(account),
            order: RefCell::new(None),
            in_place: false,
            price_changes: false,
            prices_read: Cell::new(0),
            revisions: Cell::new(0),
            lost_ack: false,
        }
    }
}

impl Broker for Venue {
    async fn account_identity(&self) -> Result<Identity> {
        self.probe.account_identity().await
    }
    async fn snapshot(&self, symbol: &str) -> Result<AccountSnapshot> {
        let mut snap = self.probe.snapshot(symbol).await?;
        snap.open_orders = self
            .order
            .borrow()
            .iter()
            .map(|(id, qty)| OpenOrder {
                broker_order_id: id.clone(),
                remaining: qty.clone(),
            })
            .collect();
        Ok(snap)
    }
    async fn terms(&self, order: &OrderIntent, original: Option<&str>) -> Result<OrderTerms> {
        let mut terms = self.probe.terms(order, original).await?;
        terms.quantity_step = 1.into();
        let previous = self.prices_read.replace(self.prices_read.get() + 1);
        terms.executable_price = Some(
            if self.price_changes && previous > 0 {
                20
            } else {
                10
            }
            .into(),
        );
        Ok(terms)
    }
    async fn submit(&self, intent: &OrderIntent) -> Result<SubmitOutcome> {
        assert!(self.order.borrow().is_none());
        self.order
            .replace(Some(("old".into(), intent.quantity.clone())));
        Ok(SubmitOutcome::Accepted("old".into()))
    }
    async fn revise(&self, id: &str, intent: &OrderIntent) -> Result<SubmitOutcome> {
        assert_eq!(id, "old");
        self.revisions.set(self.revisions.get() + 1);
        let successor = if self.in_place { "old" } else { "new" };
        self.order
            .replace(Some((successor.into(), intent.quantity.clone())));
        Ok(if self.lost_ack {
            SubmitOutcome::Unknown
        } else {
            SubmitOutcome::Accepted(successor.into())
        })
    }
    async fn amendment_evidence(
        &self,
        client: &str,
        old: &str,
        id: &str,
    ) -> Result<AmendmentEvidence> {
        assert_eq!(client, "amend-1");
        assert_eq!(old, "old");
        let (active, qty) = self.order.borrow().clone().unwrap();
        assert_eq!(active, id);
        let original_updates = if old == id {
            vec![]
        } else {
            let mut u = self.probe.fetch(old).await?;
            // Two more units traded on the original while the change was being acknowledged.
            u.status = Status::Cancelled;
            u.filled = 2.into();
            u.average_price = Some(8700.into());
            u.fill_id = Some("last-original-fill".into());
            u.remaining = 0.into();
            u.cancelled_quantity = Some(8.into());
            vec![u]
        };
        Ok(AmendmentEvidence {
            total_quantity: qty,
            original_updates,
        })
    }
    async fn lookup(&self, client: &str) -> Result<Option<String>> {
        assert_eq!(client, "amend-1");
        Ok(self.order.borrow().as_ref().map(|(id, _)| id.clone()))
    }
    async fn fetch(&self, id: &str) -> Result<OrderUpdate> {
        let (active, qty) = self.order.borrow().clone().unwrap();
        assert_eq!(id, active);
        let mut u = self.probe.fetch(id).await?;
        u.remaining = qty;
        Ok(u)
    }
    async fn cancel(&self, _: &str) -> Result<()> {
        anyhow::bail!("unexpected cancel")
    }
}

#[tokio::test]
async fn recovered_replacement_preserves_racing_fills_and_reuses_the_amendment_id() -> Result<()> {
    let mut db = Database::new().await?;
    let broker = Venue {
        lost_ack: true,
        ..Venue::new(db.storage.schema())
    };
    let mut order = FixtureBroker::recording(&db.storage)?.request().clone();
    order.side = Side::Sell;
    let mut rt = start(&db.storage, &broker.probe.account, &broker).await?;
    rt.submit(&order).await?;
    order.client_order_id = "amend-1".into();
    order.quantity = 6.into();
    order.limit_price = Some(9200.into());
    assert_eq!(rt.revise("old", &order).await?, SubmitOutcome::Unknown);
    rt.shutdown().await?;
    let mut rt = start(&db.storage, &broker.probe.account, &broker).await?;
    assert_eq!(
        rt.revise("old", &order).await?,
        SubmitOutcome::Accepted("new".into())
    );
    rt.refresh("new").await?;
    let old: (BigDecimal, BigDecimal) =
        sqlx::query_as("SELECT filled,cancelled_quantity FROM orders WHERE broker_order_id='old'")
            .fetch_one(&mut db.inspect)
            .await?;
    assert_eq!(old, (2.into(), 8.into()));
    let new: (String, BigDecimal) = sqlx::query_as(
        "SELECT replaces_order_id,remaining FROM orders WHERE broker_order_id='new'",
    )
    .fetch_one(&mut db.inspect)
    .await?;
    assert_eq!(new, ("old".into(), 6.into()));
    assert_eq!(broker.revisions.get(), 1);
    rt.shutdown().await?;
    db.cleanup().await
}

#[tokio::test]
async fn in_place_amendment_changes_effective_amount_without_changing_original_request()
-> Result<()> {
    let mut db = Database::new().await?;
    let broker = Venue {
        in_place: true,
        ..Venue::new(db.storage.schema())
    };
    let mut rt = start(&db.storage, &broker.probe.account, &broker).await?;
    let mut order = FixtureBroker::recording(&db.storage)?.request().clone();
    order.side = Side::Sell;
    rt.submit(&order).await?;
    order.client_order_id = "amend-1".into();
    order.quantity = 5.into();
    assert_eq!(
        rt.revise("old", &order).await?,
        SubmitOutcome::Accepted("old".into())
    );
    rt.refresh("old").await?;
    let sizes:(BigDecimal,BigDecimal)=sqlx::query_as("SELECT i.quantity,o.order_quantity FROM orders o JOIN order_intents i USING(account_key,client_order_id)")
        .fetch_one(&mut db.inspect).await?;
    assert_eq!(sizes, (10.into(), 5.into()));
    assert_eq!(broker.revisions.get(), 1);
    rt.shutdown().await?;
    db.cleanup().await
}

#[tokio::test]
async fn market_buy_rechecks_message_and_budget_with_the_latest_venue_quote() -> Result<()> {
    let db = Database::new().await?;
    let broker = Venue {
        price_changes: true,
        ..Venue::new(db.storage.schema())
    };
    let mut rt = start(&db.storage, &broker.probe.account, &broker).await?;
    let budget = 100.into();
    assert!(
        rt.market_order(
            "stale".into(),
            "TEST",
            "KRW",
            Side::Buy,
            Some(&budget),
            Some(Utc::now() - Duration::seconds(60))
        )
        .await
        .is_err()
    );
    assert_eq!(broker.prices_read.get(), 0);
    let result = rt
        .market_order(
            "changed-price".into(),
            "TEST",
            "KRW",
            Side::Buy,
            Some(&budget),
            Some(Utc::now()),
        )
        .await?;
    assert!(matches!(result,SubmitOutcome::Blocked(reason) if reason.contains("budget")));
    assert!(broker.order.borrow().is_none());
    rt.shutdown().await?;
    db.cleanup().await
}

#[tokio::test]
async fn market_buy_rounds_to_units_and_emergency_sell_refuses_an_open_order() -> Result<()> {
    let db = Database::new().await?;
    let broker = Venue::new(db.storage.schema());
    let mut rt = start(&db.storage, &broker.probe.account, &broker).await?;
    let result = rt
        .market_order(
            "buy".into(),
            "TEST",
            "KRW",
            Side::Buy,
            Some(&99.into()),
            Some(Utc::now()),
        )
        .await?;
    assert_eq!(result, SubmitOutcome::Accepted("old".into()));
    assert_eq!(
        broker.order.borrow().as_ref().unwrap().1,
        BigDecimal::from(9)
    );
    assert!(
        rt.market_order("emergency".into(), "TEST", "KRW", Side::Sell, None, None)
            .await
            .is_err()
    );
    rt.shutdown().await?;
    db.cleanup().await
}

#[tokio::test]
async fn venue_checks_cover_tick_lot_cash_freshness_and_expiring_sessions() -> Result<()> {
    let db = Database::new().await?;
    let broker = Venue::new(db.storage.schema());
    let mut intent = FixtureBroker::recording(&db.storage)?.request().clone();
    let mut terms = broker.terms(&intent, None).await?;
    let now = Utc::now();
    terms.quantity_step = 3.into();
    assert!(terms.validate(&broker.probe.account, &intent, now).is_err());
    terms.quantity_step = 1.into();
    terms.price_step = 7.into();
    assert!(terms.validate(&broker.probe.account, &intent, now).is_err());
    terms.price_step = 1.into();
    terms.available_buying_power = None;
    assert!(terms.validate(&broker.probe.account, &intent, now).is_err());
    terms.available_buying_power = Some(100000.into());
    terms.valid_until = now;
    assert!(terms.validate(&broker.probe.account, &intent, now).is_err());
    terms.valid_until = now + Duration::seconds(1);
    intent.kind = Kind::Market;
    intent.limit_price = None;
    terms.quote_at = Some(now - Duration::seconds(60));
    assert!(terms.validate(&broker.probe.account, &intent, now).is_err());
    terms.quote_at = Some(now + Duration::milliseconds(1));
    assert!(terms.validate(&broker.probe.account, &intent, now).is_err());
    terms.quote_at = Some(now);
    assert!(terms.validate(&broker.probe.account, &intent, now).is_ok());
    terms.supports_client_lookup = false;
    assert!(terms.validate(&broker.probe.account, &intent, now).is_err());
    Ok(())
}
