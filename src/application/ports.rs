use crate::domain::{OrderIntent, OrderTerms, OrderUpdate};
use anyhow::{Result, ensure};

pub struct Identity {
    adapter: String,
    environment: String,
    pub account_key: String,
    pub canonical_account: String,
    pub(crate) upbit_key_hashes: Option<Vec<String>>,
}

impl Identity {
    pub fn new(
        adapter: &str,
        environment: &str,
        account_key: &str,
        canonical_account: &str,
    ) -> Self {
        Self {
            adapter: adapter.into(),
            environment: environment.into(),
            account_key: account_key.into(),
            canonical_account: canonical_account.into(),
            upbit_key_hashes: None,
        }
    }

    pub fn with_upbit_key_hashes(mut self, keys: Vec<String>) -> Self {
        self.upbit_key_hashes = Some(keys);
        self
    }

    pub(crate) fn venue_matches(&self, venue: &str, env: &str) -> bool {
        self.adapter == venue && self.environment == env
    }
    pub(crate) fn account_scope(&self, expected: &str) -> Result<String> {
        ensure!(
            self.account_key == expected && !expected.trim().is_empty(),
            "authenticated broker account does not match configuration"
        );
        ensure!(
            !self.canonical_account.trim().is_empty()
                && [&self.adapter, &self.environment]
                    .iter()
                    .all(|s| !s.trim().is_empty() && !s.contains(':')),
            "invalid authenticated account identity"
        );
        Ok(format!(
            "{}:{}:{}",
            self.adapter, self.environment, self.canonical_account
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubmitOutcome {
    Accepted(String),
    Rejected(String),
    Blocked(String),
    Unknown,
}

/// A broker acknowledgement leaves the order open until a status update
/// confirms its final quantities.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelOutcome {
    Received,
    Unknown,
    AlreadyTerminal,
}

/// Broker-confirmed lifetime quantity for an amendment. A replacement must
/// also provide the final observations for the retired order, including any
/// fills which raced the change. An in-place amendment leaves this list empty.
pub struct AmendmentEvidence {
    pub total_quantity: bigdecimal::BigDecimal,
    pub original_updates: Vec<OrderUpdate>,
}

/// An authenticated, account-scoped broker. Only an explicit broker rejection
/// is definitive. Transport errors leave an intent eligible for lookup.
#[allow(async_fn_in_trait)]
pub trait Broker {
    /// Run the venue's receive-only feed for the lifetime of the service.
    async fn stream(&self, _feed: &super::realtime::Realtime) -> Result<()> {
        std::future::pending().await
    }

    /// Use only cached metadata here so displaying a log never delays an order.
    fn symbol_name(&self, _symbol: &str) -> Option<String> {
        None
    }
    fn symbol_label(&self, symbol: &str) -> String {
        let name = self.symbol_name(symbol);
        format!("{symbol}({})", name.as_deref().unwrap_or("종목명 미확인"))
    }
    async fn refresh_symbol_names(&self) -> Result<()> {
        Ok(())
    }

    /// Resolve an operator's instrument name to the code used in orders and holdings.
    async fn resolve_symbol(&self, input: &str) -> Result<String> {
        Ok(input.to_owned())
    }
    /// Select the buy denomination for brokers enforcing a single spot position.
    fn portfolio_buy_kind(&self) -> Option<crate::domain::Kind> {
        None
    }
    /// Read portfolio holdings for monitoring, including funds reserved by open orders.
    async fn held_positions(
        &self,
    ) -> Result<std::collections::BTreeMap<String, bigdecimal::BigDecimal>> {
        anyhow::bail!("whole-account holdings unavailable")
    }
    /// All positive spot holdings after checking for open orders across the account.
    async fn inventory(
        &self,
    ) -> Result<std::collections::BTreeMap<String, bigdecimal::BigDecimal>> {
        anyhow::bail!("whole-account inventory unavailable")
    }
    /// Latest actual trade on the requested market, with its venue execution time.
    async fn last_trade(&self, _symbol: &str) -> Result<crate::domain::LastTrade> {
        anyhow::bail!("last trade unavailable")
    }
    async fn account_identity(&self) -> Result<Identity>;
    /// Optional proof for legacy journals that only recorded a main-pocket UUID hash.
    async fn legacy_pocket_key(&self) -> Result<String> {
        anyhow::bail!("adapter cannot verify a legacy pocket")
    }
    /// Read-only, authenticated broker checks; for amendments include any
    /// quantity reserved by the parent order in the executable allowance.
    async fn terms(
        &self,
        _intent: &OrderIntent,
        _original_order_id: Option<&str>,
    ) -> Result<OrderTerms> {
        anyhow::bail!("adapter does not provide verified order permissions")
    }
    async fn snapshot(&self, _symbol: &str) -> Result<super::reconcile::AccountSnapshot> {
        anyhow::bail!("adapter does not provide an account snapshot")
    }
    async fn market_quote(&self, _symbol: &str) -> Result<crate::domain::MarketQuote> {
        anyhow::bail!("market data unavailable")
    }
    async fn valuation(&self) -> Result<super::reports::AccountValuation> {
        anyhow::bail!("account valuation unavailable")
    }
    async fn startup_assets(&self) -> Result<super::reports::StartupAssets> {
        let value =
            tokio::time::timeout(std::time::Duration::from_secs(5), self.valuation()).await??;
        ensure!(
            value.currency == "KRW"
                && !value.source.trim().is_empty()
                && crate::domain::recent(value.observed_at, chrono::Utc::now()),
            "계좌 평가 정보 확인 불가"
        );
        Ok(super::reports::StartupAssets {
            canonical_account: value.canonical_account,
            total: Some(value.equity),
            ..Default::default()
        })
    }
    fn report_calendar(&self) -> Option<&dyn super::reports::ReportCalendar> {
        None
    }
    /// The amendment ID must support lookup after a lost response. Quantity
    /// denotes the desired remaining amount. A replacement ID starts at zero
    /// cumulative fill; the original keeps all of its own fills.
    async fn revise(&self, _original: &str, _request: &OrderIntent) -> Result<SubmitOutcome> {
        Ok(SubmitOutcome::Rejected(
            "adapter does not support recoverable amendments".into(),
        ))
    }
    /// Read-only lookup for the exact amendment, available after restart.
    async fn amendment_evidence(
        &self,
        _client: &str,
        _original: &str,
        _accepted_id: &str,
    ) -> Result<AmendmentEvidence> {
        anyhow::bail!("unable to verify amended order terms")
    }
    async fn submit(&self, intent: &OrderIntent) -> Result<SubmitOutcome>;
    async fn lookup(&self, client_order_id: &str) -> Result<Option<String>>;
    async fn fetch(&self, broker_order_id: &str) -> Result<OrderUpdate>;
    /// Adapters with paged execution feeds can return all observations since the
    /// last confirmed snapshot. Repeated trade IDs are safe to return.
    async fn fetch_updates(&self, id: &str) -> Result<Vec<OrderUpdate>> {
        Ok(vec![self.fetch(id).await?])
    }
    async fn cancel(&self, broker_order_id: &str) -> Result<()>;
}
