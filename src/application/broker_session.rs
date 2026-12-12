use super::{
    AmendmentEvidence, Broker, Identity, SubmitOutcome,
    reconcile::AccountSnapshot,
    reports::{AccountValuation, ReportCalendar},
};
use crate::domain::{MarketQuote, OrderIntent, OrderTerms, OrderUpdate};
use anyhow::Result;
use std::{fmt, future::Future, sync::OnceLock};

/// Return this error (possibly with anyhow context) for an account-wide
/// failure. Recoverable rate limits and read timeouts remain ordinary errors.
#[derive(Clone, Copy, Debug)]
pub enum FatalBrokerError {
    Authentication,
    AccountMismatch,
}

impl fmt::Display for FatalBrokerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Authentication => "거래소 인증이 더 이상 유효하지 않습니다",
            Self::AccountMismatch => "거래소가 응답한 계좌와 서비스에 등록된 계좌가 다릅니다",
        })
    }
}

impl std::error::Error for FatalBrokerError {}

pub(crate) struct BrokerSession<'a, B> {
    adapter: &'a B,
    canonical: String,
    failure: OnceLock<FatalBrokerError>,
}

impl<'a, B> BrokerSession<'a, B> {
    pub fn new(adapter: &'a B, canonical: String) -> Self {
        Self {
            adapter,
            canonical,
            failure: OnceLock::new(),
        }
    }

    pub fn check(&self) -> Result<()> {
        match self.failure.get() {
            Some(error) => Err((*error).into()),
            None => Ok(()),
        }
    }

    fn check_account(&self, account: &str) -> Result<()> {
        if account != self.canonical {
            let _ = self.failure.set(FatalBrokerError::AccountMismatch);
        }
        self.check()
    }

    async fn call<T, F: Future<Output = Result<T>>>(
        &self,
        request: impl FnOnce() -> F,
    ) -> Result<T> {
        self.check()?;
        let result = request().await;
        if let Err(error) = &result
            && let Some(fatal) = error.downcast_ref::<FatalBrokerError>()
        {
            let _ = self.failure.set(*fatal);
        }
        result
    }
}

impl<B: Broker> Broker for BrokerSession<'_, B> {
    async fn refresh_symbol_names(&self) -> Result<()> {
        self.call(|| self.adapter.refresh_symbol_names()).await
    }

    fn symbol_name(&self, symbol: &str) -> Option<String> {
        self.adapter.symbol_name(symbol)
    }

    async fn resolve_symbol(&self, input: &str) -> Result<String> {
        self.call(|| self.adapter.resolve_symbol(input)).await
    }
    fn portfolio_buy_kind(&self) -> Option<crate::domain::Kind> {
        self.adapter.portfolio_buy_kind()
    }
    async fn held_positions(
        &self,
    ) -> Result<std::collections::BTreeMap<String, bigdecimal::BigDecimal>> {
        self.call(|| self.adapter.held_positions()).await
    }
    async fn inventory(
        &self,
    ) -> Result<std::collections::BTreeMap<String, bigdecimal::BigDecimal>> {
        self.call(|| self.adapter.inventory()).await
    }
    async fn last_trade(&self, symbol: &str) -> Result<crate::domain::LastTrade> {
        self.call(|| self.adapter.last_trade(symbol)).await
    }
    async fn account_identity(&self) -> Result<Identity> {
        let identity = self.call(|| self.adapter.account_identity()).await?;
        self.check_account(&identity.canonical_account)?;
        Ok(identity)
    }

    async fn terms(&self, intent: &OrderIntent, original: Option<&str>) -> Result<OrderTerms> {
        let terms = self.call(|| self.adapter.terms(intent, original)).await?;
        self.check_account(&terms.canonical_account)?;
        Ok(terms)
    }

    async fn snapshot(&self, symbol: &str) -> Result<AccountSnapshot> {
        let snapshot = self.call(|| self.adapter.snapshot(symbol)).await?;
        self.check_account(&snapshot.canonical_account)?;
        Ok(snapshot)
    }

    async fn valuation(&self) -> Result<AccountValuation> {
        let value = self.call(|| self.adapter.valuation()).await?;
        self.check_account(&value.canonical_account)?;
        Ok(value)
    }

    async fn market_quote(&self, symbol: &str) -> Result<MarketQuote> {
        self.call(|| self.adapter.market_quote(symbol)).await
    }

    async fn startup_assets(&self) -> Result<super::reports::StartupAssets> {
        let assets = self.call(|| self.adapter.startup_assets()).await?;
        self.check_account(&assets.canonical_account)?;
        Ok(assets)
    }

    fn report_calendar(&self) -> Option<&dyn ReportCalendar> {
        self.check().ok()?;
        self.adapter.report_calendar()
    }

    async fn submit(&self, intent: &OrderIntent) -> Result<SubmitOutcome> {
        self.call(|| self.adapter.submit(intent)).await
    }

    async fn revise(&self, original: &str, intent: &OrderIntent) -> Result<SubmitOutcome> {
        self.call(|| self.adapter.revise(original, intent)).await
    }

    async fn amendment_evidence(
        &self,
        client: &str,
        original: &str,
        accepted: &str,
    ) -> Result<AmendmentEvidence> {
        self.call(|| self.adapter.amendment_evidence(client, original, accepted))
            .await
    }

    async fn lookup(&self, client: &str) -> Result<Option<String>> {
        self.call(|| self.adapter.lookup(client)).await
    }

    async fn fetch(&self, id: &str) -> Result<OrderUpdate> {
        self.call(|| self.adapter.fetch(id)).await
    }

    async fn fetch_updates(&self, id: &str) -> Result<Vec<OrderUpdate>> {
        self.call(|| self.adapter.fetch_updates(id)).await
    }

    async fn cancel(&self, id: &str) -> Result<()> {
        self.call(|| self.adapter.cancel(id)).await
    }
}
