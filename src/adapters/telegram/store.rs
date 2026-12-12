use super::{Telegram, TelegramUpdate};
use crate::{
    application::operator::{OperatorCommand, OperatorRequest, parse},
    config::Storage,
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use sqlx::{Connection, PgConnection};

async fn connect(storage: &Storage) -> Result<PgConnection> {
    // The account owner migrates the validated schema before polling starts.
    let options = storage
        .connection_options()?
        .options([("search_path", format!("\"{}\"", storage.schema()))]);
    Ok(PgConnection::connect_with(&options).await?)
}

async fn stopped(db: &mut PgConnection, account: &str) -> Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT buy_stopped FROM operator_controls WHERE account_key=$1")
            .bind(account)
            .fetch_optional(db)
            .await?
            .unwrap_or(false),
    )
}

/// Restore the account gate even if inbound Telegram polling is disabled.
pub async fn load_buy_stop(storage: &Storage, account: &str) -> Result<bool> {
    stopped(&mut connect(storage).await?, account).await
}

pub struct OperatorStore {
    db: PgConnection,
    account: String,
    bot: i64,
    username: String,
    chat: i64,
    manual_buy: bool,
}

impl OperatorStore {
    pub async fn open(
        storage: &Storage,
        account_scope: &str,
        telegram: &Telegram,
        manual_buy: bool,
    ) -> Result<Self> {
        ensure!(!account_scope.is_empty(), "missing operator account scope");
        Ok(Self {
            db: connect(storage).await?,
            account: account_scope.to_owned(),
            bot: telegram.bot_id,
            username: telegram.username.clone(),
            chat: telegram.chat_id,
            manual_buy,
        })
    }

    pub async fn buys_stopped(&mut self) -> Result<bool> {
        stopped(&mut self.db, &self.account).await
    }

    pub async fn offset(&mut self) -> Result<i64> {
        // Telegram retains updates for 24 hours and may restart its ID sequence
        // after a week of inactivity. An expired queue needs no acknowledgment.
        Ok(sqlx::query_scalar("SELECT next_offset FROM telegram_offsets WHERE bot_id=$1 AND updated_at > now() - interval '1 day'")
            .bind(self.bot).fetch_optional(&mut self.db).await?.unwrap_or(0))
    }

    /// Claim each authorized message once. A crash after the commit can leave
    /// an unfinished operator request. Reconcile the deterministic customer ID
    /// rather than dispatching the message a second time.
    pub async fn accept(
        &mut self,
        update: &TelegramUpdate,
        now: DateTime<Utc>,
    ) -> Result<Option<OperatorRequest>> {
        let next = update
            .update_id
            .checked_add(1)
            .context("invalid Telegram update ID")?;
        ensure!(next > 0, "invalid Telegram update ID");
        let parsed = update.message.as_ref().and_then(|message| {
            let sender = message.from.as_ref()?;
            if message.chat.id != self.chat
                || message.message_id <= 0
                || sender.is_bot
                || sender.id <= 0
                || message.sender_chat.is_some()
                || message.sender_business_bot.is_some()
                || message.via_bot.is_some()
                || message.forward_origin.is_some()
            {
                return None;
            }
            let sent_at = DateTime::from_timestamp(message.date, 0)?;
            let command = parse(
                message.text.as_deref()?,
                &self.username,
                self.manual_buy,
                sent_at,
                now,
            )?;
            let owner = message.chat.kind == "private" && sender.id == self.chat;
            (owner || command.read_only()).then_some((
                command,
                message.message_id,
                sender.id,
                sent_at,
            ))
        });
        let mut tx = self.db.begin().await?;
        let advanced = sqlx::query(
            "INSERT INTO telegram_offsets (bot_id, next_offset) VALUES ($1,$2)
             ON CONFLICT (bot_id) DO UPDATE SET next_offset=EXCLUDED.next_offset, updated_at=now()
             WHERE telegram_offsets.next_offset < EXCLUDED.next_offset
             OR telegram_offsets.updated_at <= now() - interval '1 day'",
        )
        .bind(self.bot)
        .bind(next)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        let recognized = parsed.is_some();
        let mut request = None;
        if let Some((command, message_id, sender, sent_at)) = parsed.filter(|_| advanced == 1) {
            let (kind, argument) = command.audit_fields();
            let id: Option<String> = sqlx::query_scalar(
                "INSERT INTO operator_requests (
                    bot_id, chat_id, message_id, account_key, sender_id,
                    sent_at, command, argument, client_order_id
                 )
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8,
                    'tg-' || substr(encode(sha256(convert_to(
                        concat_ws('/', $1::bigint, $2::bigint, $3::bigint),
                        'UTF8')), 'hex'), 1, 32))
                 ON CONFLICT (bot_id, chat_id, message_id) DO NOTHING
                 RETURNING client_order_id",
            )
            .bind(self.bot)
            .bind(self.chat)
            .bind(message_id)
            .bind(&self.account)
            .bind(sender)
            .bind(sent_at)
            .bind(kind)
            .bind(argument)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(client_order_id) = id {
                if matches!(
                    &command,
                    OperatorCommand::Liquidate | OperatorCommand::SetBuyStop(true)
                ) {
                    sqlx::query("DELETE FROM portfolio_switches WHERE account_key=$1")
                        .bind(&self.account)
                        .execute(&mut *tx)
                        .await?;
                }
                if let OperatorCommand::SetBuyStop(value) = &command {
                    sqlx::query(
                        "INSERT INTO operator_controls (account_key, buy_stopped, request_id)
                         VALUES ($1, $2, $3)
                         ON CONFLICT (account_key) DO UPDATE
                         SET buy_stopped = EXCLUDED.buy_stopped, request_id = EXCLUDED.request_id",
                    )
                    .bind(&self.account)
                    .bind(value)
                    .bind(&client_order_id)
                    .execute(&mut *tx)
                    .await?;
                }
                request = Some(OperatorRequest {
                    client_order_id,
                    command,
                });
            }
        }
        tx.commit().await?;
        if request.is_none() {
            let reason = if advanced == 0 || recognized {
                "이미 처리한 업데이트 또는 메시지"
            } else {
                "대화방·발신자·지원 명령 조건 불일치"
            };
            log::debug!(
                "텔레그램 수신 제외 · 업데이트={} · {reason}",
                update.update_id
            );
        }
        Ok(request)
    }

    pub async fn finish(&mut self, request: &OperatorRequest, result: &str) -> Result<()> {
        let rows = sqlx::query(
            "UPDATE operator_requests SET completed_at=now(), result=$3
                    WHERE account_key=$1 AND client_order_id=$2 AND completed_at IS NULL",
        )
        .bind(&self.account)
        .bind(&request.client_order_id)
        .bind(result)
        .execute(&mut self.db)
        .await?
        .rows_affected();
        ensure!(
            rows == 1,
            "operator request is missing or already completed"
        );
        Ok(())
    }
}
