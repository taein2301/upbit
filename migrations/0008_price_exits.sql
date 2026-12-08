CREATE SEQUENCE price_exit_period_seq AS bigint;
ALTER TABLE account_positions ADD COLUMN holding_period bigint;
ALTER TABLE order_intents
    ADD COLUMN exit_period bigint,
    ADD COLUMN exit_reason text,
    ADD CHECK ((exit_reason IS NULL) = (exit_period IS NULL)),
    ADD CHECK (exit_period IS NULL OR
        (side = 'SELL' AND kind = 'MARKET' AND exit_reason IN ('손절','익절')));
CREATE INDEX price_exit_attempts ON order_intents (account_key, exit_period, created_at DESC)
    WHERE exit_period IS NOT NULL;
