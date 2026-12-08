ALTER TABLE order_intents DROP CONSTRAINT order_intents_kind_check;
ALTER TABLE order_intents ADD CHECK (kind IN ('LIMIT','MARKET') OR
    (kind='MARKET_CASH' AND side='BUY' AND currency='KRW'));
-- For a cash-denominated market buy the base quantity is unknown at acceptance.
ALTER TABLE orders ALTER COLUMN order_quantity DROP NOT NULL;

CREATE TABLE portfolio_switches (
    account_key text PRIMARY KEY,
    request_id text NOT NULL,
    source text NOT NULL,
    target text NOT NULL,
    sent_at timestamptz NOT NULL
);

ALTER TABLE reconciliations DROP CONSTRAINT reconciliations_action_check;
ALTER TABLE reconciliations ADD CHECK (action IN ('initialized','matched','blocked','zero_corrected','external_position'));

CREATE TABLE pending_liquidations (
    account_key text PRIMARY KEY,
    request_id text NOT NULL,
    watched_order text NOT NULL,
    FOREIGN KEY (account_key, watched_order) REFERENCES orders (account_key, broker_order_id)
);
