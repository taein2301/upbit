-- NULL holding means no authenticated, consistent initial position has been seen.
CREATE TABLE account_positions (
    account_key TEXT NOT NULL,
    symbol TEXT NOT NULL,
    holding NUMERIC,
    revision BIGINT NOT NULL DEFAULT 0,
    last_snapshot_at TIMESTAMPTZ,
    zero_candidate_at TIMESTAMPTZ,
    zero_candidate_revision BIGINT,
    block_reason TEXT,
    PRIMARY KEY (account_key, symbol)
);

-- A change and subsequent return to the same quantity must still invalidate
-- the earlier sample. Enforce the revision at the row rather than trusting
-- each holder of a database connection to advance it.
CREATE FUNCTION advance_position_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.revision := OLD.revision + 1;
    NEW.zero_candidate_at := NULL;
    NEW.zero_candidate_revision := NULL;
    RETURN NEW;
END;
$$;
CREATE TRIGGER position_quantity_changed BEFORE UPDATE OF holding ON account_positions
    FOR EACH ROW WHEN (OLD.holding IS DISTINCT FROM NEW.holding)
    EXECUTE FUNCTION advance_position_revision();

CREATE TABLE account_snapshots (
    account_key TEXT NOT NULL,
    symbol TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    holding NUMERIC NOT NULL,
    available NUMERIC CHECK (available >= 0),
    open_orders JSONB NOT NULL,
    PRIMARY KEY (account_key, symbol, observed_at)
);

CREATE TABLE reconciliations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_key TEXT NOT NULL,
    symbol TEXT NOT NULL,
    checked_at TIMESTAMPTZ NOT NULL,
    snapshot_at TIMESTAMPTZ,
    prior_holding NUMERIC,
    broker_holding NUMERIC,
    local_open_orders JSONB,
    reason TEXT,
    action TEXT NOT NULL CHECK (action IN ('initialized','matched','blocked','zero_corrected'))
);

-- Broker-provided values use the venue's contract multiplier and currency.
ALTER TABLE orders
    ADD COLUMN turnover NUMERIC, ADD COLUMN turnover_currency TEXT, ADD COLUMN turnover_source TEXT,
    ADD COLUMN fees NUMERIC, ADD COLUMN fee_currency TEXT, ADD COLUMN fee_source TEXT;

-- Cumulative order snapshots can advance even when a venue supplies no trade ID.
-- They are confirmed quantity changes, independent of the venue's fill IDs.
CREATE TABLE order_fill_changes (
    account_key TEXT NOT NULL,
    broker_order_id TEXT NOT NULL,
    side TEXT NOT NULL,
    confirmed_at TIMESTAMPTZ NOT NULL,
    prior_filled NUMERIC NOT NULL,
    cumulative_filled NUMERIC NOT NULL CHECK (cumulative_filled > prior_filled),
    prior_turnover NUMERIC, prior_turnover_currency TEXT,
    turnover NUMERIC, turnover_currency TEXT, turnover_source TEXT,
    prior_fees NUMERIC, prior_fee_currency TEXT,
    fees NUMERIC, fee_currency TEXT, fee_source TEXT,
    PRIMARY KEY (account_key, broker_order_id, cumulative_filled)
);
CREATE INDEX order_fill_changes_report ON order_fill_changes(account_key, confirmed_at);

-- Existing average prices alone cannot determine a contract's notional amount.
WITH historical AS (
    SELECT f.*, i.side,
        max(cumulative_filled) OVER (PARTITION BY f.account_key, f.broker_order_id
            ORDER BY f.observed_at, cumulative_filled, f.fill_id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS earlier
    FROM fills f JOIN orders o USING (account_key,broker_order_id)
    JOIN order_intents i USING (account_key,client_order_id)
)
INSERT INTO order_fill_changes(account_key,broker_order_id,side,confirmed_at,prior_filled,cumulative_filled)
SELECT account_key, broker_order_id, side, observed_at, coalesce(earlier,0), cumulative_filled
FROM historical WHERE cumulative_filled > coalesce(earlier,0);

CREATE FUNCTION record_confirmed_fill_change() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    intent order_intents%ROWTYPE;
    quantity_delta NUMERIC := NEW.filled - coalesce(OLD.filled, 0);
BEGIN
    IF quantity_delta = 0 THEN
        -- A venue may supply a previously missing fee or gross amount on the
        -- next read of the same cumulative quantity.
        UPDATE order_fill_changes SET turnover=NEW.turnover, turnover_currency=NEW.turnover_currency,
            turnover_source=NEW.turnover_source, fees=NEW.fees, fee_currency=NEW.fee_currency,
            fee_source=NEW.fee_source WHERE account_key=NEW.account_key
            AND broker_order_id=NEW.broker_order_id AND cumulative_filled=NEW.filled;
        RETURN NEW;
    END IF;
    SELECT * INTO STRICT intent FROM order_intents
        WHERE account_key = NEW.account_key AND client_order_id = NEW.client_order_id;
    INSERT INTO order_fill_changes
        (account_key,broker_order_id,side,confirmed_at,prior_filled,cumulative_filled,
         prior_turnover,prior_turnover_currency,turnover,turnover_currency,turnover_source,
         prior_fees,prior_fee_currency,fees,fee_currency,fee_source)
        VALUES (NEW.account_key,NEW.broker_order_id,intent.side,clock_timestamp(),coalesce(OLD.filled,0),NEW.filled,
         OLD.turnover,OLD.turnover_currency,NEW.turnover,NEW.turnover_currency,NEW.turnover_source,
         OLD.fees,OLD.fee_currency,NEW.fees,NEW.fee_currency,NEW.fee_source);
    UPDATE account_positions SET
        holding = holding + CASE WHEN intent.side = 'BUY' THEN quantity_delta ELSE -quantity_delta END
    WHERE account_key = NEW.account_key AND symbol = intent.symbol;
    RETURN NEW;
END;
$$;
CREATE TRIGGER advance_confirmed_fill AFTER UPDATE OF filled, turnover, fees ON orders
    FOR EACH ROW WHEN (NEW.filled > coalesce(OLD.filled, 0) OR
        (NEW.filled = OLD.filled AND NEW.filled > 0 AND
        (NEW.turnover,NEW.turnover_currency,NEW.turnover_source,NEW.fees,NEW.fee_currency,NEW.fee_source)
        IS DISTINCT FROM (OLD.turnover,OLD.turnover_currency,OLD.turnover_source,OLD.fees,OLD.fee_currency,OLD.fee_source)))
    EXECUTE FUNCTION record_confirmed_fill_change();

-- An order can open and close between two account reads without filling.
-- Its acceptance still breaks the uninterrupted empty-order observation pair.
CREATE FUNCTION invalidate_zero_candidate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE account_positions p SET zero_candidate_at=NULL, zero_candidate_revision=NULL
    FROM order_intents i WHERE (i.account_key,i.client_order_id)=(NEW.account_key,NEW.client_order_id)
      AND (p.account_key,p.symbol)=(i.account_key,i.symbol) AND p.zero_candidate_at IS NOT NULL;
    RETURN NEW;
END;
$$;
CREATE TRIGGER accepted_during_reconciliation AFTER INSERT ON orders
    FOR EACH ROW EXECUTE FUNCTION invalidate_zero_candidate();

CREATE TABLE account_report_currency (
    account_key TEXT PRIMARY KEY,
    currency TEXT NOT NULL
);

CREATE TABLE account_valuations (
    account_key TEXT NOT NULL REFERENCES account_report_currency,
    observed_at TIMESTAMPTZ NOT NULL,
    currency TEXT NOT NULL,
    equity NUMERIC NOT NULL,
    source TEXT NOT NULL,
    PRIMARY KEY (account_key, observed_at)
);

CREATE TABLE report_checkpoints (
    account_key TEXT NOT NULL,
    kind TEXT NOT NULL,
    report_day DATE NOT NULL,
    cutoff TIMESTAMPTZ NOT NULL,
    period_start TIMESTAMPTZ NOT NULL,
    currency TEXT,
    equity NUMERIC,
    valuation_at TIMESTAMPTZ,
    prior_equity NUMERIC,
    buy_orders BIGINT NOT NULL,
    sell_orders BIGINT NOT NULL,
    buy_value NUMERIC,
    sell_value NUMERIC,
    fees NUMERIC,
    attempted BOOLEAN NOT NULL,
    valuation_issue TEXT,
    PRIMARY KEY (account_key, kind, cutoff),
    UNIQUE (account_key, kind, report_day),
    FOREIGN KEY (account_key, valuation_at) REFERENCES account_valuations(account_key, observed_at)
);
