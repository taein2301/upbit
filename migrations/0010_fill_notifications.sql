-- Preserve the broker's cost basis before a sale can empty the position.
ALTER TABLE order_intents
    ADD COLUMN pre_sale_holding numeric,
    ADD COLUMN pre_sale_cost numeric,
    ADD COLUMN position_opened_at timestamptz;
ALTER TABLE account_positions ADD COLUMN position_opened_at timestamptz;
ALTER TABLE orders ADD COLUMN fill_notice_pending boolean NOT NULL DEFAULT false;
CREATE INDEX pending_fill_notices ON orders(account_key) WHERE fill_notice_pending;

-- The existing journal inserts the fill change before applying its quantity to the position.
CREATE FUNCTION remember_position_entry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.side = 'BUY' THEN
        UPDATE account_positions p SET position_opened_at = NEW.confirmed_at
          FROM orders o JOIN order_intents i USING (account_key,client_order_id)
          WHERE o.account_key = NEW.account_key AND o.broker_order_id = NEW.broker_order_id
            AND p.account_key = i.account_key AND p.symbol = i.symbol AND p.holding = 0;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER remember_position_entry AFTER INSERT ON order_fill_changes
    FOR EACH ROW EXECUTE FUNCTION remember_position_entry();

-- All observation paths (poll, recovery, cancel) mark the latest cumulative fill.
-- Existing completed orders are left alone when upgrading.
CREATE FUNCTION queue_fill_notice() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.filled > coalesce(OLD.filled, 0)
       OR (NEW.status = 'filled' AND OLD.status <> 'filled' AND NEW.filled > 0) THEN
        NEW.fill_notice_pending = true;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER queue_fill_notice BEFORE UPDATE OF status, filled ON orders
    FOR EACH ROW EXECUTE FUNCTION queue_fill_notice();
