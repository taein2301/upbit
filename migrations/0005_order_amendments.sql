ALTER TABLE order_intents ADD COLUMN original_order_id TEXT;
ALTER TABLE orders ADD COLUMN order_quantity NUMERIC;
ALTER TABLE orders ADD COLUMN limit_price NUMERIC;
ALTER TABLE orders ADD COLUMN replaces_order_id TEXT;
UPDATE orders o SET order_quantity=i.quantity, limit_price=i.limit_price
FROM order_intents i WHERE (o.account_key,o.client_order_id)=(i.account_key,i.client_order_id);
ALTER TABLE orders ALTER COLUMN order_quantity SET NOT NULL;
ALTER TABLE orders ADD CHECK (order_quantity > 0);
ALTER TABLE orders DROP CONSTRAINT orders_status_check;
ALTER TABLE orders ADD CHECK (status IN ('accepted','open','partially_filled','filled','cancelled','expired','rejected','replaced'));
