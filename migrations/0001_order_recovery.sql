CREATE TABLE order_intents (
    account_key TEXT NOT NULL,
    client_order_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('BUY', 'SELL')),
    kind TEXT NOT NULL CHECK (kind IN ('LIMIT', 'MARKET')),
    quantity NUMERIC NOT NULL CHECK (quantity > 0),
    limit_price NUMERIC CHECK (limit_price > 0),
    currency TEXT NOT NULL,
    outcome TEXT NOT NULL DEFAULT 'unknown' CHECK (outcome IN ('unknown', 'accepted', 'rejected')),
    broker_order_id TEXT,
    reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (account_key, client_order_id),
    CHECK ((kind = 'LIMIT') = (limit_price IS NOT NULL)),
    CHECK ((outcome = 'accepted') = (broker_order_id IS NOT NULL))
);

CREATE TABLE orders (
    account_key TEXT NOT NULL,
    broker_order_id TEXT NOT NULL,
    client_order_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'accepted'
        CHECK (status IN ('accepted', 'open', 'partially_filled', 'filled', 'cancelled')),
    filled NUMERIC,
    remaining NUMERIC,
    cancelled_quantity NUMERIC,
    average_price NUMERIC,
    cancel_state TEXT NOT NULL DEFAULT 'none' CHECK (cancel_state IN ('none', 'unknown', 'received')),
    PRIMARY KEY (account_key, broker_order_id),
    UNIQUE (account_key, client_order_id),
    FOREIGN KEY (account_key, client_order_id) REFERENCES order_intents
);

CREATE TABLE fills (
    account_key TEXT NOT NULL,
    broker_order_id TEXT NOT NULL,
    fill_id TEXT NOT NULL,
    cumulative_filled NUMERIC NOT NULL,
    average_price NUMERIC,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (account_key, broker_order_id, fill_id),
    FOREIGN KEY (account_key, broker_order_id) REFERENCES orders
);

CREATE TABLE operational_audit (
    event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    account_key TEXT NOT NULL,
    client_order_id TEXT NOT NULL,
    broker_order_id TEXT,
    event TEXT NOT NULL,
    detail TEXT,
    FOREIGN KEY (account_key, client_order_id) REFERENCES order_intents
);
