CREATE TABLE telegram_offsets (
    bot_id BIGINT PRIMARY KEY,
    next_offset BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE operator_requests (
    bot_id BIGINT NOT NULL,
    chat_id BIGINT NOT NULL,
    message_id BIGINT NOT NULL,
    account_key TEXT NOT NULL,
    sender_id BIGINT NOT NULL,
    sent_at TIMESTAMPTZ NOT NULL,
    command TEXT NOT NULL,
    argument TEXT,
    client_order_id TEXT NOT NULL UNIQUE,
    claimed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    result TEXT,
    PRIMARY KEY (bot_id, chat_id, message_id)
);

CREATE TABLE operator_controls (
    account_key TEXT PRIMARY KEY,
    buy_stopped BOOLEAN NOT NULL,
    request_id TEXT NOT NULL REFERENCES operator_requests(client_order_id)
);
