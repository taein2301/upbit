CREATE TABLE local_operator_requests (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_key TEXT NOT NULL,
    operator_uid BIGINT NOT NULL,
    requested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    request JSONB NOT NULL,
    reason TEXT,
    completed_at TIMESTAMPTZ,
    succeeded BOOLEAN,
    result TEXT
);
