CREATE TABLE broker_account_registration (
    account_scope text PRIMARY KEY,
    registered boolean NOT NULL
);
CREATE UNIQUE INDEX one_registered_broker_account
    ON broker_account_registration (registered) WHERE registered;

-- A deployment upgraded from the manual account setting must retain its journal owner.
WITH known AS (
    SELECT account_key FROM order_intents
    UNION SELECT account_key FROM operational_audit
    UNION SELECT account_key FROM account_positions
    UNION SELECT account_key FROM account_snapshots
    UNION SELECT account_key FROM reconciliations
    UNION SELECT account_key FROM account_report_currency
    UNION SELECT account_key FROM report_checkpoints
    UNION SELECT account_key FROM operator_requests
    UNION SELECT account_key FROM operator_controls
    UNION SELECT account_key FROM local_operator_requests
    UNION SELECT account_key FROM portfolio_switches
)
INSERT INTO broker_account_registration (account_scope, registered)
SELECT account_key, count(*) OVER () = 1 FROM known;
