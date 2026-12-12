-- Base ID for both legs of an all-in market operation, including after restart.
ALTER TABLE local_operator_requests ADD COLUMN portfolio_request_id TEXT UNIQUE;
