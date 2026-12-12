-- Ordinary reports use (start, end], calendar settlements use [start, end).
CREATE FUNCTION report_fill_totals(p_account text, p_start timestamptz, p_end timestamptz,
    p_currency text, include_start boolean)
RETURNS TABLE (buy_orders bigint, sell_orders bigint, buy_value numeric, sell_value numeric, fees numeric)
LANGUAGE sql STABLE
BEGIN ATOMIC
    WITH period AS (
       SELECT * FROM order_fill_changes WHERE account_key=p_account AND confirmed_at >= p_start AND confirmed_at <= p_end
         AND confirmed_at <> CASE WHEN include_start THEN p_end ELSE p_start END
    ), first_change AS (
       SELECT DISTINCT ON (broker_order_id) * FROM period ORDER BY broker_order_id,cumulative_filled
    ), last_change AS (
       SELECT DISTINCT ON (broker_order_id) * FROM period ORDER BY broker_order_id,cumulative_filled DESC
    ), amounts AS (
       SELECT l.side,
         CASE WHEN l.turnover_currency=p_currency THEN l.turnover -
             CASE WHEN f.prior_filled=0 THEN 0 WHEN f.prior_turnover_currency=p_currency THEN f.prior_turnover END
         END AS value,
         CASE WHEN l.fee_currency=p_currency THEN l.fees -
             CASE WHEN f.prior_filled=0 THEN 0 WHEN f.prior_fee_currency=p_currency THEN f.prior_fees END
         END AS fee
       FROM first_change f JOIN last_change l USING(broker_order_id)
    )
    SELECT count(*) FILTER (WHERE side='BUY') AS buy_orders,
           count(*) FILTER (WHERE side='SELL') AS sell_orders,
       CASE WHEN p_currency IS NOT NULL AND count(*) FILTER
           (WHERE side='BUY' AND (value IS NULL OR value < 0))=0
           THEN coalesce(sum(value) FILTER (WHERE side='BUY'),0) END AS buy_value,
       CASE WHEN p_currency IS NOT NULL AND count(*) FILTER
           (WHERE side='SELL' AND (value IS NULL OR value < 0))=0
           THEN coalesce(sum(value) FILTER (WHERE side='SELL'),0) END AS sell_value,
       CASE WHEN p_currency IS NOT NULL AND count(*)=count(fee) THEN coalesce(sum(fee),0) END AS fees
    FROM amounts;
END;

-- Recover completed calendar days from retained evidence. Reserve the midnight minute
-- for the live valuation. Historical valuations must come from that same minute.
CREATE FUNCTION backfill_daily_settlements(p_account text) RETURNS void
LANGUAGE sql
BEGIN ATOMIC
    WITH first_day AS (
        SELECT (least(
            (SELECT min(confirmed_at) FROM order_fill_changes WHERE account_key=p_account),
            (SELECT min(created_at) FROM order_intents WHERE account_key=p_account),
            (SELECT min(report_day)::timestamp AT TIME ZONE 'Asia/Seoul'
             FROM report_checkpoints WHERE account_key=p_account)
        ) AT TIME ZONE 'Asia/Seoul')::date AS day
    ), missing AS (
        SELECT day + n AS settlement_date
        FROM first_day
        CROSS JOIN LATERAL generate_series(0,
            ((CURRENT_TIMESTAMP - interval '1 minute') AT TIME ZONE 'Asia/Seoul')::date - day - 1
        ) AS series(n)
        WHERE NOT EXISTS (
            SELECT FROM report_checkpoints c WHERE c.account_key=p_account
                AND c.kind='midnight_settlement' AND c.report_day=day+n
        )
    ), periods AS (
        SELECT settlement_date, settlement_date::timestamp AT TIME ZONE 'Asia/Seoul' AS starts,
            (settlement_date + 1)::timestamp AT TIME ZONE 'Asia/Seoul' AS ends
        FROM missing
    ), unit AS (
        SELECT coalesce((SELECT currency FROM account_report_currency WHERE account_key=p_account),
            CASE WHEN p_account LIKE 'upbit:production:%' THEN 'KRW' END) AS currency
    )
    INSERT INTO report_checkpoints (
        account_key, kind, report_day, period_start, cutoff, currency, prior_equity, equity,
        valuation_at, valuation_issue, buy_orders, sell_orders, buy_value, sell_value, fees, attempted
    )
    SELECT p_account, 'midnight_settlement', p.settlement_date, p.starts, p.ends, u.currency,
        opening.equity, closing.equity, closing.observed_at,
        CASE WHEN closing.observed_at IS NULL THEN '자정 평가 기록 없음' END,
        t.buy_orders, t.sell_orders, t.buy_value, t.sell_value, t.fees, false
    FROM periods p CROSS JOIN unit u
    CROSS JOIN LATERAL report_fill_totals(p_account, p.starts, p.ends, u.currency, true) t
    LEFT JOIN LATERAL (
        SELECT equity FROM account_valuations WHERE account_key=p_account AND currency=u.currency
            AND observed_at >= p.starts AND observed_at < p.starts + interval '1 minute'
        ORDER BY observed_at LIMIT 1
    ) opening ON true
    LEFT JOIN LATERAL (
        SELECT equity, observed_at FROM account_valuations WHERE account_key=p_account AND currency=u.currency
            AND observed_at >= p.ends AND observed_at < p.ends + interval '1 minute'
        ORDER BY observed_at LIMIT 1
    ) closing ON true
    ON CONFLICT DO NOTHING;
END;

SELECT backfill_daily_settlements(account_key) FROM (
    SELECT account_key FROM order_fill_changes
    UNION SELECT account_key FROM report_checkpoints
    UNION SELECT account_key FROM order_intents
) accounts;

CREATE VIEW daily_settlements AS
SELECT account_key, report_day AS settlement_date, period_start, cutoff, currency,
    prior_equity AS opening_equity, equity AS closing_equity, equity - prior_equity AS equity_change,
    CASE WHEN prior_equity > 0 THEN round((equity - prior_equity) * 100 / prior_equity, 2) END AS equity_change_pct,
    valuation_at, valuation_issue, buy_orders, sell_orders, buy_value, sell_value, fees
FROM report_checkpoints
WHERE kind='midnight_settlement';
