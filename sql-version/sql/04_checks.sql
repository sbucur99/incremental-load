-- Snapshot used as proof: row count, distinct keys, content hash, current watermark
SELECT count(*)                                   AS rows,
       count(DISTINCT order_id)                   AS distinct_keys,
       left(md5(string_agg(concat_ws('|', order_id, customer_id, amount_usd, status, updated_at, ingested_at),
                           ',' ORDER BY order_id)), 16) AS content_hash,
       (SELECT max(watermark) FROM ctl_watermarks
         WHERE job_name = 'orders_incremental' AND status = 'SUCCESS') AS watermark
FROM silver_orders;

-- Reconciliation: target must equal latest version per key from ALL source rows (correct logic).
-- Returns 0 rows when they match.
WITH expected AS (
    SELECT order_id, customer_id, round(amount_cents / 100.0, 2)::DECIMAL(12, 2) AS amount_usd,
           status, updated_at, ingested_at
    FROM source_orders
    QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY updated_at DESC, ingested_at DESC) = 1
)
(SELECT 'missing_or_wrong_in_target' AS issue, * FROM (SELECT * FROM expected EXCEPT SELECT * FROM silver_orders))
UNION ALL
(SELECT 'extra_in_target', * FROM (SELECT * FROM silver_orders EXCEPT SELECT * FROM expected));
