-- Incremental load: watermark extract -> dedupe -> MERGE -> save watermark.
-- Everything is in ONE transaction: the MERGE and the watermark commit together or not at all.
-- Optional variables: cents_divisor (default 100; the "bug" uses 1000), fail (true = simulate a crash)

BEGIN TRANSACTION;

-- 1. Window: last committed watermark (minus 10 min lookback) up to max(ingested_at) frozen now
SET VARIABLE wm = (
    SELECT coalesce(max(watermark), TIMESTAMP '1900-01-01')
    FROM ctl_watermarks
    WHERE job_name = 'orders_incremental' AND status = 'SUCCESS'
);
SET VARIABLE hi = (SELECT coalesce(max(ingested_at), getvariable('wm')) FROM source_orders);

-- 2. Extract on ingested_at (NOT updated_at) + keep the latest version per key
CREATE OR REPLACE TEMP TABLE staged AS
SELECT order_id,
       customer_id,
       round(amount_cents / coalesce(getvariable('cents_divisor'), 100.0), 2) AS amount_usd,
       status,
       updated_at,
       ingested_at
FROM source_orders
WHERE ingested_at >  getvariable('wm') - INTERVAL 10 MINUTE
  AND ingested_at <= getvariable('hi')
QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY updated_at DESC, ingested_at DESC) = 1;

-- 3. MERGE: insert new keys, update only with a strictly newer version
MERGE INTO silver_orders t
USING staged s
   ON t.order_id = s.order_id
WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET
     customer_id = s.customer_id,
     amount_usd  = s.amount_usd,
     status      = s.status,
     updated_at  = s.updated_at,
     ingested_at = s.ingested_at
WHEN NOT MATCHED THEN INSERT (order_id, customer_id, amount_usd, status, updated_at, ingested_at)
     VALUES (s.order_id, s.customer_id, s.amount_usd, s.status, s.updated_at, s.ingested_at);

-- (test hook) simulate a crash after the MERGE, before the watermark is saved
SELECT CASE WHEN getvariable('fail') THEN error('simulated crash after MERGE') END;

-- 4. Save the watermark (same transaction, so only if everything above succeeded)
INSERT INTO ctl_watermarks
SELECT 'orders_incremental',
       getvariable('wm') - INTERVAL 10 MINUTE,
       getvariable('hi'),
       greatest(getvariable('hi'), getvariable('wm')),
       (SELECT count(*) FROM staged),
       'SUCCESS',
       now();

COMMIT;
