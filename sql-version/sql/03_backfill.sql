-- Backfill one window [window_start, window_end) on ingested_at, with the corrected logic.
-- Required variables: window_start, window_end. Never touches the incremental watermark.

BEGIN TRANSACTION;

CREATE OR REPLACE TEMP TABLE staged AS
SELECT order_id,
       customer_id,
       round(amount_cents / 100.0, 2) AS amount_usd,
       status,
       updated_at,
       ingested_at
FROM source_orders
WHERE ingested_at >= getvariable('window_start')
  AND ingested_at <  getvariable('window_end')
QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY updated_at DESC, ingested_at DESC) = 1;

-- Same version may be rewritten ONLY if the recomputed values differ; never go backwards.
MERGE INTO silver_orders t
USING staged s
   ON t.order_id = s.order_id
WHEN MATCHED AND (
        s.updated_at > t.updated_at
     OR (s.updated_at = t.updated_at AND (s.amount_usd  IS DISTINCT FROM t.amount_usd
                                       OR s.status      IS DISTINCT FROM t.status
                                       OR s.customer_id IS DISTINCT FROM t.customer_id))
     ) THEN UPDATE SET
     customer_id = s.customer_id,
     amount_usd  = s.amount_usd,
     status      = s.status,
     updated_at  = s.updated_at,
     ingested_at = s.ingested_at
WHEN NOT MATCHED THEN INSERT (order_id, customer_id, amount_usd, status, updated_at, ingested_at)
     VALUES (s.order_id, s.customer_id, s.amount_usd, s.status, s.updated_at, s.ingested_at);

-- Audit only: separate job name, so the incremental watermark is unaffected
INSERT INTO ctl_watermarks
SELECT 'orders_backfill', getvariable('window_start'), getvariable('window_end'),
       getvariable('window_end'), (SELECT count(*) FROM staged), 'SUCCESS', now();

COMMIT;
