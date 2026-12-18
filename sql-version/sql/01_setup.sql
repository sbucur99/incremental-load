-- Source: every change lands as a new row version (append-only, like bronze)
CREATE TABLE IF NOT EXISTS source_orders (
    order_id      BIGINT,
    customer_id   BIGINT,
    amount_cents  BIGINT,
    status        VARCHAR,
    updated_at    TIMESTAMP,   -- business change time (can be late / out of order)
    ingested_at   TIMESTAMP    -- system time the row landed (only moves forward)
);

-- Target: one row per order_id, latest version wins
CREATE TABLE IF NOT EXISTS silver_orders (
    order_id      BIGINT PRIMARY KEY,
    customer_id   BIGINT,
    amount_usd    DECIMAL(12, 2),
    status        VARCHAR,
    updated_at    TIMESTAMP,
    ingested_at   TIMESTAMP
);

-- Watermark log: append-only, one row per SUCCESSFUL run
CREATE TABLE IF NOT EXISTS ctl_watermarks (
    job_name       VARCHAR,
    window_start   TIMESTAMP,
    window_end     TIMESTAMP,
    watermark      TIMESTAMP,
    rows_extracted BIGINT,
    status         VARCHAR,
    committed_at   TIMESTAMP
);
