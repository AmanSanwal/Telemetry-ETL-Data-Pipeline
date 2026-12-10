-- 1. Silver Layer: Deduplicated, typed, and cleaned event records
CREATE TABLE IF NOT EXISTS silver_events (
    event_id VARCHAR PRIMARY KEY,
    event_ts TIMESTAMP NOT NULL,
    event_date DATE NOT NULL,
    service_name VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    latency_ms DOUBLE NOT NULL,
    tokens_processed INTEGER NOT NULL
);

INSERT OR REPLACE INTO silver_events
WITH ranked_events AS (
    SELECT
        event_id,
        CAST(timestamp AS TIMESTAMP) AS event_ts,
        CAST(CAST(timestamp AS TIMESTAMP) AS DATE) AS event_date,
        service_name,
        status,
        CAST(latency_ms AS DOUBLE) AS latency_ms,
        CAST(tokens_processed AS INTEGER) AS tokens_processed,
        ROW_NUMBER() OVER (
            PARTITION BY event_id
            ORDER BY CAST(timestamp AS TIMESTAMP) ASC
        ) AS rn
    FROM staging_valid_events
)
SELECT
    event_id,
    event_ts,
    event_date,
    service_name,
    status,
    latency_ms,
    tokens_processed
FROM ranked_events
WHERE rn = 1;

-- 2. Gold Layer: Daily service-level SLA, throughput, and percentile metrics
CREATE OR REPLACE TABLE gold_daily_service_metrics AS
WITH daily_agg AS (
    SELECT
        event_date,
        service_name,
        COUNT(*) AS total_requests,
        SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) AS success_count,
        SUM(CASE WHEN status IN ('ERROR', 'TIMEOUT') THEN 1 ELSE 0 END) AS failure_count,
        ROUND(AVG(latency_ms), 2) AS avg_latency_ms,
        ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms), 2) AS p95_latency_ms,
        SUM(tokens_processed) AS total_tokens
    FROM silver_events
    GROUP BY event_date, service_name
)
SELECT
    event_date,
    service_name,
    total_requests,
    success_count,
    failure_count,
    ROUND(100.0 * success_count / NULLIF(total_requests, 0), 2) AS success_rate_pct,
    avg_latency_ms,
    p95_latency_ms,
    total_tokens,
    ROUND(
        AVG(p95_latency_ms) OVER (
            PARTITION BY service_name
            ORDER BY event_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ), 2
    ) AS rolling_7d_p95_latency_ms
FROM daily_agg
ORDER BY event_date DESC, total_requests DESC;
