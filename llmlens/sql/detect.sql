-- Flag unusual hours (DATA_SPEC section 7). Reads hourly_metrics only, never the answer file.
--
-- The baseline window is the previous {baseline_hours} hours BY TIME (RANGE), not the previous
-- {baseline_hours} rows, so missing hours do not stretch the window. It ends 1 hour before the
-- current hour, so the current hour and later hours can never be in their own baseline.
-- {baseline_hours} is filled in from config.py; thresholds are query parameters.

CREATE OR REPLACE TABLE judged_hours AS
WITH windowed AS (
    SELECT
        hour, model, calls, p95_latency_ms, avg_cost_usd, error_rate, avg_quality,
        count(*)               OVER w AS earlier_hours,   -- hours with data inside the window
        median(p95_latency_ms) OVER w AS baseline_latency,
        median(avg_cost_usd)   OVER w AS baseline_cost,
        median(error_rate)     OVER w AS baseline_error,
        median(avg_quality)    OVER w AS baseline_quality
    FROM hourly_metrics
    WINDOW w AS (
        PARTITION BY model ORDER BY hour
        RANGE BETWEEN INTERVAL {baseline_hours} HOURS PRECEDING AND INTERVAL 1 HOUR PRECEDING
    )
)
SELECT *
FROM windowed
WHERE calls >= $min_calls AND earlier_hours >= $min_earlier_hours;

-- One row per flagged hour, model and metric. A NULL value or baseline never flags,
-- because the comparison gives NULL and WHERE keeps only TRUE.
CREATE OR REPLACE TABLE anomalies AS
SELECT hour, model, metric, value, baseline, anomaly_type
FROM (
    SELECT hour, model, 'p95_latency_ms' AS metric, p95_latency_ms AS value,
           baseline_latency AS baseline, 'latency_spike' AS anomaly_type,
           p95_latency_ms > $latency_ratio * baseline_latency AS flagged
    FROM judged_hours
    UNION ALL
    SELECT hour, model, 'avg_cost_usd', avg_cost_usd, baseline_cost, 'cost_spike',
           baseline_cost > 0 AND avg_cost_usd > $cost_ratio * baseline_cost   -- skip free local models
    FROM judged_hours
    UNION ALL
    SELECT hour, model, 'error_rate', error_rate, baseline_error, 'error_spike',
           error_rate > baseline_error + $error_delta
    FROM judged_hours
    UNION ALL
    SELECT hour, model, 'avg_quality', avg_quality, baseline_quality, 'quality_drop',
           avg_quality < baseline_quality - $quality_delta
    FROM judged_hours
)
WHERE flagged
ORDER BY hour, model, metric;
