-- Read one raw file and give every row its quarantine reason (DATA_SPEC section 4).
-- reason is NULL for a valid row.
--
-- Parameters: $path (the Parquet file), $ingested_at (the run's load time).
--
-- Every rule checks for NULL first. In SQL, a comparison with NULL gives NULL, and CASE treats
-- NULL as "no match", so `latency_ms <= 0` alone would let a NULL latency through.
-- NaN needs its own check too: in DuckDB, NaN counts as larger than every number,
-- so `latency_ms <= 0` is false for NaN.

CREATE OR REPLACE TEMP TABLE staged AS
WITH checked AS (
SELECT
    trace_id, ts, source, feature, model, prompt_tokens, completion_tokens,
    latency_ms, status, error_type, quality_score,
    file_row_number AS row_number,
    CASE
        WHEN trace_id IS NULL OR trace_id = ''
            THEN 'missing_trace_id'
        WHEN ts IS NULL
            THEN 'missing_ts'
        WHEN ts > $ingested_at + INTERVAL 1 DAY
            THEN 'future_ts'
        WHEN source IS NULL OR source NOT IN ('synthetic', 'ollama')
            THEN 'invalid_source'
        WHEN feature IS NULL OR feature = ''
            THEN 'missing_feature'
        WHEN model IS NULL
             OR (source = 'synthetic' AND model NOT IN (SELECT model FROM model_prices))
            THEN 'unknown_model'
        WHEN prompt_tokens IS NULL OR completion_tokens IS NULL
             OR prompt_tokens < 0 OR completion_tokens < 0
            THEN 'invalid_tokens'
        WHEN latency_ms IS NULL OR isnan(latency_ms) OR isinf(latency_ms) OR latency_ms <= 0
            THEN 'invalid_latency'
        WHEN status IS NULL OR status NOT IN ('ok', 'error')
            THEN 'invalid_status'
        WHEN quality_score IS NOT NULL
             AND (isnan(quality_score) OR quality_score < 0 OR quality_score > 1)
            THEN 'invalid_quality'
        WHEN (status = 'ok' AND error_type IS NOT NULL)
             OR (status = 'error' AND error_type IS NULL)
            THEN 'inconsistent_error'
    END AS reason
FROM read_parquet($path, file_row_number = true)
)
SELECT
    *,
    -- Valid rows only: 1 for the first copy of each trace_id in this file, 2 for the next, ...
    CASE WHEN reason IS NULL THEN
        row_number() OVER (PARTITION BY trace_id, reason IS NULL ORDER BY row_number)
    END AS copy_in_file
FROM checked;
