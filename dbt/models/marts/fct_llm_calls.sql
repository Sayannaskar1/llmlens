-- Grain: one row per LLM call.
-- hour and call_date are cut in dbt's session time zone, which profiles.yml sets to UTC
-- (and the test session_time_zone_is_utc checks).
select
    trace_id,
    called_at,
    date_trunc('hour', called_at)   as hour,
    cast(called_at as date)         as call_date,
    model,
    feature,
    source,
    status,
    is_ok,
    error_type,
    prompt_tokens,
    completion_tokens,
    total_tokens,
    latency_ms,
    quality_score,
    cost_usd
from {{ ref('stg_traces') }}
