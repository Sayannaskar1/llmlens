-- One row per clean call, with tidy names. A view, so it adds no copy of the data.
-- No time calculations here: a view runs in the reader's session, whose time zone may not be UTC.
select
    trace_id,
    ts                                  as called_at,
    source,
    feature,
    model,
    prompt_tokens,
    completion_tokens,
    prompt_tokens + completion_tokens   as total_tokens,
    latency_ms,
    status,
    status = 'ok'                       as is_ok,
    error_type,
    quality_score,
    cost_usd,       -- fixed at load time by ingest; never recalculated here
    source_file,
    ingested_at
from {{ clean_table('clean_traces') }}
