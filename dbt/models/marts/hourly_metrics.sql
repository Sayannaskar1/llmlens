-- Grain: one row per hour and model with calls (DATA_SPEC sections 5 and 6).
-- Same columns and formulas as the phase 3 table. A metric with nothing to average is NULL, not 0.
select
    hour,
    model,
    count(*)                                                      as calls,
    count(*) filter (where is_ok)                                 as ok_calls,
    count(*) filter (where status = 'error')::double / count(*)   as error_rate,
    -- quantile_cont interpolates between the two nearest values, like NumPy's default.
    quantile_cont(latency_ms, 0.95) filter (where is_ok)          as p95_latency_ms,
    avg(cost_usd) filter (where is_ok)                            as avg_cost_usd,
    sum(cost_usd)                                                 as total_cost_usd,
    -- avg ignores NULL: the average over ok calls that have a score.
    avg(quality_score) filter (where is_ok)                       as avg_quality
from {{ ref('fct_llm_calls') }}
group by hour, model
order by hour, model
