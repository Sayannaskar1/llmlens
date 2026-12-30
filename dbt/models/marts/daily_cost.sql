-- Grain: one row per day (UTC), model and feature.
select
    call_date                                   as day,
    model,
    feature,
    count(*)                                    as calls,
    count(*) filter (where status = 'error')    as failed_calls,
    sum(prompt_tokens)                          as prompt_tokens,
    sum(completion_tokens)                      as completion_tokens,
    sum(cost_usd)                               as total_cost_usd
from {{ ref('fct_llm_calls') }}
group by call_date, model, feature
order by day, model, feature
