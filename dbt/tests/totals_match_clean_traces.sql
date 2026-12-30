-- Total calls and total cost must be the same in clean_traces and in every model built from it.
-- Returns one row per model that does not match (a dbt test fails when it returns rows).
with expected as (
    select count(*) as calls, coalesce(sum(cost_usd), 0) as cost
    from {{ clean_table('clean_traces') }}
),

actual as (
    select 'fct_llm_calls' as model, count(*) as calls, coalesce(sum(cost_usd), 0) as cost
    from {{ ref('fct_llm_calls') }}
    union all
    select 'hourly_metrics', coalesce(sum(calls), 0), coalesce(sum(total_cost_usd), 0)
    from {{ ref('hourly_metrics') }}
    union all
    select 'daily_cost', coalesce(sum(calls), 0), coalesce(sum(total_cost_usd), 0)
    from {{ ref('daily_cost') }}
)

select actual.model, actual.calls, expected.calls as expected_calls, actual.cost, expected.cost as expected_cost
from actual, expected
where actual.calls <> expected.calls
   or abs(actual.cost - expected.cost) > 1e-9 * greatest(1, abs(expected.cost))
