-- Grain: one row per model, either seen in the calls or listed in model_prices.
-- Local (Ollama) models have no price row and cost nothing; they are kept, not rejected.
with seen as (
    select model, bool_or(source = 'ollama') as has_local_calls, count(*) as calls
    from {{ ref('stg_traces') }}
    group by model
),

priced as (
    select model, input_price, output_price
    from {{ clean_table('model_prices') }}
)

select
    coalesce(seen.model, priced.model)      as model,
    priced.input_price,
    priced.output_price,
    priced.model is not null                as is_priced,
    coalesce(seen.has_local_calls, false)   as is_local,
    coalesce(seen.calls, 0)                 as calls
from seen
full outer join priced on seen.model = priced.model
