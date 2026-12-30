-- Every hour must start at minute 0 in UTC. A +05:30 session would produce hours at half past.
select hour
from {{ ref('fct_llm_calls') }}
where extract('minute' from (hour at time zone 'UTC')) <> 0
limit 10
