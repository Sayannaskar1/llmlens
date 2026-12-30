-- Grain: one row per feature name seen in the calls. New feature names are allowed (apps add
-- features); is_known says whether the name is one of the features the generator writes.
select
    feature,
    feature in ('{{ var("known_features") | join("', '") }}')  as is_known,
    count(*)                                                   as calls
from {{ ref('stg_traces') }}
group by feature
