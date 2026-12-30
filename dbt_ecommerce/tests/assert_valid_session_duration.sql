-- Fails if any session in mart_ml_features has negative duration (partition-scoped O(N) when target_month is supplied)
select
    computed_session_id,
    session_duration_sec
from {{ ref('mart_ml_features') }}
where
    session_duration_sec < 0
    {% if var('target_month', none) %}
        and data_partition = '{{ var("target_month") }}'
    {% endif %}
