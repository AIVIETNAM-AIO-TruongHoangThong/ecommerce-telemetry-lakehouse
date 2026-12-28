-- Fails if any session in mart_ml_features has negative duration
select
    computed_session_id,
    session_duration_sec
from {{ ref('mart_ml_features') }}
where session_duration_sec < 0
