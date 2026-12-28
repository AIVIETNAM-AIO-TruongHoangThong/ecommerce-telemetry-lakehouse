{{
    config(
        materialized='incremental',
        unique_key='computed_session_id',
        incremental_strategy='merge',
        on_schema_change='append_new_columns',
        properties={
            "format": "'PARQUET'",
            "partitioning": "ARRAY['data_partition']"
        }
    )
}}

-- Gold ML Feature Store (Session-level features consumed by Spark MLlib)

with session_metrics as (
    select sm.*
    from {{ ref('int_session_metrics') }} as sm
    {% if is_incremental() %}
        where
            sm.session_start > (
                select coalesce(max(existing.session_start), timestamp '1970-01-01 00:00:00')
                from {{ this }} as existing
            )
    {% endif %}
),

feature_store as (
    select
        computed_session_id,
        user_id,
        session_start,
        session_end,
        cast(session_duration_sec as double) as session_duration_sec,
        cast(hour(session_start) as integer) as hour_of_day_start,
        cast(day_of_week(session_start) as integer) as day_of_week_start,
        cast(total_events as bigint) as total_events,
        cast(view_count as bigint) as view_count,
        cast(cart_count as bigint) as cart_count,
        cast(remove_count as bigint) as remove_count,
        cast(distinct_products as bigint) as distinct_products,
        cast(distinct_categories as bigint) as distinct_categories,
        cast(avg_price_viewed as double) as avg_price_viewed,
        cast(max_price_viewed as double) as max_price_viewed,
        cast(is_purchased as boolean) as is_purchased,
        date_format(session_start, '%Y-%m') as data_partition
    from session_metrics
)

select * from feature_store
