{{ config(materialized='ephemeral') }}

-- Session-level engagement, price, and conversion aggregations (Trino SQL dialect)

with session_events as (
    select *
    from {{ ref('stg_raw_events') }}
    {% if var('month_start', none) and var('month_end', none) %}
        where
            event_timestamp >= timestamp '{{ var("month_start") }}'
            and event_timestamp < timestamp '{{ var("month_end") }}'
    {% endif %}
),

aggregated as (
    select
        computed_session_id,
        arbitrary(user_id) as user_id,
        min(event_timestamp) as session_start,
        max(event_timestamp) as session_end,
        greatest(
            date_diff('second', min(event_timestamp), max(event_timestamp)),
            0
        ) as session_duration_sec,
        count(*) as total_events,
        count_if(event_type = 'view') as view_count,
        count_if(event_type = 'cart') as cart_count,
        count_if(event_type = 'remove_from_cart') as remove_count,
        count_if(event_type = 'purchase') as purchase_count,
        approx_distinct(product_id) as distinct_products,
        approx_distinct(category_code) as distinct_categories,
        coalesce(avg(price) filter (where event_type = 'view'), 0.0) as avg_price_viewed,
        coalesce(max(price) filter (where event_type = 'view'), 0.0) as max_price_viewed,
        (count_if(event_type = 'purchase') > 0) as is_purchased
    from session_events
    group by computed_session_id
)

select * from aggregated
