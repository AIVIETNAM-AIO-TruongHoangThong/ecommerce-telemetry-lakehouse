{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        on_schema_change='append_new_columns',
        pre_hook="{% if is_incremental() and var('month_start', none) and var('month_end', none) %}delete from {{ this }} where event_timestamp >= timestamp '{{ var('month_start') }}' and event_timestamp < timestamp '{{ var('month_end') }}'{% endif %}",
        properties={
            "format": "'PARQUET'",
            "partitioning": "ARRAY['month(event_timestamp)']"
        }
    )
}}

-- Gold Incremental Fact Table for Individual E-Commerce Events (Trino + Iceberg)

with source as (
    select stg.*
    from {{ ref('stg_raw_events') }} as stg
    {% if var('month_start', none) and var('month_end', none) %}
        where
            stg.event_timestamp >= timestamp '{{ var("month_start") }}'
            and stg.event_timestamp < timestamp '{{ var("month_end") }}'
    {% elif is_incremental() %}
        where
            stg.event_timestamp > (
                select coalesce(max(existing.event_timestamp), timestamp '1970-01-01 00:00:00 UTC')
                from {{ this }} as existing
            )
    {% endif %}
),

enriched as (
    select
        event_id,
        event_timestamp,
        cast(at_timezone(event_timestamp, 'UTC') as date) as event_date,
        event_type,
        product_id,
        category_id,
        category_code,
        split_part(coalesce(category_code, 'unknown'), '.', 1) as category_l1,
        nullif(split_part(coalesce(category_code, ''), '.', 2), '') as category_l2,
        coalesce(brand, 'unknown') as brand,
        price,
        user_id,
        user_session,
        computed_session_id,
        event_seq_in_session
    from source
)

select * from enriched
