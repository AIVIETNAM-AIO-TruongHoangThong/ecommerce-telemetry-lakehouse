{{ config(materialized='view') }}

-- Staging view over Iceberg Silver sessionized events (Trino SQL dialect)

with source as (
    select * from {{ source('lakehouse', 'silver_events') }}
),

standardized as (
    select
        to_hex(
            md5(
                to_utf8(
                    concat_ws(
                        '|',
                        cast(user_id as varchar),
                        cast(event_timestamp as varchar),
                        cast(product_id as varchar),
                        trim(lower(event_type)),
                        cast(event_seq_in_session as varchar)
                    )
                )
            )
        ) as event_id,
        cast(event_timestamp as timestamp(6)) as event_timestamp,
        trim(lower(event_type)) as event_type,
        cast(product_id as bigint) as product_id,
        cast(category_id as varchar) as category_id,
        nullif(trim(lower(category_code)), '') as category_code,
        nullif(trim(lower(brand)), '') as brand,
        cast(coalesce(price, 0.0) as double) as price,
        cast(user_id as bigint) as user_id,
        user_session,
        concat(
            date_format(event_timestamp, '%Y-%m'),
            '_',
            computed_session_id
        ) as computed_session_id,
        cast(session_index as bigint) as session_index,
        cast(event_seq_in_session as integer) as event_seq_in_session,
        cast(coalesce(idle_seconds, 0) as bigint) as idle_seconds
    from source
    where
        user_id is not null
        and event_timestamp is not null
        and computed_session_id is not null
        and coalesce(price, 0.0) >= 0.0
        and trim(lower(event_type)) in ('view', 'cart', 'remove_from_cart', 'purchase')
)

select * from standardized
