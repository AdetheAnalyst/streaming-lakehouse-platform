-- Silver layer: cleaned and validated orders
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='order_id',
    on_schema_change='append_new_columns'
) }}

with source as (
    select * from {{ source('bronze', 'orders') }}
    {% if is_incremental() %}
    where ingested_at > (select max(ingested_at) from {{ this }})
    {% endif %}
),

cleaned as (
    select
        order_id,
        customer_id,
        amount,
        upper(currency)                          as currency,
        status,
        timestamp_millis(event_time)             as event_time,
        ingested_at,
        -- Data quality flags
        amount > 0                               as is_valid_amount,
        order_id is not null                     as is_valid_id,
        status in ('pending','processing','completed','cancelled') as is_valid_status
    from source
    where order_id is not null
)

select * from cleaned
where is_valid_amount and is_valid_id
