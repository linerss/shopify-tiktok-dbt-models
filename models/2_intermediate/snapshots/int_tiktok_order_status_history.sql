{{ config(materialized='view') }}

-- SCD Type 2 order-status history. Each snapshot version is a status window.
-- Lag the previous status so change events are obvious without scanning staging.

with history as (
    select
        tiktok_order_key,
        source_platform,
        brand,
        order_id,
        order_status,
        cancel_reason,
        update_time,
        dbt_scd_id,
        dbt_updated_at,
        dbt_valid_from,
        dbt_valid_to,
        dbt_valid_to is null as is_current,
        lag(order_status) over (
            partition by tiktok_order_key
            order by dbt_valid_from
        ) as previous_order_status
    from {{ ref('snap_tiktok_order_line_items') }}
)

select
    tiktok_order_key,
    source_platform,
    brand,
    order_id,
    previous_order_status,
    order_status,
    cancel_reason,
    update_time,
    dbt_scd_id,
    dbt_updated_at,
    dbt_valid_from,
    dbt_valid_to,
    is_current,
    previous_order_status is not null
        and previous_order_status != order_status as status_changed
from history
