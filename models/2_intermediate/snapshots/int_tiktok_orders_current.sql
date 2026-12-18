{{ config(materialized='view') }}

-- SCD Type 1 current state for TikTok Shop orders.
-- snap_tiktok_order_line_items is keyed at brand + order_id after reducing
-- staging to the latest line-item payload for that order.

select
    tiktok_order_key,
    source_platform,
    brand,
    order_id,
    line_item_id,
    order_status,
    cancel_reason,
    paid_time,
    create_time,
    update_time,
    currency,
    sale_price,
    original_price,
    seller_discount,
    platform_discount,
    seller_sku,
    product_id,
    dbt_scd_id,
    dbt_updated_at,
    dbt_valid_from,
    dbt_valid_to
from {{ ref('snap_tiktok_order_line_items') }}
where dbt_valid_to is null
