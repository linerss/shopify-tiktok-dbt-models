{{ config(materialized='view') }}

-- SCD Type 1 current state: one open snapshot row per order line key.
-- Existing intermediate models still read staging; this view is the snapshot
-- current-state contract for reporting that wants durable history underneath.

select
    order_line_key,
    source_platform,
    brand,
    order_id,
    line_item_id,
    row_type,
    financial_status,
    fulfillment_status,
    concat_ws('-', financial_status, fulfillment_status) as status,
    quantity,
    product_price,
    line_item_discount_per_unit,
    product_sku,
    product_title,
    item_name,
    currency,
    processed_at,
    updated_at,
    updated_at_utc,
    dbt_scd_id,
    dbt_updated_at,
    dbt_valid_from,
    dbt_valid_to
from {{ ref('snap_shopify_order_line_items') }}
where dbt_valid_to is null
