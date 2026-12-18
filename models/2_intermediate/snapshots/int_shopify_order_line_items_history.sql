{{ config(materialized='view') }}

-- SCD Type 2 history: every snapshot version of a Shopify order line,
-- including closed rows. Use dbt_valid_from / dbt_valid_to for point-in-time reads.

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
    dbt_valid_to,
    dbt_valid_to is null as is_current
from {{ ref('snap_shopify_order_line_items') }}
