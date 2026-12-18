{{ config(materialized='view') }}

-- SCD Type 2 history for Shopify shipping lines.

select
    shipping_line_key,
    order_line_key,
    source_platform,
    brand,
    order_id,
    shipping_line_id,
    row_type,
    shipping_price,
    shipping_discount,
    shipping_title,
    financial_status,
    fulfillment_status,
    concat_ws('-', financial_status, fulfillment_status) as status,
    currency,
    processed_at,
    updated_at,
    last_updated_date,
    dbt_scd_id,
    dbt_updated_at,
    dbt_valid_from,
    dbt_valid_to,
    dbt_valid_to is null as is_current
from {{ ref('snap_shopify_shipping_line_items') }}
