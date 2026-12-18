{{ config(materialized='table') }}

-- Current TikTok Shop inventory by SKU and warehouse.

select
    brand,
    source_platform,
    product_id,
    sku_id,
    seller_sku,
    warehouse_id,
    available_stock,
    reserved_stock,
    on_hand_stock,
    update_time,
    extracted_at
from {{ ref('stg_tiktok_shop_inventory') }}
