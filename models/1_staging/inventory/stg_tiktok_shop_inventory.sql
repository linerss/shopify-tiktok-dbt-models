{{ config(materialized='view') }}

-- TikTok Shop inventory by SKU and warehouse. Latest extract wins.

{% set brands = tiktok_shop_inventory_sources() %}

with source as (
    {% for b in brands %}
    select
        'TikTok' as source_platform,
        upper('{{ b.brand }}') as brand,
        product_id::string as product_id,
        sku_id::string as sku_id,
        seller_sku::string as seller_sku,
        warehouse_id::string as warehouse_id,
        available_stock::float as available_stock,
        reserved_stock::float as reserved_stock,
        coalesce(available_stock, 0) + coalesce(reserved_stock, 0) as on_hand_stock,
        to_timestamp_ntz(update_time) as update_time,
        to_timestamp(daton_batch_runtime / 1000) as extracted_at
    from {{ source('tiktok', b.source) }}
    {% if not loop.last %} union all {% endif %}
    {% endfor %}
)

select *
from source
qualify row_number() over (
    partition by brand, sku_id, warehouse_id
    order by extracted_at desc nulls last, update_time desc nulls last
) = 1
