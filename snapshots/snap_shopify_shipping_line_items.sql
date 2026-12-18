{% snapshot snap_shopify_shipping_line_items %}

{{
    config(
        target_schema='snapshots',
        unique_key='shipping_line_key',
        strategy='timestamp',
        updated_at='last_updated_date',
        invalidate_hard_deletes=false
    )
}}

-- One row per key first. See snap_shopify_order_line_items for why.
-- Staging does not carry order_line_key or last_updated_date; build both here
-- with the same expressions int_shopify_shipping_line_items uses.
-- Union Daton (stores not yet migrated) with Airbyte (Store A through Store F).

with staging as (
    select
        source_platform,
        brand,
        order_id,
        shipping_line_id,
        row_type,
        updated_at,
        shipping_price,
        shipping_discount,
        shipping_title,
        financial_status,
        fulfillment_status,
        currency,
        processed_at
    from {{ ref('stg_shopify_shipping_line_items') }}
    where upper(brand) not in ({{ migrated_shopify_store_codes() }})

    union all

    select
        source_platform,
        brand,
        order_id,
        shipping_line_id,
        row_type,
        updated_at,
        shipping_price,
        shipping_discount,
        shipping_title,
        financial_status,
        fulfillment_status,
        currency,
        processed_at
    from {{ ref('stg_airbyte_shopify_shipping_line_items') }}
)

select
    concat_ws(
        '|',
        concat_ws('_', source_platform, brand, order_id, shipping_line_id, 'shipping', row_type),
        row_type
    ) as shipping_line_key,
    concat_ws('_', source_platform, brand, order_id, shipping_line_id, 'shipping', row_type) as order_line_key,
    convert_timezone('UTC', updated_at)::timestamp_tz as last_updated_date,
    source_platform,
    brand,
    order_id,
    shipping_line_id,
    row_type,
    updated_at,
    shipping_price,
    shipping_discount,
    shipping_title,
    financial_status,
    fulfillment_status,
    currency,
    processed_at
from staging
qualify
    row_number() over (
        partition by
            concat_ws('_', source_platform, brand, order_id, shipping_line_id, 'shipping', row_type),
            row_type
        order by convert_timezone('UTC', updated_at)::timestamp_tz desc
    ) = 1

{% endsnapshot %}
