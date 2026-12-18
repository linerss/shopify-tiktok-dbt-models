{% snapshot snap_shopify_order_line_items %}

{{
    config(
        target_schema='snapshots',
        unique_key='order_line_key',
        strategy='timestamp',
        updated_at='updated_at_utc',
        invalidate_hard_deletes=false
    )
}}

-- Snapshot the CURRENT row per key, never the raw staging table.
-- Staging is append-only: it holds every version the connector ever sent, so
-- feeding it straight into a snapshot would compare a key against itself.
-- Reduce to one row per key first, then let dbt track the changes over time.
-- Union Daton (stores not yet migrated) with Airbyte (Store A through Store F),
-- matching int_shopify_order_line_items.

with staging as (
    select
        source_platform,
        brand,
        order_id,
        line_item_id,
        row_type,
        updated_at,
        financial_status,
        fulfillment_status,
        quantity,
        product_price,
        line_item_discount_per_unit,
        product_sku,
        product_title,
        item_name,
        currency,
        processed_at
    from {{ ref('stg_shopify_order_line_items') }}
    where upper(brand) not in ({{ migrated_shopify_store_codes() }})

    union all

    select
        source_platform,
        brand,
        order_id,
        line_item_id,
        row_type,
        updated_at,
        financial_status,
        fulfillment_status,
        quantity,
        product_price,
        line_item_discount_per_unit,
        product_sku,
        product_title,
        item_name,
        currency,
        processed_at
    from {{ ref('stg_airbyte_shopify_order_line_items') }}
)

select
    concat_ws(
        '|',
        source_platform,
        brand,
        order_id,
        try_to_number(line_item_id)::int::string,
        row_type
    ) as order_line_key,
    convert_timezone('UTC', updated_at)::timestamp_ntz(9) as updated_at_utc,
    source_platform,
    brand,
    order_id,
    try_to_number(line_item_id)::int::string as line_item_id,
    row_type,
    updated_at,
    financial_status,
    fulfillment_status,
    quantity,
    product_price,
    line_item_discount_per_unit,
    product_sku,
    product_title,
    item_name,
    currency,
    processed_at
from staging
qualify
    row_number() over (
        partition by
            source_platform,
            brand,
            order_id,
            try_to_number(line_item_id)::int::string,
            row_type
        order by convert_timezone('UTC', updated_at)::timestamp_ntz(9) desc
    ) = 1

{% endsnapshot %}
