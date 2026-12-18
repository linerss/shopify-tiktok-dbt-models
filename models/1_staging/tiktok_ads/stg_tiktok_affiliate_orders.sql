{{ config(materialized='view') }}

-- TikTok Shop affiliate / creator attributed orders.
-- Creator identity is limited to a stable creator_id; display names are omitted.

{% set brands = tiktok_affiliate_sources() %}

with source as (
    {% for b in brands %}
    select
        'TikTok' as source_platform,
        upper('{{ b.brand }}') as brand,
        order_id::string as order_id,
        creator_id::string as creator_id,
        content_type::string as content_type,
        campaign_id::string as campaign_id,
        gmv::float as attributed_gmv,
        commission_amount::float as commission_amount,
        currency::string as currency,
        to_timestamp_ntz(order_create_time) as order_create_time,
        to_timestamp(daton_batch_runtime / 1000) as extracted_at
    from {{ source('tiktok', b.source) }}
    {% if not loop.last %} union all {% endif %}
    {% endfor %}
)

select *
from source
qualify row_number() over (
    partition by brand, order_id, creator_id
    order by extracted_at desc nulls last
) = 1
