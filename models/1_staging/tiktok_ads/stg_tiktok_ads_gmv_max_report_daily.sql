{{ config(materialized='view') }}

-- Daily GMV Max performance: ad spend attributed to TikTok Shop GMV and orders.

{% set accounts = tiktok_ads_account_sources() %}

with source as (
    {% for a in accounts %}
    select
        'TikTok Ads' as source_platform,
        upper('{{ a.brand }}') as brand,
        advertiser_id::string as advertiser_id,
        campaign_id::string as campaign_id,
        campaign_name::string as campaign_name,
        country_code::string as country_code,
        stat_time_day::date as report_date,
        coalesce(cost, spend)::float as spend,
        coalesce(gross_revenue, gmv)::float as attributed_gmv,
        coalesce(orders, sku_orders)::float as attributed_orders,
        roi::float as roi_reported,
        currency::string as currency,
        _airbyte_extracted_at as extracted_at
    from {{ source('tiktok_ads', a.source_prefix ~ '_gmv_max_report_daily') }}
    {% if not loop.last %} union all {% endif %}
    {% endfor %}
)

select *
from source
qualify row_number() over (
    partition by brand, campaign_id, country_code, report_date
    order by extracted_at desc nulls last
) = 1
