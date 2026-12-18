{{ config(materialized='view') }}

-- Daily integrated report at campaign / ad group / country / day grain.
-- Metric names follow the TikTok Marketing API reporting fields.

{% set accounts = tiktok_ads_account_sources() %}

with source as (
    {% for a in accounts %}
    select
        'TikTok Ads' as source_platform,
        upper('{{ a.brand }}') as brand,
        advertiser_id::string as advertiser_id,
        campaign_id::string as campaign_id,
        campaign_name::string as campaign_name,
        adgroup_id::string as adgroup_id,
        adgroup_name::string as adgroup_name,
        country_code::string as country_code,
        stat_time_day::date as report_date,
        spend::float as spend,
        impressions::float as impressions,
        clicks::float as clicks,
        conversion::float as conversions,
        conversion_rate::float as conversion_rate,
        cost_per_conversion::float as cost_per_conversion,
        coalesce(total_purchase_value, total_complete_payment_value, conversion_value)::float as conversion_value,
        ctr::float as ctr_reported,
        cpc::float as cpc_reported,
        cpm::float as cpm_reported,
        currency::string as currency,
        _airbyte_extracted_at as extracted_at
    from {{ source('tiktok_ads', a.source_prefix ~ '_campaign_report_daily') }}
    {% if not loop.last %} union all {% endif %}
    {% endfor %}
)

select *
from source
qualify row_number() over (
    partition by brand, campaign_id, adgroup_id, country_code, report_date
    order by extracted_at desc nulls last
) = 1
