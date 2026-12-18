{{ config(materialized='view') }}

-- TikTok Marketing API campaign metadata. One row per store + campaign_id
-- after keeping the latest extract.

{% set accounts = tiktok_ads_account_sources() %}

with source as (
    {% for a in accounts %}
    select
        'TikTok Ads' as source_platform,
        upper('{{ a.brand }}') as brand,
        advertiser_id::string as advertiser_id,
        campaign_id::string as campaign_id,
        campaign_name::string as campaign_name,
        campaign_type::string as campaign_type,
        objective_type::string as objective_type,
        coalesce(operation_status, status)::string as campaign_status,
        budget::float as budget,
        budget_mode::string as budget_mode,
        to_timestamp_ntz(create_time) as create_time,
        to_timestamp_ntz(modify_time) as modify_time,
        _airbyte_extracted_at as extracted_at
    from {{ source('tiktok_ads', a.source_prefix ~ '_campaigns') }}
    {% if not loop.last %} union all {% endif %}
    {% endfor %}
)

select *
from source
qualify row_number() over (
    partition by brand, campaign_id
    order by extracted_at desc nulls last, modify_time desc nulls last
) = 1
