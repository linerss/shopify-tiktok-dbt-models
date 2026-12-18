{{ config(materialized='view') }}

-- TikTok Marketing API ad group metadata.

{% set accounts = tiktok_ads_account_sources() %}

with source as (
    {% for a in accounts %}
    select
        'TikTok Ads' as source_platform,
        upper('{{ a.brand }}') as brand,
        advertiser_id::string as advertiser_id,
        campaign_id::string as campaign_id,
        adgroup_id::string as adgroup_id,
        adgroup_name::string as adgroup_name,
        coalesce(operation_status, status)::string as adgroup_status,
        placement_type::string as placement_type,
        location::string as location,
        to_timestamp_ntz(create_time) as create_time,
        to_timestamp_ntz(modify_time) as modify_time,
        _airbyte_extracted_at as extracted_at
    from {{ source('tiktok_ads', a.source_prefix ~ '_adgroups') }}
    {% if not loop.last %} union all {% endif %}
    {% endfor %}
)

select *
from source
qualify row_number() over (
    partition by brand, adgroup_id
    order by extracted_at desc nulls last, modify_time desc nulls last
) = 1
