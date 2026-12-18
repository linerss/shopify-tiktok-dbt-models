{{ config(materialized='table') }}

-- Daily campaign performance with derived ROAS / CPC / CTR / CPM.
-- Grain: brand, campaign, ad group, country, day.

with report as (
    select * from {{ ref('stg_tiktok_ads_campaign_report_daily') }}
),

campaigns as (
    select brand, campaign_id, campaign_type, objective_type, campaign_status
    from {{ ref('stg_tiktok_ads_campaigns') }}
),

adgroups as (
    select brand, adgroup_id, adgroup_status, placement_type
    from {{ ref('stg_tiktok_ads_adgroups') }}
)

select
    r.report_date,
    r.brand,
    r.source_platform,
    r.advertiser_id,
    r.campaign_id,
    coalesce(r.campaign_name, c.campaign_id) as campaign_name,
    c.campaign_type,
    c.objective_type,
    c.campaign_status,
    r.adgroup_id,
    r.adgroup_name,
    a.adgroup_status,
    a.placement_type,
    r.country_code,
    upper(trim(r.currency)) as currency,
    r.spend,
    r.impressions,
    r.clicks,
    r.conversions,
    r.conversion_value,
    r.conversion_rate,
    r.cost_per_conversion,
    case when r.impressions > 0 then r.clicks / r.impressions end as ctr,
    case when r.clicks > 0 then r.spend / r.clicks end as cpc,
    case when r.impressions > 0 then r.spend / r.impressions * 1000 end as cpm,
    case when r.spend > 0 then r.conversion_value / r.spend end as roas,
    r.extracted_at
from report r
left join campaigns c
    on r.brand = c.brand
   and r.campaign_id = c.campaign_id
left join adgroups a
    on r.brand = a.brand
   and r.adgroup_id = a.adgroup_id
