{{ config(materialized='table') }}

-- Daily GMV Max spend versus attributed TikTok Shop GMV and orders.
-- Grain: brand, campaign, country, day.

with report as (
    select * from {{ ref('stg_tiktok_ads_gmv_max_report_daily') }}
),

campaigns as (
    select brand, campaign_id, campaign_status, store_code
    from {{ ref('stg_tiktok_ads_gmv_max_campaigns') }}
)

select
    r.report_date,
    r.brand,
    r.source_platform,
    r.advertiser_id,
    r.campaign_id,
    r.campaign_name,
    c.campaign_status,
    c.store_code,
    r.country_code,
    upper(trim(r.currency)) as currency,
    r.spend,
    r.attributed_gmv,
    r.attributed_orders,
    case when r.spend > 0 then r.attributed_gmv / r.spend end as roas,
    case when r.attributed_orders > 0 then r.spend / r.attributed_orders end as cost_per_order,
    r.roi_reported,
    r.extracted_at
from report r
left join campaigns c
    on r.brand = c.brand
   and r.campaign_id = c.campaign_id
