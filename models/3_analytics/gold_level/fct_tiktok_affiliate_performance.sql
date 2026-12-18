{{ config(materialized='table') }}

-- Creator / affiliate attributed GMV and commission by store and day.

select
    order_create_time::date as report_date,
    brand,
    source_platform,
    creator_id,
    content_type,
    campaign_id,
    upper(trim(currency)) as currency,
    count(distinct order_id) as attributed_orders,
    sum(attributed_gmv) as attributed_gmv,
    sum(commission_amount) as commission_amount,
    case
        when sum(attributed_gmv) > 0 then sum(commission_amount) / sum(attributed_gmv)
    end as commission_rate
from {{ ref('stg_tiktok_affiliate_orders') }}
group by 1, 2, 3, 4, 5, 6, 7
