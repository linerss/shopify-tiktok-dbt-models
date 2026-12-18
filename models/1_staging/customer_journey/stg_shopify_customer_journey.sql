{{ config(materialized='view') }}

-- Shopify customer journey / attribution at order grain.
-- Airbyte GraphQL orders expose customer_journey_summary with firstVisit and
-- lastVisit. Daton / REST Admin orders expose landing_site, referring_site,
-- source_name, and UTM note attributes. Coalesce GraphQL fields over REST.

{% set legacy = shopify_legacy_order_sources() %}
{% set replacement = shopify_replacement_order_sources() %}

with daton_orders as (
    {% for b in legacy %}
    select
        'Shopify' as source_platform,
        upper('{{ b.brand }}') as brand,
        o.id::int::string as order_id,
        o.created_at,
        o.processed_at,
        o.source_name,
        o.landing_site,
        o.landing_site_ref,
        o.referring_site,
        cast(null as variant) as customer_journey_summary,
        o.note_attributes,
        to_timestamp(o.daton_batch_runtime / 1000) as extracted_at
    from {{ source('shopify', b.source) }} o
    where upper('{{ b.brand }}') not in ({{ migrated_shopify_store_codes() }})
    {% if not loop.last %} union all {% endif %}
    {% endfor %}
),

airbyte_orders as (
    {% for b in replacement %}
    select
        'Shopify' as source_platform,
        upper('{{ b.brand }}') as brand,
        o.id::int::string as order_id,
        o.created_at,
        o.processed_at,
        o.source_name,
        o.landing_site,
        o.landing_site_ref,
        o.referring_site,
        o.customer_journey_summary,
        o.note_attributes,
        o._airbyte_extracted_at as extracted_at
    from {{ source('airbyte_' ~ b.brand ~ '_shopify', b.source) }} o
    {% if not loop.last %} union all {% endif %}
    {% endfor %}
),

unioned as (
    select * from daton_orders
    union all
    select * from airbyte_orders
),

latest as (
    select *
    from unioned
    qualify row_number() over (
        partition by brand, order_id
        order by extracted_at desc nulls last, processed_at desc nulls last
    ) = 1
),

parsed as (
    select
        source_platform,
        brand,
        order_id,
        created_at,
        processed_at,
        source_name,
        landing_site,
        landing_site_ref,
        referring_site,
        extracted_at,
        case
            when customer_journey_summary is null then null
            when typeof(customer_journey_summary) = 'VARCHAR'
                then try_parse_json(customer_journey_summary)
            else customer_journey_summary
        end as journey,
        case
            when note_attributes is null then null
            when typeof(note_attributes) = 'VARCHAR'
                then try_parse_json(note_attributes)
            else note_attributes
        end as note_attributes_json
    from latest
),

note_utm as (
    select
        p.brand,
        p.order_id,
        max(case when n.value:"name"::string = 'utm_source' then n.value:"value"::string end) as note_utm_source,
        max(case when n.value:"name"::string = 'utm_medium' then n.value:"value"::string end) as note_utm_medium,
        max(case when n.value:"name"::string = 'utm_campaign' then n.value:"value"::string end) as note_utm_campaign,
        max(case when n.value:"name"::string = 'utm_term' then n.value:"value"::string end) as note_utm_term,
        max(case when n.value:"name"::string = 'utm_content' then n.value:"value"::string end) as note_utm_content
    from parsed p,
         lateral flatten(input => coalesce(p.note_attributes_json, array_construct()), outer => true) n
    group by 1, 2
)

select
    p.source_platform,
    p.brand,
    p.order_id,
    p.created_at,
    p.processed_at,
    p.source_name,
    p.landing_site,
    p.landing_site_ref,
    p.referring_site,
    p.journey:"customerOrderIndex"::int as customer_order_index,
    p.journey:"daysToConversion"::int as days_to_conversion,
    p.journey:"momentsCount":"count"::int as moments_count,
    coalesce(
        p.journey:"firstVisit":"utmParameters":"source"::string,
        n.note_utm_source
    ) as first_visit_utm_source,
    coalesce(
        p.journey:"firstVisit":"utmParameters":"medium"::string,
        n.note_utm_medium
    ) as first_visit_utm_medium,
    coalesce(
        p.journey:"firstVisit":"utmParameters":"campaign"::string,
        n.note_utm_campaign
    ) as first_visit_utm_campaign,
    coalesce(
        p.journey:"firstVisit":"utmParameters":"term"::string,
        n.note_utm_term
    ) as first_visit_utm_term,
    coalesce(
        p.journey:"firstVisit":"utmParameters":"content"::string,
        n.note_utm_content
    ) as first_visit_utm_content,
    coalesce(
        p.journey:"firstVisit":"landingPage"::string,
        p.landing_site
    ) as first_visit_landing_page,
    coalesce(
        p.journey:"firstVisit":"referrerUrl"::string,
        p.referring_site
    ) as first_visit_referrer_url,
    coalesce(
        p.journey:"firstVisit":"source"::string,
        p.source_name
    ) as first_visit_source,
    p.journey:"lastVisit":"utmParameters":"source"::string as last_visit_utm_source,
    p.journey:"lastVisit":"utmParameters":"medium"::string as last_visit_utm_medium,
    p.journey:"lastVisit":"utmParameters":"campaign"::string as last_visit_utm_campaign,
    p.journey:"lastVisit":"utmParameters":"term"::string as last_visit_utm_term,
    p.journey:"lastVisit":"utmParameters":"content"::string as last_visit_utm_content,
    p.journey:"lastVisit":"landingPage"::string as last_visit_landing_page,
    p.journey:"lastVisit":"referrerUrl"::string as last_visit_referrer_url,
    p.journey:"lastVisit":"source"::string as last_visit_source,
    p.extracted_at
from parsed p
left join note_utm n
    on p.brand = n.brand
   and p.order_id = n.order_id
