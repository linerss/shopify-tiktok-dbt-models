{% macro tiktok_ads_account_sources() %}
{{ return([
    {'brand': 'store_a', 'source_prefix': 'store_a_tiktok_ads'},
    {'brand': 'store_c', 'source_prefix': 'store_c_tiktok_ads'},
    {'brand': 'store_d', 'source_prefix': 'store_d_tiktok_ads'}
]) }}
{% endmacro %}

{% macro tiktok_shop_inventory_sources() %}
{{ return([
    {'brand': 'store_a', 'source': 'store_a_tiktok_inventory'},
    {'brand': 'store_c', 'source': 'store_c_tiktok_inventory'},
    {'brand': 'store_d', 'source': 'store_d_tiktok_inventory'}
]) }}
{% endmacro %}

{% macro tiktok_affiliate_sources() %}
{{ return([
    {'brand': 'store_a', 'source': 'store_a_tiktok_affiliate_orders'},
    {'brand': 'store_c', 'source': 'store_c_tiktok_affiliate_orders'},
    {'brand': 'store_d', 'source': 'store_d_tiktok_affiliate_orders'}
]) }}
{% endmacro %}
