-- Junk dimension combining sales channel (Online vs Reseller) and order status.
with distinct_combos as (
    select distinct
        is_online_order,
        sales_channel,
        order_status_code,
        order_status_name
    from {{ ref('stg_aw__sales_order_headers') }}
)

select
    {{ dbt_utils.generate_surrogate_key(['is_online_order', 'order_status_code']) }} as channel_key,
    is_online_order,
    sales_channel,
    order_status_code,
    order_status_name
from distinct_combos
