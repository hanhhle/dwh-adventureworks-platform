{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='sales_order_line_key',
        on_schema_change='sync_all_columns',
        indexes=[
            {'columns': ['sales_order_line_key'], 'unique': True},
            {'columns': ['order_date_key']},
            {'columns': ['product_key']},
            {'columns': ['customer_key']},
            {'columns': ['salesperson_key']},
            {'columns': ['territory_key']},
            {'columns': ['ship_geography_key']},
            {'columns': ['promotion_key']},
            {'columns': ['channel_key']},
            {'columns': ['sales_order_id']},
            {'columns': ['line_modified_at']},
        ]
    )
}}

-- Central Fact Table (Grain: 1 row = 1 product line item in 1 sales order).
-- End-to-End Incremental Merge on PostgreSQL 17 (avoids daily full table drop/recreate).
-- Additive measures: order_qty, gross_amount, discount_amount, net_revenue, line_cost,
--                    gross_profit, allocated_tax_amount, allocated_freight_amount, allocated_total_due.
-- Non-additive measures: unit_price, unit_price_discount_pct, unit_standard_cost, shipping_lead_days.
with lines as (
    select * from {{ ref('int_sales_order_lines') }}
    {% if is_incremental() %}
    where line_modified_at >= (
        select coalesce(max(line_modified_at), timestamp '1900-01-01 00:00:00')
        from {{ this }}
    )
    {% endif %}
),

dim_product as (
    select product_key, product_id, effective_from, effective_to
    from {{ ref('dim_product') }}
),
dim_customer as (select customer_key, customer_id from {{ ref('dim_customer') }}),
dim_salesperson as (select salesperson_key, salesperson_id from {{ ref('dim_salesperson') }}),
dim_territory as (select territory_key, territory_id from {{ ref('dim_territory') }}),
dim_geography as (select geography_key, address_id from {{ ref('dim_geography') }}),
dim_promotion as (select promotion_key, special_offer_id from {{ ref('dim_promotion') }}),
dim_channel as (select channel_key, is_online_order, order_status_code from {{ ref('dim_channel') }})

select
    {{ dbt_utils.generate_surrogate_key(['l.sales_order_id', 'l.sales_order_detail_id']) }} as sales_order_line_key,
    l.sales_order_id,
    l.sales_order_detail_id,
    l.sales_order_number,

    -- Date foreign keys (smart integer YYYYMMDD, -1 if NULL)
    {{ date_key('l.order_date', -1) }}                  as order_date_key,
    {{ date_key('l.due_date', -1) }}                    as due_date_key,
    {{ date_key('l.ship_date', -1) }}                   as ship_date_key,

    -- Conformed dimension foreign keys (mapped to '-1' Unknown member if unmatched)
    coalesce(dp.product_key, '-1')                      as product_key,
    coalesce(dc.customer_key, '-1')                     as customer_key,
    coalesce(ds.salesperson_key, '-1')                  as salesperson_key,
    coalesce(dt.territory_key, '-1')                    as territory_key,
    coalesce(dg.geography_key, '-1')                    as ship_geography_key,
    coalesce(dpr.promotion_key, '-1')                   as promotion_key,
    coalesce(dch.channel_key, '-1')                     as channel_key,

    -- Measures (Financial & Volume)
    l.order_qty,
    l.unit_price,
    l.unit_price_discount_pct,
    l.unit_standard_cost,
    l.gross_amount,
    l.discount_amount,
    l.net_revenue,
    l.line_cost,
    l.gross_profit,
    l.allocated_tax_amount,
    l.allocated_freight_amount,
    l.allocated_total_due,
    l.is_discounted,

    -- Order-to-Cash Fulfillment Metrics
    l.shipping_lead_days,
    l.is_on_time_delivery,

    -- Incremental watermark timestamp
    l.line_modified_at
from lines l
left join dim_product dp
    on l.product_id = dp.product_id
   and cast(l.order_date as timestamp) >= dp.effective_from
   and (cast(l.order_date as timestamp) < dp.effective_to or dp.effective_to is null)
left join dim_customer dc
    on l.customer_id = dc.customer_id
left join dim_salesperson ds
    on l.salesperson_id = ds.salesperson_id
left join dim_territory dt
    on l.territory_id = dt.territory_id
left join dim_geography dg
    on l.ship_to_address_id = dg.address_id
left join dim_promotion dpr
    on l.special_offer_id = dpr.special_offer_id
left join dim_channel dch
    on l.is_online_order = dch.is_online_order
   and l.order_status_code = dch.order_status_code
