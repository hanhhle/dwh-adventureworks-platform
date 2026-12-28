-- Central Fact Table (Grain: 1 row = 1 product line item in 1 sales order).
-- Additive measures: order_qty, gross_amount, discount_amount, net_revenue, line_cost, gross_profit.
-- Non-additive measures: unit_price, unit_price_discount_pct, unit_standard_cost.
with lines as (
    select * from {{ ref('int_sales_order_lines') }}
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
    dch.channel_key                                     as channel_key,

    -- Measures
    l.order_qty,
    l.unit_price,
    l.unit_price_discount_pct,
    l.unit_standard_cost,
    l.gross_amount,
    l.discount_amount,
    l.net_revenue,
    l.line_cost,
    l.gross_profit,
    l.is_discounted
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
inner join dim_channel dch
    on l.is_online_order = dch.is_online_order
   and l.order_status_code = dch.order_status_code
