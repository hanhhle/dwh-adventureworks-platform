-- Joins order details + headers + point-in-time standard cost from productcosthistory
-- (falling back to product.standard_cost if no cost history window matches).
-- ROW_NUMBER() guarantees 1:1 grain preservation (zero fan-out).
with details as (
    select * from {{ ref('stg_aw__sales_order_details') }}
),

headers as (
    select * from {{ ref('stg_aw__sales_order_headers') }}
),

products as (
    select product_id, standard_cost as current_standard_cost
    from {{ ref('stg_aw__products') }}
),

cost_history as (
    select * from {{ ref('stg_aw__product_cost_history') }}
),

joined as (
    select
        d.sales_order_id,
        d.sales_order_detail_id,
        h.sales_order_number,
        h.order_date,
        h.due_date,
        h.ship_date,
        h.order_status_code,
        h.order_status_name,
        h.is_online_order,
        h.sales_channel,
        h.customer_id,
        h.salesperson_id,
        h.territory_id,
        h.ship_to_address_id,
        d.product_id,
        d.special_offer_id,
        d.order_qty,
        d.unit_price,
        d.unit_price_discount_pct,
        coalesce(ch.standard_cost, p.current_standard_cost, 0) as unit_standard_cost,
        row_number() over (
            partition by d.sales_order_id, d.sales_order_detail_id
            order by ch.cost_start_date desc nulls last
        ) as rn
    from details d
    inner join headers h
        on d.sales_order_id = h.sales_order_id
    left join products p
        on d.product_id = p.product_id
    left join cost_history ch
        on d.product_id = ch.product_id
       and h.order_date >= ch.cost_start_date
       and h.order_date <= coalesce(ch.cost_end_date, date '9999-12-31')
),

calculated as (
    select
        sales_order_id,
        sales_order_detail_id,
        sales_order_number,
        order_date,
        due_date,
        ship_date,
        order_status_code,
        order_status_name,
        is_online_order,
        sales_channel,
        customer_id,
        salesperson_id,
        territory_id,
        ship_to_address_id,
        product_id,
        special_offer_id,
        order_qty,
        unit_price,
        unit_price_discount_pct,
        unit_standard_cost,
        round(order_qty * unit_price, 2)                                            as gross_amount,
        round(order_qty * unit_price * unit_price_discount_pct, 2)                  as discount_amount,
        round(order_qty * unit_price * (1 - unit_price_discount_pct), 2)            as net_revenue,
        round(order_qty * unit_standard_cost, 2)                                    as line_cost,
        (unit_price_discount_pct > 0)                                               as is_discounted
    from joined
    where rn = 1
)

select
    *,
    round(net_revenue - line_cost, 2)                                               as gross_profit
from calculated
