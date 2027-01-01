{{
    config(
        indexes=[
            {'columns': ['customer_key'], 'unique': True},
            {'columns': ['customer_type', 'customer_segment']},
            {'columns': ['territory_group']},
        ]
    )
}}

-- Enterprise Customer RFM Segmentation & CLV Mart (B2C Individual & B2B Reseller).
-- Grain: 1 row = 1 active purchasing customer.
-- Reference date is anchored deterministically to the warehouse's MAX(order_date)
-- so segmentation stays reproducible regardless of when the pipeline executes.
with reference_date as (
    select max(d.date_day) as as_of_date
    from {{ ref('fact_sales_order_lines') }} f
    inner join {{ ref('dim_dates') }} d
        on f.order_date_key = d.date_key
    where d.date_key <> -1
),

customer_orders as (
    select
        f.customer_key,
        min(d.date_day)                                     as first_order_date,
        max(d.date_day)                                     as last_order_date,
        count(distinct f.sales_order_id)                    as frequency_orders,
        sum(f.order_qty)                                    as total_units_purchased,
        round(sum(f.net_revenue)::numeric, 2)               as monetary_net_revenue,
        round(sum(f.allocated_total_due)::numeric, 2)       as monetary_total_due,
        round(sum(f.gross_profit)::numeric, 2)              as total_gross_profit,
        round(sum(f.discount_amount)::numeric, 2)           as total_discount_received
    from {{ ref('fact_sales_order_lines') }} f
    inner join {{ ref('dim_dates') }} d
        on f.order_date_key = d.date_key
    where f.customer_key <> '-1'
      and d.date_key <> -1
    group by f.customer_key
),

enriched as (
    select
        co.customer_key,
        c.customer_id,
        c.customer_type,
        c.customer_name,
        c.store_name,
        coalesce(t.territory_name, 'Unknown')               as territory_name,
        coalesce(t.country_region_name, 'Unknown')          as country_region_name,
        coalesce(t.territory_group, 'Unknown')              as territory_group,
        r.as_of_date,
        co.first_order_date,
        co.last_order_date,
        (r.as_of_date - co.last_order_date)::integer        as recency_days,
        (co.last_order_date - co.first_order_date)::integer as tenure_days,
        co.frequency_orders,
        co.total_units_purchased,
        co.monetary_net_revenue,
        co.monetary_total_due,
        co.total_gross_profit,
        co.total_discount_received,
        round(
            (co.monetary_net_revenue / nullif(co.frequency_orders, 0))::numeric,
            2
        )                                                   as avg_order_value,
        round(
            case
                when co.monetary_net_revenue > 0
                then (co.total_gross_profit / co.monetary_net_revenue) * 100
                else 0
            end::numeric,
            2
        )                                                   as gross_margin_pct
    from customer_orders co
    cross join reference_date r
    inner join {{ ref('dim_customer') }} c
        on co.customer_key = c.customer_key
    left join {{ ref('dim_territory') }} t
        on c.territory_id = t.territory_id
),

-- Score RFM within each customer_type (B2C vs B2B) so bulk Resellers don't skew B2C quintiles
scored as (
    select
        *,
        -- Lower recency_days = more recent = higher R score (5 = best)
        ntile(5) over (
            partition by customer_type
            order by recency_days desc, customer_id asc
        )                                                   as r_score,
        ntile(5) over (
            partition by customer_type
            order by frequency_orders asc, monetary_net_revenue asc, customer_id asc
        )                                                   as f_score,
        ntile(5) over (
            partition by customer_type
            order by monetary_net_revenue asc, customer_id asc
        )                                                   as m_score
    from enriched
)

select
    *,
    (r_score + f_score + m_score)                           as rfm_total_score,
    r_score::text || f_score::text || m_score::text         as rfm_code,
    case
        when r_score >= 4 and f_score >= 4 and m_score >= 4 then 'Champions'
        when r_score >= 3 and f_score >= 4                  then 'Loyal Customers'
        when r_score >= 4 and f_score in (2, 3)             then 'Potential Loyalists'
        when r_score >= 4 and f_score = 1                   then 'New / Recent Buyers'
        when r_score <= 2 and (f_score >= 3 or m_score >= 4) then 'At Risk (High Value)'
        when r_score <= 2 and f_score <= 2                  then 'Hibernating / Lost'
        else 'Regular'
    end                                                     as customer_segment
from scored
