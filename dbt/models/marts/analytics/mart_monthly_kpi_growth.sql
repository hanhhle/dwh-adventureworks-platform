{{
    config(
        indexes=[
            {'columns': ['monthly_kpi_key'], 'unique': True},
            {'columns': ['month_start_date']},
            {'columns': ['sales_channel', 'territory_group']},
            {'columns': ['fiscal_year', 'fiscal_quarter']},
        ]
    )
}}

-- Executive Monthly KPI, MoM/YoY Growth & Order-to-Cash Fulfillment Mart.
-- Grain: 1 row = 1 calendar month x sales_channel x territory_group.
-- Uses calendar self-joins (month - 1 month, month - 12 months) instead of positional LAG()
-- so YoY & MoM percentages remain mathematically accurate even if a slice has sparse months.
with monthly_base as (
    select
        d.month_start_date,
        d.year_month,
        d.year_number,
        d.month_number,
        d.month_short_name,
        d.quarter_number,
        d.year_quarter,
        d.fiscal_year,
        d.fiscal_quarter,
        d.fiscal_year_quarter,
        ch.sales_channel,
        t.territory_group,
        count(distinct f.sales_order_id)                    as total_orders,
        count(*)                                            as total_order_lines,
        count(distinct f.customer_key)                      as active_customers,
        sum(f.order_qty)                                    as total_units,
        round(sum(f.gross_amount)::numeric, 2)              as gross_amount,
        round(sum(f.discount_amount)::numeric, 2)           as discount_amount,
        round(sum(f.net_revenue)::numeric, 2)               as net_revenue,
        round(sum(f.line_cost)::numeric, 2)                 as line_cost,
        round(sum(f.gross_profit)::numeric, 2)              as gross_profit,
        round(sum(f.allocated_tax_amount)::numeric, 2)      as allocated_tax_amount,
        round(sum(f.allocated_freight_amount)::numeric, 2)  as allocated_freight_amount,
        round(sum(f.allocated_total_due)::numeric, 2)       as allocated_total_due,
        sum(case when f.is_discounted then 1 else 0 end)    as discounted_lines,
        round(avg(f.shipping_lead_days)::numeric, 2)        as avg_shipping_lead_days,
        round(
            case
                when count(f.is_on_time_delivery) > 0
                then (sum(case when f.is_on_time_delivery then 1 else 0 end)::numeric
                      / count(f.is_on_time_delivery)) * 100
                else null
            end::numeric,
            2
        )                                                   as on_time_delivery_rate_pct
    from {{ ref('fact_sales_order_lines') }} f
    inner join {{ ref('dim_dates') }} d
        on f.order_date_key = d.date_key
    inner join {{ ref('dim_channel') }} ch
        on f.channel_key = ch.channel_key
    inner join {{ ref('dim_territory') }} t
        on f.territory_key = t.territory_key
    where d.date_key <> -1
    group by 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12
)

select
    {{ dbt_utils.generate_surrogate_key(['cur.year_month', 'cur.sales_channel', 'cur.territory_group']) }}
                                                            as monthly_kpi_key,
    cur.month_start_date,
    cur.year_month,
    cur.year_number,
    cur.month_number,
    cur.month_short_name,
    cur.quarter_number,
    cur.year_quarter,
    cur.fiscal_year,
    cur.fiscal_quarter,
    cur.fiscal_year_quarter,
    cur.sales_channel,
    cur.territory_group,
    cur.total_orders,
    cur.total_order_lines,
    cur.active_customers,
    cur.total_units,
    cur.gross_amount,
    cur.discount_amount,
    cur.net_revenue,
    cur.line_cost,
    cur.gross_profit,
    cur.allocated_tax_amount,
    cur.allocated_freight_amount,
    cur.allocated_total_due,
    round((cur.net_revenue / nullif(cur.total_orders, 0))::numeric, 2)
                                                            as avg_order_value,
    round(
        case
            when cur.net_revenue > 0
            then (cur.gross_profit / cur.net_revenue) * 100
            else 0
        end::numeric,
        2
    )                                                       as gross_margin_pct,
    round(
        case
            when cur.gross_amount > 0
            then (cur.discount_amount / cur.gross_amount) * 100
            else 0
        end::numeric,
        2
    )                                                       as discount_rate_pct,
    round(
        (cur.discounted_lines::numeric / nullif(cur.total_order_lines, 0)) * 100,
        2
    )                                                       as discounted_line_pct,
    cur.avg_shipping_lead_days,
    cur.on_time_delivery_rate_pct,
    prev_m.net_revenue                                      as prev_month_net_revenue,
    round(
        case
            when prev_m.net_revenue is not null and prev_m.net_revenue > 0
            then ((cur.net_revenue - prev_m.net_revenue) / prev_m.net_revenue) * 100
            else null
        end::numeric,
        2
    )                                                       as mom_revenue_growth_pct,
    prev_y.net_revenue                                      as prev_year_net_revenue,
    round(
        case
            when prev_y.net_revenue is not null and prev_y.net_revenue > 0
            then ((cur.net_revenue - prev_y.net_revenue) / prev_y.net_revenue) * 100
            else null
        end::numeric,
        2
    )                                                       as yoy_revenue_growth_pct
from monthly_base cur
left join monthly_base prev_m
    on cur.sales_channel = prev_m.sales_channel
   and cur.territory_group = prev_m.territory_group
   and prev_m.month_start_date = cast(cur.month_start_date - interval '1 month' as date)
left join monthly_base prev_y
    on cur.sales_channel = prev_y.sales_channel
   and cur.territory_group = prev_y.territory_group
   and prev_y.month_start_date = cast(cur.month_start_date - interval '12 months' as date)
