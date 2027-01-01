{{
    config(
        indexes=[
            {'columns': ['quota_attainment_key'], 'unique': True},
            {'columns': ['quota_year', 'quota_quarter']},
            {'columns': ['salesperson_key']},
            {'columns': ['territory_key']},
        ]
    )
}}

-- Analytics Reporting Mart for BQ2 (Actual vs Quota) & Salesperson Quadrant Analysis.
-- Grain: 1 row = 1 salesperson x 1 calendar quarter (B2B Reseller channel only).
-- Pre-aggregates fact_sales_order_lines at quarterly salesperson grain before joining
-- fact_sales_quota, eliminating any risk of fan-out / double-counting in Metabase BI.
with quotas as (
    select
        salesperson_key,
        territory_key,
        quota_year,
        quota_quarter,
        min(sales_quota_key)                                as sales_quota_key,
        min(quota_date_key)                                 as quota_date_key,
        sum(sales_quota)                                    as sales_quota
    from {{ ref('fact_sales_quota') }}
    group by 1, 2, 3, 4
),

-- Aggregate actuals strictly for B2B Reseller orders (salesperson_key <> '-1')
actuals as (
    select
        f.salesperson_key,
        d.year_number                                       as order_year,
        d.quarter_number                                    as order_quarter,
        count(distinct f.sales_order_id)                    as actual_orders,
        count(distinct f.customer_key)                      as active_b2b_customers,
        sum(f.order_qty)                                    as actual_units,
        round(sum(f.net_revenue)::numeric, 2)               as actual_net_revenue,
        round(sum(f.allocated_total_due)::numeric, 2)       as actual_total_due,
        round(sum(f.gross_profit)::numeric, 2)              as actual_gross_profit,
        round(sum(f.discount_amount)::numeric, 2)           as actual_discount_amount
    from {{ ref('fact_sales_order_lines') }} f
    inner join {{ ref('dim_dates') }} d
        on f.order_date_key = d.date_key
    inner join {{ ref('dim_channel') }} ch
        on f.channel_key = ch.channel_key
    where ch.is_online_order = false
      and f.salesperson_key <> '-1'
      and d.date_key <> -1
    group by 1, 2, 3
),

dim_sp as (
    select salesperson_key, salesperson_id, salesperson_name, commission_pct, bonus
    from {{ ref('dim_salesperson') }}
),

dim_terr as (
    select territory_key, territory_id, territory_name, country_region_name, territory_group
    from {{ ref('dim_territory') }}
),

combined as (
    select
        {{ dbt_utils.generate_surrogate_key(['q.salesperson_key', 'q.quota_year', 'q.quota_quarter']) }}
                                                            as quota_attainment_key,
        q.sales_quota_key,
        q.quota_date_key,
        q.quota_year,
        q.quota_quarter,
        q.quota_year::text || '-Q' || q.quota_quarter::text as year_quarter,
        q.salesperson_key,
        sp.salesperson_id,
        sp.salesperson_name,
        sp.commission_pct,
        q.territory_key,
        t.territory_name,
        t.country_region_name,
        t.territory_group,
        round(q.sales_quota::numeric, 2)                    as sales_quota,
        coalesce(a.actual_orders, 0)                        as actual_orders,
        coalesce(a.active_b2b_customers, 0)                 as active_b2b_customers,
        coalesce(a.actual_units, 0)                         as actual_units,
        coalesce(a.actual_net_revenue, 0::numeric(14, 2))   as actual_net_revenue,
        coalesce(a.actual_total_due, 0::numeric(14, 2))     as actual_total_due,
        coalesce(a.actual_gross_profit, 0::numeric(14, 2))  as actual_gross_profit,
        coalesce(a.actual_discount_amount, 0::numeric(14, 2)) as actual_discount_amount
    from quotas q
    left join actuals a
        on q.salesperson_key = a.salesperson_key
       and q.quota_year = a.order_year
       and q.quota_quarter = a.order_quarter
    left join dim_sp sp
        on q.salesperson_key = sp.salesperson_key
    left join dim_terr t
        on q.territory_key = t.territory_key
)

select
    *,
    round((actual_net_revenue - sales_quota)::numeric, 2)   as quota_variance,
    round(
        case
            when sales_quota > 0
            then (actual_net_revenue / sales_quota) * 100
            else 0
        end::numeric,
        2
    )                                                       as attainment_pct,
    round(
        case
            when actual_net_revenue > 0
            then (actual_gross_profit / actual_net_revenue) * 100
            else 0
        end::numeric,
        2
    )                                                       as gross_margin_pct,
    case
        when sales_quota > 0 and (actual_net_revenue / sales_quota) >= 1.00
            then 'Exceeded (>=100%)'
        when sales_quota > 0 and (actual_net_revenue / sales_quota) >= 0.85
            then 'On Track (85-99%)'
        else 'Below Target (<85%)'
    end                                                     as attainment_tier
from combined
