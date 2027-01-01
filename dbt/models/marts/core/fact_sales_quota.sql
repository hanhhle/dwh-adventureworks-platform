{{
    config(
        indexes=[
            {'columns': ['sales_quota_key'], 'unique': True},
            {'columns': ['quota_date_key']},
            {'columns': ['salesperson_key']},
            {'columns': ['territory_key']},
            {'columns': ['quota_year', 'quota_quarter']},
        ]
    )
}}

-- Secondary Fact Table (Grain: 1 row = 1 salesperson x 1 quota period / quarter).
-- Separated from fact_sales_order_lines to prevent fan-out / double-counting when comparing Actual vs Quota (BQ2).
with quotas as (
    select * from {{ ref('stg_aw__salesperson_quota_history') }}
),

dim_salesperson as (
    select salesperson_key, salesperson_id, territory_id
    from {{ ref('dim_salesperson') }}
),

dim_territory as (
    select territory_key, territory_id
    from {{ ref('dim_territory') }}
)

select
    {{ dbt_utils.generate_surrogate_key(['q.salesperson_id', 'q.quota_date']) }} as sales_quota_key,
    {{ date_key('q.quota_date', -1) }}              as quota_date_key,
    coalesce(ds.salesperson_key, '-1')              as salesperson_key,
    coalesce(dt.territory_key, '-1')                as territory_key,
    cast(extract(year from q.quota_date) as integer)    as quota_year,
    cast(extract(quarter from q.quota_date) as integer) as quota_quarter,
    q.sales_quota
from quotas q
left join dim_salesperson ds
    on q.salesperson_id = ds.salesperson_id
left join dim_territory dt
    on ds.territory_id = dt.territory_id
