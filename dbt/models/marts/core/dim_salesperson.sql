{{
    config(
        indexes=[
            {'columns': ['salesperson_key'], 'unique': True},
            {'columns': ['salesperson_id'], 'unique': True},
        ]
    )
}}

with salespersons as (
    select * from {{ ref('stg_aw__salespersons') }}
),

persons as (
    select * from {{ ref('stg_aw__persons') }}
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['sp.salesperson_id']) }} as salesperson_key,
        sp.salesperson_id,
        coalesce(p.full_name, 'Salesperson #' || sp.salesperson_id::text) as salesperson_name,
        sp.territory_id,
        sp.commission_pct,
        sp.bonus,
        sp.current_sales_quota
    from salespersons sp
    left join persons p
        on sp.salesperson_id = p.person_id
),

unknown_member as (
    select
        '-1'                           as salesperson_key,
        -1                             as salesperson_id,
        'Online / No Salesperson'      as salesperson_name,
        cast(null as integer)          as territory_id,
        cast(0 as numeric(8, 4))       as commission_pct,
        cast(0 as numeric(14, 2))      as bonus,
        cast(null as numeric(14, 2))   as current_sales_quota
)

select * from final
union all
select * from unknown_member
