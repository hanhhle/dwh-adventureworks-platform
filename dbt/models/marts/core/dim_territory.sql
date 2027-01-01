{{
    config(
        indexes=[
            {'columns': ['territory_key'], 'unique': True},
            {'columns': ['territory_id'], 'unique': True},
            {'columns': ['territory_group']},
        ]
    )
}}

with territories as (
    select * from {{ ref('stg_aw__sales_territories') }}
),

countries as (
    select * from {{ ref('stg_aw__country_regions') }}
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['t.territory_id']) }}  as territory_key,
        t.territory_id,
        t.territory_name,
        t.country_region_code,
        coalesce(c.country_region_name, t.country_region_code)      as country_region_name,
        t.territory_group
    from territories t
    left join countries c
        on t.country_region_code = c.country_region_code
),

unknown_member as (
    select
        '-1'                  as territory_key,
        -1                    as territory_id,
        'Unknown Territory'   as territory_name,
        'N/A'                 as country_region_code,
        'Unknown'             as country_region_name,
        'Unknown'             as territory_group
)

select * from final
union all
select * from unknown_member
