{{
    config(
        indexes=[
            {'columns': ['geography_key'], 'unique': True},
            {'columns': ['address_id'], 'unique': True},
            {'columns': ['country_region_code', 'state_province_code']},
        ]
    )
}}

with geo as (
    select * from {{ ref('int_geography_enriched') }}
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['address_id']) }}  as geography_key,
        address_id,
        city,
        state_province_code,
        state_province_name,
        country_region_code,
        country_region_name,
        postal_code,
        territory_id,
        territory_name,
        territory_group
    from geo
),

unknown_member as (
    select
        '-1'                  as geography_key,
        -1                    as address_id,
        'Unknown'             as city,
        'N/A'                 as state_province_code,
        'Unknown'             as state_province_name,
        'N/A'                 as country_region_code,
        'Unknown'             as country_region_name,
        'N/A'                 as postal_code,
        cast(null as integer) as territory_id,
        'Unknown'             as territory_name,
        'Unknown'             as territory_group
)

select * from final
union all
select * from unknown_member
