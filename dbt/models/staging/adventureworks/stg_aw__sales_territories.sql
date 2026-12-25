with source as (
    select * from {{ source('adventureworks', 'salesterritory') }}
)

select
    cast(territoryid as integer)                    as territory_id,
    trim(name)                                      as territory_name,
    trim(countryregioncode)                         as country_region_code,
    trim(territory_group)                           as territory_group,
    cast(salesytd as numeric(14, 2))                as sales_ytd,
    cast(saleslastyear as numeric(14, 2))           as sales_last_year,
    cast(costytd as numeric(14, 2))                 as cost_ytd,
    cast(costlastyear as numeric(14, 2))            as cost_last_year,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
