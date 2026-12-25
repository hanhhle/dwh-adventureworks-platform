with source as (
    select * from {{ source('adventureworks', 'stateprovince') }}
)

select
    cast(stateprovinceid as integer)                as state_province_id,
    trim(stateprovincecode)                         as state_province_code,
    trim(countryregioncode)                         as country_region_code,
    cast(isonlystateprovinceflag as boolean)        as is_only_state_province,
    trim(name)                                      as state_province_name,
    cast(territoryid as integer)                    as territory_id,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
