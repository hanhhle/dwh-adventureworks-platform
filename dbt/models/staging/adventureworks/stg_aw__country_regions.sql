with source as (
    select * from {{ source('adventureworks', 'countryregion') }}
)

select
    trim(countryregioncode)                         as country_region_code,
    trim(name)                                      as country_region_name,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
