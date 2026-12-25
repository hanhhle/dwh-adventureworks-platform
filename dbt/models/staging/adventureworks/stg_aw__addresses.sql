with source as (
    select * from {{ source('adventureworks', 'address') }}
)

select
    cast(addressid as integer)                      as address_id,
    trim(addressline1)                              as address_line_1,
    nullif(trim(addressline2), '')                  as address_line_2,
    trim(city)                                      as city,
    cast(stateprovinceid as integer)                as state_province_id,
    trim(postalcode)                                as postal_code,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
