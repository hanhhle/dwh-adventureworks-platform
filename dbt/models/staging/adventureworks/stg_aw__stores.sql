with source as (
    select * from {{ source('adventureworks', 'store') }}
)

select
    cast(businessentityid as integer)               as store_id,
    trim(name)                                      as store_name,
    cast(salespersonid as integer)                  as salesperson_id,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
