with source as (
    select * from {{ source('adventureworks', 'customer') }}
)

select
    cast(customerid as integer)                     as customer_id,
    cast(personid as integer)                       as person_id,
    cast(storeid as integer)                        as store_id,
    cast(territoryid as integer)                    as territory_id,
    case
        when storeid is not null then 'Reseller'
        else 'Individual'
    end                                             as customer_type,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
