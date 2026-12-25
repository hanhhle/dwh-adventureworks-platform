with source as (
    select * from {{ source('adventureworks', 'person') }}
)

select
    cast(businessentityid as integer)               as person_id,
    trim(persontype)                                as person_type,
    nullif(trim(title), '')                         as title,
    trim(firstname)                                 as first_name,
    nullif(trim(middlename), '')                    as middle_name,
    trim(lastname)                                  as last_name,
    nullif(trim(suffix), '')                        as suffix,
    trim(concat_ws(' ', nullif(trim(firstname), ''), nullif(trim(middlename), ''), nullif(trim(lastname), ''))) as full_name,
    cast(emailpromotion as integer)                 as email_promotion_code,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
