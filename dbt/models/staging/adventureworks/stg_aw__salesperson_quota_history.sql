with source as (
    select * from {{ source('adventureworks', 'salespersonquotahistory') }}
)

select
    cast(businessentityid as integer)               as salesperson_id,
    cast(quotadate as date)                         as quota_date,
    cast(salesquota as numeric(14, 2))              as sales_quota,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
