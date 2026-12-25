with source as (
    select * from {{ source('adventureworks', 'salesperson') }}
)

select
    cast(businessentityid as integer)               as salesperson_id,
    cast(territoryid as integer)                    as territory_id,
    cast(salesquota as numeric(14, 2))              as current_sales_quota,
    cast(bonus as numeric(14, 2))                   as bonus,
    cast(commissionpct as numeric(8, 4))            as commission_pct,
    cast(salesytd as numeric(14, 2))                as sales_ytd,
    cast(saleslastyear as numeric(14, 2))           as sales_last_year,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
