with source as (
    select * from {{ source('adventureworks', 'productcosthistory') }}
)

select
    cast(productid as integer)                      as product_id,
    cast(startdate as date)                         as cost_start_date,
    cast(enddate as date)                           as cost_end_date,
    cast(standardcost as numeric(14, 4))            as standard_cost,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
