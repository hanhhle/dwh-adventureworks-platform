with source as (
    select * from {{ source('adventureworks', 'specialoffer') }}
)

select
    cast(specialofferid as integer)                 as special_offer_id,
    trim(description)                               as offer_description,
    cast(discountpct as numeric(8, 4))              as discount_pct,
    trim(type)                                      as offer_type,
    trim(category)                                  as offer_category,
    cast(startdate as date)                         as start_date,
    cast(enddate as date)                           as end_date,
    cast(minqty as integer)                         as min_qty,
    cast(maxqty as integer)                         as max_qty,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
