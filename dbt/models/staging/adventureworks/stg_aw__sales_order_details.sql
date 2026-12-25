with source as (
    select * from {{ source('adventureworks', 'salesorderdetail') }}
)

select
    cast(salesorderid as integer)                   as sales_order_id,
    cast(salesorderdetailid as integer)             as sales_order_detail_id,
    nullif(trim(carriertrackingnumber), '')         as carrier_tracking_number,
    cast(orderqty as integer)                       as order_qty,
    cast(productid as integer)                      as product_id,
    cast(specialofferid as integer)                 as special_offer_id,
    cast(unitprice as numeric(14, 4))               as unit_price,
    cast(unitpricediscount as numeric(8, 4))        as unit_price_discount_pct,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
