with source as (
    select * from {{ source('adventureworks', 'product') }}
)

select
    cast(productid as integer)                      as product_id,
    trim(name)                                      as product_name,
    trim(productnumber)                             as product_number,
    cast(makeflag as boolean)                       as is_manufactured,
    cast(finishedgoodsflag as boolean)              as is_finished_good,
    coalesce(nullif(trim(color), ''), 'N/A')        as color,
    cast(safetystocklevel as integer)               as safety_stock_level,
    cast(reorderpoint as integer)                   as reorder_point,
    cast(standardcost as numeric(14, 4))            as standard_cost,
    cast(listprice as numeric(14, 4))               as list_price,
    nullif(trim(size), '')                          as product_size,
    cast(weight as numeric(10, 2))                  as product_weight,
    cast(daystomanufacture as integer)              as days_to_manufacture,
    nullif(trim(productline), '')                   as product_line_code,
    nullif(trim(class), '')                         as product_class_code,
    nullif(trim(style), '')                         as product_style_code,
    cast(productsubcategoryid as integer)           as product_subcategory_id,
    cast(productmodelid as integer)                 as product_model_id,
    cast(sellstartdate as date)                     as sell_start_date,
    cast(sellenddate as date)                       as sell_end_date,
    cast(discontinueddate as date)                  as discontinued_date,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
