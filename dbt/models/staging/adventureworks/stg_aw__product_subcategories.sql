with source as (
    select * from {{ source('adventureworks', 'productsubcategory') }}
)

select
    cast(productsubcategoryid as integer)           as product_subcategory_id,
    cast(productcategoryid as integer)              as product_category_id,
    trim(name)                                      as subcategory_name,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
