with source as (
    select * from {{ source('adventureworks', 'productcategory') }}
)

select
    cast(productcategoryid as integer)              as product_category_id,
    trim(name)                                      as category_name,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
