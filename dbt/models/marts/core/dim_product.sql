with products as (
    select * from {{ ref('int_products_enriched') }}
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['product_id']) }}  as product_key,
        product_id,
        product_number,
        product_name,
        category_name,
        subcategory_name,
        product_line,
        product_class,
        product_style,
        color,
        product_size,
        product_weight,
        standard_cost,
        list_price,
        is_manufactured,
        is_finished_good
    from products
),

unknown_member as (
    select
        '-1'                  as product_key,
        -1                    as product_id,
        'UNKNOWN'             as product_number,
        'Unknown Product'     as product_name,
        'Uncategorized'       as category_name,
        'Uncategorized'       as subcategory_name,
        'Other'               as product_line,
        'Standard'            as product_class,
        'Other'               as product_style,
        'N/A'                 as color,
        'N/A'                 as product_size,
        cast(null as numeric) as product_weight,
        cast(0 as numeric)    as standard_cost,
        cast(0 as numeric)    as list_price,
        false                 as is_manufactured,
        false                 as is_finished_good
)

select * from final
union all
select * from unknown_member
