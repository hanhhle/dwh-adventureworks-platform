{{
    config(
        indexes=[
            {'columns': ['product_key'], 'unique': True},
            {'columns': ['product_id', 'effective_from']},
            {'columns': ['is_current']},
            {'columns': ['category_name', 'subcategory_name']},
        ]
    )
}}

-- SCD Type 2 Product Dimension (Category -> Subcategory -> Product + version history).
-- Built from `snap_products`. Each historical version gets its own surrogate `product_key`.
-- The first version per product is anchored to '1900-01-01' so historical orders (2022-2025)
-- always match cleanly without dropping to Unknown ('-1') or causing fan-out.
with snap as (
    select
        *,
        row_number() over (
            partition by product_id
            order by dbt_valid_from asc
        ) as version_num
    from {{ ref('snap_products') }}
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['product_id', 'dbt_valid_from']) }} as product_key,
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
        is_finished_good,
        case
            when version_num = 1 then timestamp '1900-01-01 00:00:00'
            else cast(dbt_valid_from as timestamp)
        end                                                                      as effective_from,
        cast(dbt_valid_to as timestamp)                                          as effective_to,
        (dbt_valid_to is null)                                                   as is_current
    from snap
),

unknown_member as (
    select
        '-1'                            as product_key,
        -1                              as product_id,
        'UNKNOWN'                       as product_number,
        'Unknown Product'               as product_name,
        'Uncategorized'                 as category_name,
        'Uncategorized'                 as subcategory_name,
        'Other'                         as product_line,
        'Standard'                      as product_class,
        'Other'                         as product_style,
        'N/A'                           as color,
        'N/A'                           as product_size,
        cast(null as numeric)           as product_weight,
        cast(0 as numeric)              as standard_cost,
        cast(0 as numeric)              as list_price,
        false                           as is_manufactured,
        false                           as is_finished_good,
        timestamp '1900-01-01 00:00:00' as effective_from,
        cast(null as timestamp)         as effective_to,
        true                            as is_current
)

select * from final
union all
select * from unknown_member
