-- Flattens the 3NF product hierarchy (product -> subcategory -> category)
-- and decodes AdventureWorks short codes into human-readable BI labels.
with products as (
    select * from {{ ref('stg_aw__products') }}
),

subcategories as (
    select * from {{ ref('stg_aw__product_subcategories') }}
),

categories as (
    select * from {{ ref('stg_aw__product_categories') }}
)

select
    p.product_id,
    p.product_name,
    p.product_number,
    p.is_manufactured,
    p.is_finished_good,
    p.color,
    coalesce(p.product_size, 'N/A')                 as product_size,
    p.product_weight,
    p.standard_cost,
    p.list_price,
    p.safety_stock_level,
    p.reorder_point,
    case p.product_line_code
        when 'R' then 'Road'
        when 'M' then 'Mountain'
        when 'T' then 'Touring'
        when 'S' then 'Standard'
        else 'Other'
    end                                             as product_line,
    case p.product_class_code
        when 'H' then 'High'
        when 'M' then 'Medium'
        when 'L' then 'Low'
        else 'Standard'
    end                                             as product_class,
    case p.product_style_code
        when 'W' then 'Womens'
        when 'M' then 'Mens'
        when 'U' then 'Universal'
        else 'Other'
    end                                             as product_style,
    coalesce(s.subcategory_name, 'Uncategorized')   as subcategory_name,
    coalesce(c.category_name, 'Uncategorized')      as category_name,
    p.sell_start_date,
    p.sell_end_date
from products p
left join subcategories s
    on p.product_subcategory_id = s.product_subcategory_id
left join categories c
    on s.product_category_id = c.product_category_id
