{% snapshot snap_products %}

{{
    config(
        unique_key='product_id',
        strategy='check',
        check_cols=[
            'product_name',
            'category_name',
            'subcategory_name',
            'product_line',
            'product_class',
            'product_style',
            'color',
            'product_size',
            'standard_cost',
            'list_price',
        ],
        invalidate_hard_deletes=True,
    )
}}

-- SCD Type 2 snapshot tracking historical changes in product attributes & pricing.
select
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
from {{ ref('int_products_enriched') }}

{% endsnapshot %}
