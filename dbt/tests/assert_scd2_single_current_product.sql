-- SCD Type 2 invariant test on dim_product:
-- 1) Every product_id must have at most ONE active version (is_current = true).
-- 2) Version validity intervals [effective_from, effective_to) must never overlap.
with versions as (
    select
        product_id,
        product_key,
        effective_from,
        coalesce(effective_to, timestamp '9999-12-31 23:59:59') as effective_to_bound,
        is_current
    from {{ ref('dim_product') }}
    where product_id <> -1
),

multi_current as (
    select
        product_id,
        'multiple_current_versions' as violation_type,
        count(*)                    as violation_count
    from versions
    where is_current = true
    group by product_id
    having count(*) > 1
),

overlapping_windows as (
    select
        a.product_id,
        'overlapping_scd2_window'   as violation_type,
        count(*)                    as violation_count
    from versions a
    inner join versions b
        on a.product_id = b.product_id
       and a.product_key < b.product_key
       and a.effective_from < b.effective_to_bound
       and b.effective_from < a.effective_to_bound
    group by a.product_id
)

select * from multi_current
union all
select * from overlapping_windows
