-- Financial reconciliation test:
-- Verifies that total net_revenue and allocated_total_due in marts.fact_sales_order_lines
-- reconcile tightly with salesorderheader.subtotal and salesorderheader.total_due in staging.
-- Catches dropped order lines, fan-out joins, or broken tax/freight allocation (>0.05% drift).
with src as (
    select
        round(sum(subtotal)::numeric, 2)            as src_subtotal,
        round(sum(total_due)::numeric, 2)           as src_total_due
    from {{ ref('stg_aw__sales_order_headers') }}
),

mart as (
    select
        round(sum(net_revenue)::numeric, 2)         as mart_net_revenue,
        round(sum(allocated_total_due)::numeric, 2) as mart_total_due
    from {{ ref('fact_sales_order_lines') }}
)

select
    src.src_subtotal,
    mart.mart_net_revenue,
    abs(src.src_subtotal - mart.mart_net_revenue)   as subtotal_diff,
    src.src_total_due,
    mart.mart_total_due,
    abs(src.src_total_due - mart.mart_total_due)    as total_due_diff
from src
cross join mart
where (
        abs(src.src_subtotal - mart.mart_net_revenue) > 5.00
        and abs(src.src_subtotal - mart.mart_net_revenue) / nullif(src.src_subtotal, 0) > 0.0005
      )
   or (
        abs(src.src_total_due - mart.mart_total_due) > 5.00
        and abs(src.src_total_due - mart.mart_total_due) / nullif(src.src_total_due, 0) > 0.0005
      )
