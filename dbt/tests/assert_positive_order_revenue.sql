-- Singular test: every order line must have positive quantity and non-negative net revenue.
select
    sales_order_line_key,
    sales_order_id,
    order_qty,
    net_revenue
from {{ ref('fact_sales_order_lines') }}
where order_qty <= 0
   or net_revenue < 0
   or line_cost < 0
