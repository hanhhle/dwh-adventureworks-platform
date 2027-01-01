-- Singular test: every order line must have positive quantity and non-negative financial amounts.
select
    sales_order_line_key,
    sales_order_id,
    order_qty,
    net_revenue,
    line_cost,
    allocated_total_due
from {{ ref('fact_sales_order_lines') }}
where order_qty <= 0
   or net_revenue < 0
   or line_cost < 0
   or allocated_tax_amount < 0
   or allocated_freight_amount < 0
   or allocated_total_due < 0
