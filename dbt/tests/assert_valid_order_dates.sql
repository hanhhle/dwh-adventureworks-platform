-- Business temporal invariant test:
-- No order line may have ship_date or due_date earlier than order_date.
-- Smart integer keys (YYYYMMDD) preserve chronological ordering (excluding Unknown = -1).
select
    sales_order_line_key,
    sales_order_id,
    order_date_key,
    due_date_key,
    ship_date_key
from {{ ref('fact_sales_order_lines') }}
where order_date_key <> -1
  and (
      (due_date_key <> -1 and due_date_key < order_date_key)
      or (ship_date_key <> -1 and ship_date_key < order_date_key)
  )
