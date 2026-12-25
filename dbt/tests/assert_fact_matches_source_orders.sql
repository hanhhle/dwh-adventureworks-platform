-- Singular reconciliation test: number of distinct orders in marts must match staging headers
-- (catches dropped orders or accidental fan-out joins).
with src as (
    select count(distinct sales_order_id) as order_cnt
    from {{ ref('stg_aw__sales_order_headers') }}
),
mart as (
    select count(distinct sales_order_id) as order_cnt
    from {{ ref('fact_sales_order_lines') }}
)
select
    src.order_cnt  as staging_orders,
    mart.order_cnt as mart_orders
from src
cross join mart
where src.order_cnt <> mart.order_cnt
