\echo '=== 1. SO DONG TUNG BANG CHINH ==='
ANALYZE;
SELECT schemaname, relname AS table_name, n_live_tup AS approx_rows
FROM pg_stat_user_tables
WHERE schemaname IN ('sales', 'production', 'person', 'humanresources', 'purchasing')
  AND n_live_tup > 0
ORDER BY schemaname, n_live_tup DESC;

\echo '=== 2. KHOANG THOI GIAN & DOANH THU THEO NAM ==='
SELECT
    EXTRACT(YEAR FROM orderdate)::INT AS order_year,
    COUNT(*) AS total_orders,
    MIN(orderdate)::DATE AS min_date,
    MAX(orderdate)::DATE AS max_date,
    ROUND(SUM(subtotal)::NUMERIC, 2) AS total_subtotal,
    ROUND(SUM(totaldue)::NUMERIC, 2) AS total_due
FROM sales.salesorderheader
GROUP BY 1
ORDER BY 1;

\echo '=== 3. TY LE NULL TREN CAC KHOA NGOAI (SALESORDERHEADER) ==='
SELECT
    COUNT(*) AS total_rows,
    COUNT(*) FILTER (WHERE customerid IS NULL) AS null_customer,
    COUNT(*) FILTER (WHERE salespersonid IS NULL) AS null_salesperson,
    COUNT(*) FILTER (WHERE territoryid IS NULL) AS null_territory,
    COUNT(*) FILTER (WHERE currencyrateid IS NULL) AS null_currencyrate,
    COUNT(*) FILTER (WHERE shipdate IS NULL) AS null_shipdate
FROM sales.salesorderheader;

\echo '=== 4. KIEM TRA GRAIN (SALESORDERDETAIL) ==='
SELECT
    COUNT(*) AS total_detail_rows,
    COUNT(DISTINCT salesorderid) AS distinct_orders,
    COUNT(DISTINCT (salesorderid, salesorderdetailid)) AS distinct_pk
FROM sales.salesorderdetail;

\echo '=== 5. CO TRANG THAI CHO JUNK DIMENSION ==='
SELECT status, onlineorderflag, COUNT(*) AS order_count
FROM sales.salesorderheader
GROUP BY 1, 2
ORDER BY 1, 2;

\echo '=== 6. TON KHO VS SAFETY STOCK & HIERARCHY SAN PHAM ==='
SELECT
    COUNT(DISTINCT p.productid) AS products_in_inventory,
    COUNT(DISTINCT p.productid) FILTER (WHERE inv.total_qty < p.safetystocklevel) AS below_safety_stock,
    COUNT(DISTINCT p.productid) FILTER (WHERE p.productsubcategoryid IS NULL) AS null_subcategory
FROM production.product p
JOIN (
    SELECT productid, SUM(quantity) AS total_qty
    FROM production.productinventory
    GROUP BY productid
) inv ON p.productid = inv.productid;
