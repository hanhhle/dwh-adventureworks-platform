-- =====================================================================
-- AdventureWorks OLTP - 3NF Verification Script
-- Mục đích: Chứng minh schema đạt chuẩn 3NF (PK, FK, CHECK, không trùng lặp bắc cầu)
-- =====================================================================

\echo '=== 1. TỔNG QUAN CONSTRAINTS (PK, FK, CHECK, UNIQUE) THEO SCHEMA ==='
SELECT
    tc.table_schema,
    COUNT(DISTINCT tc.table_name) AS total_tables,
    COUNT(*) FILTER (WHERE tc.constraint_type = 'PRIMARY KEY') AS pk_count,
    COUNT(*) FILTER (WHERE tc.constraint_type = 'FOREIGN KEY') AS fk_count,
    COUNT(*) FILTER (WHERE tc.constraint_type = 'CHECK') AS check_count,
    COUNT(*) FILTER (WHERE tc.constraint_type = 'UNIQUE') AS unique_count
FROM information_schema.table_constraints tc
WHERE tc.table_schema IN ('person', 'humanresources', 'production', 'purchasing', 'sales')
GROUP BY tc.table_schema
ORDER BY tc.table_schema;

\echo ''
\echo '=== 2. KIỂM TRA BẢNG NÀO THIẾU PRIMARY KEY (PHẢI RA 0 DÒNG MỚI ĐẠT 1NF/2NF) ==='
SELECT t.table_schema, t.table_name
FROM information_schema.tables t
LEFT JOIN information_schema.table_constraints tc
    ON t.table_schema = tc.table_schema
   AND t.table_name = tc.table_name
   AND tc.constraint_type = 'PRIMARY KEY'
WHERE t.table_schema IN ('person', 'humanresources', 'production', 'purchasing', 'sales')
  AND t.table_type = 'BASE TABLE'
  AND tc.constraint_name IS NULL
ORDER BY t.table_schema, t.table_name;

\echo ''
\echo '=== 3. KIỂM TRA CÁC BẢNG CÓ COMPOSITE PRIMARY KEY (CHỨNG MINH 2NF - KHÔNG PHỤ THUỘC BỘ PHẬN) ==='
SELECT
    tc.table_schema,
    tc.table_name,
    STRING_AGG(kcu.column_name, ', ' ORDER BY kcu.ordinal_position) AS composite_pk_columns
FROM information_schema.table_constraints tc
JOIN information_schema.key_column_usage kcu
    ON tc.constraint_name = kcu.constraint_name
   AND tc.table_schema = kcu.table_schema
WHERE tc.constraint_type = 'PRIMARY KEY'
  AND tc.table_schema IN ('person', 'humanresources', 'production', 'purchasing', 'sales')
GROUP BY tc.table_schema, tc.table_name
HAVING COUNT(*) > 1
ORDER BY tc.table_schema, tc.table_name;

\echo ''
\echo '=== 4. CHUỖI FOREIGN KEY CHỨNG MINH 3NF (TÁCH PHỤ THUỘC BẮC CẦU) ==='
SELECT
    tc.table_schema || '.' || tc.table_name AS child_table,
    kcu.column_name AS fk_column,
    ccu.table_schema || '.' || ccu.table_name AS parent_table,
    ccu.column_name AS parent_pk
FROM information_schema.table_constraints tc
JOIN information_schema.key_column_usage kcu
    ON tc.constraint_name = kcu.constraint_name
   AND tc.table_schema = kcu.table_schema
JOIN information_schema.constraint_column_usage ccu
    ON ccu.constraint_name = tc.constraint_name
   AND ccu.table_schema = tc.table_schema
WHERE tc.constraint_type = 'FOREIGN KEY'
  AND (
      (tc.table_schema = 'production' AND tc.table_name IN ('product', 'productsubcategory'))
      OR (tc.table_schema = 'person' AND tc.table_name IN ('address', 'stateprovince'))
      OR (tc.table_schema = 'sales' AND tc.table_name IN ('salesorderheader', 'salesorderdetail', 'customer'))
  )
ORDER BY child_table, fk_column;

\echo ''
\echo '=== 5. KIỂM TRA KHÔNG CÓ BẢNG ONE BIG TABLE (PHÂN BỐ SỐ CỘT TRUNG BÌNH) ==='
SELECT
    table_schema,
    COUNT(*) AS num_tables,
    ROUND(AVG(col_cnt), 1) AS avg_columns_per_table,
    MAX(col_cnt) AS max_columns
FROM (
    SELECT table_schema, table_name, COUNT(*) AS col_cnt
    FROM information_schema.columns
    WHERE table_schema IN ('person', 'humanresources', 'production', 'purchasing', 'sales')
    GROUP BY table_schema, table_name
) sub
GROUP BY table_schema
ORDER BY table_schema;
