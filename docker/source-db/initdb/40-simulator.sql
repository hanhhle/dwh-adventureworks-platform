-- =============================================================================
-- AdventureWorks Sales Activity Simulator (INS3073 Project Helper)
--
-- Mirrors the lab's `simulator` schema pattern from Pagila's 40-simulator.sql.
-- Historical AdventureWorks orders end on 2025-06-29 (max modifieddate 2025-07-06).
-- Each call to `simulator.simulate_day()` generates one new business day of
-- valid 3NF transactions (Online + Reseller orders) and updates `modifieddate`
-- so Airflow / dlt incremental loads pick up ONLY the newly generated rows.
--
-- Usage:
--   SELECT * FROM simulator.simulate_day();           -- next simulated day
--   SELECT * FROM simulator.simulate_days(3);         -- 3 consecutive days
--   SELECT * FROM simulator.reset_simulated_data();   -- wipe simulated rows (for demo rehearsal)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS simulator;
COMMENT ON SCHEMA simulator IS 'Generates new 3NF sales activity after historical AdventureWorks data so Airflow incremental runs stay live.';

-- Sync serial sequences after bulk CSV import so new inserts never collide with existing PKs.
SELECT setval(
    pg_get_serial_sequence('sales.salesorderheader', 'salesorderid'),
    COALESCE((SELECT MAX(salesorderid) FROM sales.salesorderheader), 1),
    true
);
SELECT setval(
    pg_get_serial_sequence('sales.salesorderdetail', 'salesorderdetailid'),
    COALESCE((SELECT MAX(salesorderdetailid) FROM sales.salesorderdetail), 1),
    true
);

CREATE OR REPLACE FUNCTION simulator.simulate_day(p_day date DEFAULT NULL)
RETURNS TABLE (
    business_day    date,
    new_orders      integer,
    online_orders   integer,
    reseller_orders integer,
    new_order_lines integer,
    total_revenue   numeric(14,2),
    price_updates   integer
)
LANGUAGE plpgsql
AS $$
DECLARE
    v_day             date;
    v_ts              timestamp;
    v_order_count     integer;
    v_online_count    integer := 0;
    v_reseller_count  integer := 0;
    v_line_count      integer := 0;
    v_total_revenue   numeric(14,2) := 0;
    v_price_updates   integer := 0;

    i                 integer;
    j                 integer;
    v_is_online       boolean;
    v_customer_id     integer;
    v_territory_id    integer;
    v_salesperson_id  integer;
    v_bill_addr_id    integer;
    v_ship_addr_id    integer;
    v_ship_method_id  integer;
    v_creditcard_id   integer;
    v_currencyrate_id integer;
    v_order_id        integer;
    v_num_lines       integer;
    v_product_id      integer;
    v_offer_id        integer;
    v_unit_price      numeric;
    v_discount_pct    numeric;
    v_qty             smallint;
    v_subtotal        numeric;
    v_taxamt          numeric;
    v_freight         numeric;
    v_totaldue        numeric;
BEGIN
    -- Keep sequences ahead of current max IDs (safe if rows were added manually).
    PERFORM setval(
        pg_get_serial_sequence('sales.salesorderheader', 'salesorderid'),
        COALESCE((SELECT MAX(salesorderid) FROM sales.salesorderheader), 1),
        true
    );
    PERFORM setval(
        pg_get_serial_sequence('sales.salesorderdetail', 'salesorderdetailid'),
        COALESCE((SELECT MAX(salesorderdetailid) FROM sales.salesorderdetail), 1),
        true
    );

    -- Pick the next simulated business day strictly after all existing order/modified dates.
    IF p_day IS NULL THEN
        SELECT GREATEST(
            COALESCE(MAX(orderdate)::date, DATE '2025-06-29'),
            COALESCE(MAX(modifieddate)::date, DATE '2025-07-06')
        ) + 1
        INTO v_day
        FROM sales.salesorderheader;
    ELSE
        v_day := p_day;
    END IF;

    v_ts := v_day::timestamp + INTERVAL '14 hours';
    -- Generate 15 to 25 new orders per simulated day.
    v_order_count := 15 + floor(random() * 11)::integer;

    FOR i IN 1..v_order_count LOOP
        -- ~80% Online (B2C), ~20% Reseller (B2B) matching AdventureWorks distribution.
        v_is_online := (random() < 0.80);

        IF v_is_online THEN
            SELECT c.customerid, c.territoryid
            INTO v_customer_id, v_territory_id
            FROM sales.customer c
            WHERE c.personid IS NOT NULL AND c.storeid IS NULL
            ORDER BY random()
            LIMIT 1;

            v_salesperson_id := NULL;
            v_online_count := v_online_count + 1;
        ELSE
            SELECT c.customerid, c.territoryid
            INTO v_customer_id, v_territory_id
            FROM sales.customer c
            WHERE c.storeid IS NOT NULL
            ORDER BY random()
            LIMIT 1;

            SELECT sp.businessentityid
            INTO v_salesperson_id
            FROM sales.salesperson sp
            WHERE sp.territoryid = v_territory_id OR sp.territoryid IS NOT NULL
            ORDER BY (sp.territoryid = v_territory_id) DESC, random()
            LIMIT 1;

            v_reseller_count := v_reseller_count + 1;
        END IF;

        -- Reuse the customer's existing address if present; otherwise pick a valid address.
        SELECT h.billtoaddressid, h.shiptoaddressid
        INTO v_bill_addr_id, v_ship_addr_id
        FROM sales.salesorderheader h
        WHERE h.customerid = v_customer_id
        ORDER BY h.orderdate DESC
        LIMIT 1;

        IF v_bill_addr_id IS NULL THEN
            SELECT a.addressid INTO v_bill_addr_id
            FROM person.address a
            ORDER BY random()
            LIMIT 1;
            v_ship_addr_id := v_bill_addr_id;
        END IF;

        SELECT sm.shipmethodid INTO v_ship_method_id
        FROM purchasing.shipmethod sm
        ORDER BY random()
        LIMIT 1;

        -- Optional credit card for online orders.
        IF v_is_online THEN
            SELECT cc.creditcardid INTO v_creditcard_id
            FROM sales.creditcard cc
            ORDER BY random()
            LIMIT 1;
        ELSE
            v_creditcard_id := NULL;
        END IF;

        -- Optional currency rate for non-US territories (territories 6..10).
        IF COALESCE(v_territory_id, 1) >= 6 THEN
            SELECT cr.currencyrateid INTO v_currencyrate_id
            FROM sales.currencyrate cr
            ORDER BY cr.currencyratedate DESC, random()
            LIMIT 1;
        ELSE
            v_currencyrate_id := NULL;
        END IF;

        -- Insert order header with placeholder totals, updated immediately after lines.
        INSERT INTO sales.salesorderheader (
            revisionnumber, orderdate, duedate, shipdate, status,
            onlineorderflag, customerid, salespersonid, territoryid,
            billtoaddressid, shiptoaddressid, shipmethodid,
            creditcardid, currencyrateid,
            subtotal, taxamt, freight, totaldue, comment, modifieddate
        )
        VALUES (
            8,
            v_ts,
            v_ts + INTERVAL '12 days',
            v_ts + INTERVAL '7 days',
            5,
            v_is_online,
            v_customer_id,
            v_salesperson_id,
            v_territory_id,
            v_bill_addr_id,
            v_ship_addr_id,
            v_ship_method_id,
            v_creditcard_id,
            v_currencyrate_id,
            0, 0, 0, 0,
            'SIMULATED',
            v_ts
        )
        RETURNING salesorderid INTO v_order_id;

        -- Insert 1-3 line items (Online) or 2-5 line items (Reseller).
        v_num_lines := CASE WHEN v_is_online THEN 1 + floor(random() * 3)::integer
                            ELSE 2 + floor(random() * 4)::integer END;
        v_subtotal := 0;

        FOR j IN 1..v_num_lines LOOP
            SELECT sop.productid, sop.specialofferid, p.listprice, COALESCE(so.discountpct, 0)
            INTO v_product_id, v_offer_id, v_unit_price, v_discount_pct
            FROM sales.specialofferproduct sop
            JOIN production.product p ON p.productid = sop.productid
            JOIN sales.specialoffer so ON so.specialofferid = sop.specialofferid
            WHERE p.listprice > 0
              AND p.finishedgoodsflag = true
            ORDER BY random()
            LIMIT 1;

            v_qty := CASE WHEN v_is_online THEN (1 + floor(random() * 2))::smallint
                          ELSE (2 + floor(random() * 9))::smallint END;

            INSERT INTO sales.salesorderdetail (
                salesorderid, carriertrackingnumber, orderqty,
                productid, specialofferid, unitprice, unitpricediscount, modifieddate
            )
            VALUES (
                v_order_id,
                'SIM-' || v_order_id || '-' || j,
                v_qty,
                v_product_id,
                v_offer_id,
                v_unit_price,
                v_discount_pct,
                v_ts
            );

            v_subtotal := v_subtotal + ROUND((v_qty * v_unit_price * (1 - v_discount_pct))::numeric, 2);
            v_line_count := v_line_count + 1;
        END LOOP;

        v_taxamt   := ROUND((v_subtotal * 0.08)::numeric, 2);
        v_freight  := ROUND((v_subtotal * 0.025)::numeric, 2);
        v_totaldue := v_subtotal + v_taxamt + v_freight;

        UPDATE sales.salesorderheader
        SET subtotal     = v_subtotal,
            taxamt       = v_taxamt,
            freight      = v_freight,
            totaldue     = v_totaldue,
            modifieddate = v_ts
        WHERE salesorderid = v_order_id;

        v_total_revenue := v_total_revenue + v_totaldue;
    END LOOP;

    -- Optional small price change (~1 product/day) to demonstrate SCD Type 2 later if desired.
    IF random() < 0.5 THEN
        UPDATE production.product
        SET listprice    = ROUND((listprice * (0.98 + random() * 0.05))::numeric, 2),
            modifieddate = v_ts
        WHERE productid = (
            SELECT productid
            FROM production.product
            WHERE listprice > 50 AND finishedgoodsflag = true
            ORDER BY random()
            LIMIT 1
        );
        GET DIAGNOSTICS v_price_updates = ROW_COUNT;
    END IF;

    RETURN QUERY
    SELECT v_day, v_order_count, v_online_count, v_reseller_count,
           v_line_count, v_total_revenue, v_price_updates;
END;
$$;

CREATE OR REPLACE FUNCTION simulator.simulate_days(p_days integer DEFAULT 1)
RETURNS TABLE (
    business_day    date,
    new_orders      integer,
    online_orders   integer,
    reseller_orders integer,
    new_order_lines integer,
    total_revenue   numeric(14,2),
    price_updates   integer
)
LANGUAGE plpgsql
AS $$
DECLARE
    d integer;
BEGIN
    FOR d IN 1..GREATEST(p_days, 1) LOOP
        RETURN QUERY SELECT * FROM simulator.simulate_day();
    END LOOP;
END;
$$;

CREATE OR REPLACE FUNCTION simulator.reset_simulated_data()
RETURNS integer
LANGUAGE plpgsql
AS $$
DECLARE
    v_deleted integer;
BEGIN
    DELETE FROM sales.salesorderheader WHERE comment = 'SIMULATED';
    GET DIAGNOSTICS v_deleted = ROW_COUNT;

    PERFORM setval(
        pg_get_serial_sequence('sales.salesorderheader', 'salesorderid'),
        COALESCE((SELECT MAX(salesorderid) FROM sales.salesorderheader), 1),
        true
    );
    PERFORM setval(
        pg_get_serial_sequence('sales.salesorderdetail', 'salesorderdetailid'),
        COALESCE((SELECT MAX(salesorderdetailid) FROM sales.salesorderdetail), 1),
        true
    );

    RETURN v_deleted;
END;
$$;
