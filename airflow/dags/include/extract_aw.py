"""Incremental Extract & Load of the 16 selected AdventureWorks 3NF tables using dlt.

Owner: Lan (DE #1 - Storage & EL)
Source: aw_source (Host 1 - Hoàng Anh, read-only user `el_reader`)
Target: aw_warehouse_loader (Host 2 - Lan, schema `raw_aw`, user `loader`)

Design highlights:
- Explicit column projection excludes XML (`demographics`, `additionalcontactinfo`),
  binary (`spatiallocation`), and PCI (`creditcardid`, `creditcardapprovalcode`) fields.
- Incremental watermark on `modifieddate` + `write_disposition="merge"` ensures
  subsequent Airflow runs only fetch new/updated records (idempotent upserts).
- Adds `extracted_at` timestamp column for `dbt source freshness`.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Iterator

import dlt
import psycopg2
from psycopg2.extras import RealDictCursor


@dataclass(frozen=True)
class TableSpec:
    schema: str
    table: str
    primary_key: list[str]
    select_exprs: list[str]

    @property
    def resource_name(self) -> str:
        return self.table


# Exact 16 tables approved in Chapter 1 (13 Sales core + 3 Geography detail)
TABLE_SPECS: list[TableSpec] = [
    # --- Group A: 13 Core Sales Tables ---
    TableSpec(
        schema="sales",
        table="salesorderheader",
        primary_key=["salesorderid"],
        select_exprs=[
            "salesorderid",
            "revisionnumber",
            "orderdate",
            "duedate",
            "shipdate",
            "status",
            "onlineorderflag::boolean AS onlineorderflag",
            "purchaseordernumber::text AS purchaseordernumber",
            "accountnumber::text AS accountnumber",
            "customerid",
            "salespersonid",
            "territoryid",
            "billtoaddressid",
            "shiptoaddressid",
            "shipmethodid",
            "currencyrateid",
            "subtotal",
            "taxamt",
            "freight",
            "totaldue",
            "comment",
            "modifieddate",
        ],
    ),
    TableSpec(
        schema="sales",
        table="salesorderdetail",
        primary_key=["salesorderid", "salesorderdetailid"],
        select_exprs=[
            "salesorderid",
            "salesorderdetailid",
            "carriertrackingnumber",
            "orderqty",
            "productid",
            "specialofferid",
            "unitprice",
            "unitpricediscount",
            "modifieddate",
        ],
    ),
    TableSpec(
        schema="sales",
        table="customer",
        primary_key=["customerid"],
        select_exprs=[
            "customerid",
            "personid",
            "storeid",
            "territoryid",
            "modifieddate",
        ],
    ),
    TableSpec(
        schema="sales",
        table="store",
        primary_key=["businessentityid"],
        select_exprs=[
            "businessentityid",
            "name::text AS name",
            "salespersonid",
            "modifieddate",
        ],
    ),
    TableSpec(
        schema="person",
        table="person",
        primary_key=["businessentityid"],
        select_exprs=[
            "businessentityid",
            "persontype::text AS persontype",
            "title",
            "firstname::text AS firstname",
            "middlename::text AS middlename",
            "lastname::text AS lastname",
            "suffix",
            "emailpromotion",
            "modifieddate",
        ],
    ),
    TableSpec(
        schema="sales",
        table="salesperson",
        primary_key=["businessentityid"],
        select_exprs=[
            "businessentityid",
            "territoryid",
            "salesquota",
            "bonus",
            "commissionpct",
            "salesytd",
            "saleslastyear",
            "modifieddate",
        ],
    ),
    TableSpec(
        schema="sales",
        table="salespersonquotahistory",
        primary_key=["businessentityid", "quotadate"],
        select_exprs=[
            "businessentityid",
            "quotadate",
            "salesquota",
            "modifieddate",
        ],
    ),
    TableSpec(
        schema="sales",
        table="salesterritory",
        primary_key=["territoryid"],
        select_exprs=[
            "territoryid",
            "name::text AS name",
            "countryregioncode",
            '"group" AS territory_group',
            "salesytd",
            "saleslastyear",
            "costytd",
            "costlastyear",
            "modifieddate",
        ],
    ),
    TableSpec(
        schema="sales",
        table="specialoffer",
        primary_key=["specialofferid"],
        select_exprs=[
            "specialofferid",
            "description",
            "discountpct",
            "type",
            "category",
            "startdate",
            "enddate",
            "minqty",
            "maxqty",
            "modifieddate",
        ],
    ),
    TableSpec(
        schema="production",
        table="product",
        primary_key=["productid"],
        select_exprs=[
            "productid",
            "name::text AS name",
            "productnumber",
            "makeflag::boolean AS makeflag",
            "finishedgoodsflag::boolean AS finishedgoodsflag",
            "color",
            "safetystocklevel",
            "reorderpoint",
            "standardcost",
            "listprice",
            "size",
            "weight",
            "daystomanufacture",
            "productline::text AS productline",
            "class::text AS class",
            "style::text AS style",
            "productsubcategoryid",
            "productmodelid",
            "sellstartdate",
            "sellenddate",
            "discontinueddate",
            "modifieddate",
        ],
    ),
    TableSpec(
        schema="production",
        table="productsubcategory",
        primary_key=["productsubcategoryid"],
        select_exprs=[
            "productsubcategoryid",
            "productcategoryid",
            "name::text AS name",
            "modifieddate",
        ],
    ),
    TableSpec(
        schema="production",
        table="productcategory",
        primary_key=["productcategoryid"],
        select_exprs=[
            "productcategoryid",
            "name::text AS name",
            "modifieddate",
        ],
    ),
    TableSpec(
        schema="production",
        table="productcosthistory",
        primary_key=["productid", "startdate"],
        select_exprs=[
            "productid",
            "startdate",
            "enddate",
            "standardcost",
            "modifieddate",
        ],
    ),
    # --- Group B: 3 Geography Detail Tables (for Metabase Maps / BQ6) ---
    TableSpec(
        schema="person",
        table="address",
        primary_key=["addressid"],
        select_exprs=[
            "addressid",
            "addressline1",
            "addressline2",
            "city",
            "stateprovinceid",
            "postalcode",
            "modifieddate",
        ],
    ),
    TableSpec(
        schema="person",
        table="stateprovince",
        primary_key=["stateprovinceid"],
        select_exprs=[
            "stateprovinceid",
            "stateprovincecode::text AS stateprovincecode",
            "countryregioncode",
            "isonlystateprovinceflag::boolean AS isonlystateprovinceflag",
            "name::text AS name",
            "territoryid",
            "modifieddate",
        ],
    ),
    TableSpec(
        schema="person",
        table="countryregion",
        primary_key=["countryregioncode"],
        select_exprs=[
            "countryregioncode",
            "name::text AS name",
            "modifieddate",
        ],
    ),
]


def _make_resource(
    spec: TableSpec,
    source_dsn: str,
    row_counts: dict[str, int],
    batch_size: int = 5000,
    full_refresh: bool = False,
):
    """Build a dlt resource for one AdventureWorks table.

    - Default (`full_refresh=False`): incremental watermark on `modifieddate` + `merge` upsert.
    - Reset mode (`full_refresh=True`): full table `replace` to cleanly purge hard-deleted
      rows (e.g. after running `simulator.reset_simulated_data()`).
    """
    cols_sql = ", ".join(spec.select_exprs)

    if full_refresh:
        @dlt.resource(
            name=spec.resource_name,
            write_disposition="replace",
            primary_key=spec.primary_key,
        )
        def _extract_full() -> Iterator[list[dict]]:
            sql = (
                f"SELECT {cols_sql}, NOW() AS extracted_at "
                f"FROM {spec.schema}.{spec.table} "
                f"ORDER BY modifieddate ASC"
            )
            total = 0
            with psycopg2.connect(source_dsn) as conn:
                with conn.cursor(name=f"cur_{spec.table}", cursor_factory=RealDictCursor) as cur:
                    cur.itersize = batch_size
                    cur.execute(sql)
                    while True:
                        batch = cur.fetchmany(batch_size)
                        if not batch:
                            break
                        total += len(batch)
                        yield [dict(row) for row in batch]
            row_counts[spec.table] = total

        return _extract_full

    @dlt.resource(
        name=spec.resource_name,
        write_disposition="merge",
        primary_key=spec.primary_key,
    )
    def _extract_incremental(
        modifieddate: dlt.sources.incremental[datetime] = dlt.sources.incremental(
            "modifieddate",
            initial_value=datetime(1900, 1, 1),
        ),
    ) -> Iterator[list[dict]]:
        last_ts = modifieddate.last_value
        sql = (
            f"SELECT {cols_sql}, NOW() AS extracted_at "
            f"FROM {spec.schema}.{spec.table} "
            f"WHERE modifieddate >= %s "
            f"ORDER BY modifieddate ASC"
        )
        total = 0
        with psycopg2.connect(source_dsn) as conn:
            with conn.cursor(name=f"cur_{spec.table}", cursor_factory=RealDictCursor) as cur:
                cur.itersize = batch_size
                cur.execute(sql, (last_ts,))
                while True:
                    batch = cur.fetchmany(batch_size)
                    if not batch:
                        break
                    total += len(batch)
                    yield [dict(row) for row in batch]
        row_counts[spec.table] = total

    return _extract_incremental


def run_adventureworks_el(
    source_dsn: str,
    warehouse_dsn: str,
    full_refresh: bool = False,
) -> dict[str, int]:
    """Extract all 16 AdventureWorks tables into `raw_aw` via dlt.

    Args:
        source_dsn: PostgreSQL DSN for source OLTP (`el_reader`).
        warehouse_dsn: PostgreSQL DSN for target DWH (`loader`).
        full_refresh: If True, replaces all 16 raw tables cleanly (removes hard-deleted rows).

    Returns a mapping `{table_name: rows_extracted}` for audit logging and alerts.
    """
    row_counts: dict[str, int] = {}
    resources = [
        _make_resource(spec, source_dsn, row_counts, full_refresh=full_refresh)
        for spec in TABLE_SPECS
    ]

    pipeline = dlt.pipeline(
        pipeline_name="aw_postgres_to_raw",
        destination=dlt.destinations.postgres(credentials=warehouse_dsn),
        dataset_name="raw_aw",
    )

    load_info = pipeline.run(resources)
    load_info.raise_on_failed_jobs()
    return row_counts
