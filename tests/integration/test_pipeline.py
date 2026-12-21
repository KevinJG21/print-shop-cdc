"""End-to-end tests against a real SQL Server with SQL Agent running (docker compose up -d sqlserver).

They use their own databases (printshop_it, shop_dw_it), seed a short history, take the snapshot
load once, and then each test makes a specific change in the source and checks what the
warehouse did with it. Every pipeline.run() also runs the reconciliation checks, so a load
that loses or duplicates rows fails the test even when the test isn't looking for it.
"""

from __future__ import annotations

import os
from datetime import datetime
from decimal import Decimal

import pymssql
import pytest
from dotenv import load_dotenv

from shop import pipeline, warehouse
from shop.cdc import CdcGapError
from shop.db import SQL_DIR, DbSettings, connect, create_database, drop_database, run_script
from shop.simulate import ShopSimulator

pytestmark = pytest.mark.integration

load_dotenv()


def _settings(database: str) -> DbSettings:
    return DbSettings(
        host=os.getenv("SQL_HOST", "localhost"),
        port=int(os.getenv("SQL_PORT", "1433")),
        user=os.getenv("SQL_USER", "sa"),
        password=os.getenv("SQL_PASSWORD", ""),
        database=database,
    )


SOURCE = _settings("printshop_it")
DW = _settings("shop_dw_it")


@pytest.fixture(scope="module", autouse=True)
def databases():
    if not SOURCE.password:
        pytest.skip("SQL_PASSWORD not set")
    try:
        with connect(SOURCE.on("master")):
            pass
    except pymssql.Error as exc:
        pytest.skip(f"SQL Server not reachable: {exc}")

    for settings, folder in ((SOURCE, "source"), (DW, "warehouse")):
        drop_database(settings)
        create_database(settings)
        for script in sorted((SQL_DIR / folder).glob("*.sql")):
            run_script(settings, script)

    with connect(SOURCE) as conn:
        ShopSimulator(conn, seed=11).run(45)
    pipeline.run(SOURCE, DW)
    yield


def src(sql: str, params=None):
    with connect(SOURCE, autocommit=True) as conn:
        cur = conn.cursor()
        cur.execute(sql, params)
        return cur.fetchall() if cur.description else None


def dw(sql: str, params=None):
    with connect(DW, autocommit=True) as conn:
        cur = conn.cursor()
        cur.execute(sql, params)
        return cur.fetchall() if cur.description else None


def new_order(customer_id: int, product_id: int, quantity: int, at: datetime) -> int:
    price = src("SELECT list_price FROM dbo.products WHERE product_id = %d", (product_id,))[0][0]
    order_id = src(
        "INSERT dbo.orders (customer_id, channel, status, shipping_fee, ordered_at, updated_at) "
        "OUTPUT inserted.order_id VALUES (%d, 'Etsy', 'placed', 0, %s, %s)",
        (customer_id, at, at),
    )[0][0]
    src(
        "INSERT dbo.order_items (order_id, product_id, quantity, unit_price, updated_at) VALUES (%d, %d, %d, %s, %s)",
        (order_id, product_id, quantity, price, at),
    )
    return order_id


def test_first_load_is_a_snapshot_that_reconciles():
    load = dw("SELECT TOP (1) mode, status FROM etl.load_log ORDER BY load_id")[0]
    assert load == ("snapshot", "succeeded")
    assert dw("SELECT COUNT(*) FROM etl.reconciliation WHERE load_id = 1 AND passed = 0")[0][0] == 0


def test_customer_move_adds_a_version_and_old_orders_keep_the_old_one():
    customer_id, old_order = src("SELECT TOP (1) customer_id, order_id FROM dbo.orders ORDER BY order_id")[0]
    moved_at = datetime(2025, 3, 1, 12, 0, 0)
    src("UPDATE dbo.customers SET city = 'Hazlet', state = 'NJ', updated_at = %s WHERE customer_id = %d",
        (moved_at, customer_id))
    order_after_move = new_order(customer_id, 1, 1, datetime(2025, 3, 2, 10, 0, 0))

    pipeline.run(SOURCE, DW)

    versions = dw("SELECT customer_key, city, valid_from, valid_to, is_current FROM dw.dim_customer "
                  "WHERE customer_id = %d ORDER BY valid_from", (customer_id,))
    assert len(versions) == 2
    (old_key, _, _, old_to, old_current), (new_key, new_city, new_from, _, new_current) = versions
    assert (old_current, new_current) == (False, True)
    assert new_city == "Hazlet" and old_to == new_from == moved_at

    keys = dict(dw("SELECT order_id, customer_key FROM dw.fact_order WHERE order_id IN (%d, %d)",
                   (old_order, order_after_move)))
    assert keys == {old_order: old_key, order_after_move: new_key}


def test_email_change_is_type_1():
    customer_id = src("SELECT TOP (1) customer_id FROM dbo.customers ORDER BY customer_id DESC")[0][0]
    before = dw("SELECT COUNT(*) FROM dw.dim_customer WHERE customer_id = %d", (customer_id,))[0][0]
    src("UPDATE dbo.customers SET email = 'new.address@example.com', updated_at = '2025-03-03' "
        "WHERE customer_id = %d", (customer_id,))

    pipeline.run(SOURCE, DW)

    rows = dw("SELECT email FROM dw.dim_customer WHERE customer_id = %d", (customer_id,))
    assert len(rows) == before
    assert {email for (email,) in rows} == {"new.address@example.com"}


def test_price_change_versions_the_product_and_lines_use_the_price_at_order_time():
    product_id, old_price = src("SELECT TOP (1) product_id, list_price FROM dbo.products ORDER BY product_id")[0]
    customer_id = src("SELECT TOP (1) customer_id FROM dbo.customers ORDER BY customer_id")[0][0]
    before_change = new_order(customer_id, product_id, 2, datetime(2025, 3, 4, 9, 0, 0))
    src("UPDATE dbo.products SET list_price = list_price + 5, updated_at = '2025-03-04 12:00:00' "
        "WHERE product_id = %d", (product_id,))
    after_change = new_order(customer_id, product_id, 1, datetime(2025, 3, 5, 9, 0, 0))

    pipeline.run(SOURCE, DW)

    assert dw("SELECT COUNT(*) FROM dw.dim_product WHERE product_id = %d", (product_id,))[0][0] == 2
    prices = dict(dw("SELECT order_id, list_price FROM dw.fact_order_line WHERE order_id IN (%d, %d)",
                     (before_change, after_change)))
    assert prices == {before_change: old_price, after_change: old_price + 5}


def test_order_lifecycle_fills_milestones():
    customer_id = src("SELECT TOP (1) customer_id FROM dbo.customers ORDER BY customer_id")[0][0]
    order_id = new_order(customer_id, 2, 1, datetime(2025, 3, 6, 9, 0, 0))
    pipeline.run(SOURCE, DW)
    assert dw("SELECT status, shipped_date_key FROM dw.fact_order WHERE order_id = %d", (order_id,))[0] == \
        ("placed", None)

    src("UPDATE dbo.orders SET status = 'printing', print_started_at = '2025-03-07 10:00', "
        "updated_at = '2025-03-07 10:00' WHERE order_id = %d", (order_id,))
    src("UPDATE dbo.orders SET status = 'shipped', shipped_at = '2025-03-09 15:00', "
        "updated_at = '2025-03-09 15:00' WHERE order_id = %d", (order_id,))
    pipeline.run(SOURCE, DW)

    row = dw("SELECT status, print_start_date_key, shipped_date_key, days_to_ship FROM dw.fact_order "
             "WHERE order_id = %d", (order_id,))[0]
    assert row == ("shipped", 20250307, 20250309, 3)


def test_deleted_line_leaves_the_fact_and_order_totals_follow():
    customer_id = src("SELECT TOP (1) customer_id FROM dbo.customers ORDER BY customer_id")[0][0]
    order_id = new_order(customer_id, 3, 1, datetime(2025, 3, 10, 9, 0, 0))
    src("INSERT dbo.order_items (order_id, product_id, quantity, unit_price, updated_at) "
        "VALUES (%d, 4, 1, 10.00, '2025-03-10 09:00')", (order_id,))
    pipeline.run(SOURCE, DW)
    assert dw("SELECT units FROM dw.fact_order WHERE order_id = %d", (order_id,))[0][0] == 2

    removed = src("DELETE dbo.order_items OUTPUT deleted.order_item_id "
                  "WHERE order_id = %d AND product_id = 4", (order_id,))[0][0]
    pipeline.run(SOURCE, DW)

    assert dw("SELECT COUNT(*) FROM dw.fact_order_line WHERE order_item_id = %d", (removed,))[0][0] == 0
    units, revenue = dw("SELECT units, order_revenue FROM dw.fact_order WHERE order_id = %d", (order_id,))[0]
    line_revenue = dw("SELECT SUM(line_revenue) FROM dw.fact_order_line WHERE order_id = %d", (order_id,))[0][0]
    assert units == 1 and revenue == line_revenue


def test_deleted_customer_is_flagged_not_removed():
    customer_id = src(
        "INSERT dbo.customers (first_name, last_name, email, city, state, created_at, updated_at) "
        "OUTPUT inserted.customer_id VALUES ('Test', 'Delete', 'test.delete@example.com', 'Edison', 'NJ', "
        "'2025-03-11', '2025-03-11')"
    )[0][0]
    pipeline.run(SOURCE, DW)
    src("DELETE dbo.customers WHERE customer_id = %d", (customer_id,))
    pipeline.run(SOURCE, DW)

    assert dw("SELECT is_current, is_deleted FROM dw.dim_customer WHERE customer_id = %d", (customer_id,)) == \
        [(True, True)]


def test_run_with_no_changes_changes_nothing():
    before = dw("SELECT (SELECT COUNT(*) FROM dw.dim_customer), (SELECT COUNT(*) FROM dw.dim_product), "
                "(SELECT COUNT(*) FROM dw.fact_order_line)")[0]
    result = pipeline.run(SOURCE, DW)
    after = dw("SELECT (SELECT COUNT(*) FROM dw.dim_customer), (SELECT COUNT(*) FROM dw.dim_product), "
               "(SELECT COUNT(*) FROM dw.fact_order_line)")[0]
    assert before == after
    assert result["rows_staged"] == 0


def test_failed_load_rolls_back_data_and_watermark():
    with connect(SOURCE) as conn:
        ShopSimulator(conn, seed=11).run(2)
    watermark_before = dw("SELECT last_lsn FROM etl.watermark")[0][0]
    customers_before = dw("SELECT COUNT(*) FROM dw.dim_customer")[0][0]

    plan = pipeline.begin(SOURCE, DW)
    for table in ("customers", "products", "orders", "order_items"):
        pipeline.extract(SOURCE, DW, plan, table)
    # a row that breaks a NOT NULL rule in dim_customer, halfway through the load
    dw("INSERT stg.customers (cdc_op, customer_id, first_name, last_name, email, city, state, created_at, updated_at) "
       "VALUES ('I', 999999, 'Bad', 'Row', NULL, 'Nowhere', 'ZZ', '2025-01-01', '2025-01-01')")
    with pytest.raises(pymssql.Error):
        pipeline.load(DW, plan)

    assert dw("SELECT last_lsn FROM etl.watermark")[0][0] == watermark_before
    assert dw("SELECT COUNT(*) FROM dw.dim_customer")[0][0] == customers_before
    with connect(DW, autocommit=True) as conn:
        assert warehouse.get_load(conn, plan["load_id"])["status"] == "failed"

    # the next run picks up the same changes and everything reconciles
    pipeline.run(SOURCE, DW)


def test_full_reload_keeps_history_and_catches_deletes():
    versions_before = dw("SELECT COUNT(*) FROM dw.dim_customer")[0][0]
    customer_id = src(
        "INSERT dbo.customers (first_name, last_name, email, city, state, created_at, updated_at) "
        "OUTPUT inserted.customer_id VALUES ('Gone', 'Quietly', 'gone.quietly@example.com', 'Newark', 'NJ', "
        "'2025-03-12', '2025-03-12')"
    )[0][0]
    pipeline.run(SOURCE, DW)
    src("DELETE dbo.customers WHERE customer_id = %d", (customer_id,))

    result = pipeline.run(SOURCE, DW, full=True)

    assert result["mode"] == "snapshot"
    assert dw("SELECT COUNT(*) FROM dw.dim_customer")[0][0] == versions_before + 1
    assert dw("SELECT is_deleted FROM dw.dim_customer WHERE customer_id = %d", (customer_id,))[0][0] is True
    # the SCD2 history from the earlier test survived the reload
    assert dw("SELECT COUNT(*) FROM dw.dim_customer WHERE city = 'Hazlet' AND is_current = 1")[0][0] >= 1


def test_purged_changes_are_detected():
    real = dw("SELECT last_lsn FROM etl.watermark")[0][0]
    dw("UPDATE etl.watermark SET last_lsn = 0x00000000000000000001")
    try:
        with pytest.raises(CdcGapError):
            pipeline.begin(SOURCE, DW)
    finally:
        dw("UPDATE etl.watermark SET last_lsn = %s", (real,))
        dw("UPDATE etl.load_log SET status = 'abandoned' WHERE status = 'running'")


def test_amounts_survive_the_trip_exactly():
    source_total = src("SELECT SUM(quantity * unit_price) FROM dbo.order_items")[0][0]
    warehouse_total = dw("SELECT SUM(line_revenue) FROM dw.fact_order_line")[0][0]
    assert isinstance(warehouse_total, Decimal) and source_total == warehouse_total
