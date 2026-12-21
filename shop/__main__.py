"""Command line entry point.

    python -m shop init                 create both databases, turn on CDC, build the warehouse
    python -m shop seed --days 540      generate order history (before the first pipeline run)
    python -m shop simulate --days 3    generate more shop days
    python -m shop run [--full]         one pipeline run (snapshot the first time, CDC after that)
    python -m shop status               watermark, recent loads and row counts
"""

from __future__ import annotations

import argparse
import logging
import time
from datetime import date

from dotenv import load_dotenv

from . import pipeline
from .db import SQL_DIR, connect, create_database, run_script, source_settings, warehouse_settings
from .simulate import ShopSimulator


def cmd_init(_args) -> None:
    source, dw = source_settings(), warehouse_settings()
    for settings, folder in ((source, "source"), (dw, "warehouse")):
        create_database(settings)
        for script in sorted((SQL_DIR / folder).glob("*.sql")):
            print(f"{settings.database}: {script.name}")
            run_script(settings, script)


def cmd_simulate(args) -> None:
    start = time.monotonic()
    with connect(source_settings()) as conn:
        days = ShopSimulator(conn, seed=args.seed).run(args.days, start=args.start)
    orders = sum(d.new_orders for d in days)
    print(f"simulated {len(days)} days ({days[0].day} to {days[-1].day}): {orders} orders, "
          f"{sum(d.status_changes for d in days)} status changes, {sum(d.price_changes for d in days)} price changes, "
          f"{sum(d.customers_moved for d in days)} moves, {sum(d.items_removed for d in days)} items removed, "
          f"{sum(d.accounts_deleted for d in days)} accounts deleted in {time.monotonic() - start:.1f}s")


def cmd_run(args) -> None:
    start = time.monotonic()
    result = pipeline.run(source_settings(), warehouse_settings(), full=args.full)
    print(f"load {result['load_id']} ({result['mode']}) {result['status']} in {time.monotonic() - start:.1f}s: "
          f"{result['rows_staged']} rows staged, {result['customer_versions']} customer versions, "
          f"{result['product_versions']} product versions, {result['orders_upserted']} orders, "
          f"{result['lines_upserted']} lines upserted, {result['lines_deleted']} lines deleted")


def cmd_status(_args) -> None:
    with connect(warehouse_settings()) as conn:
        cur = conn.cursor()
        cur.execute("SELECT source_name, CONVERT(VARCHAR(22), last_lsn, 1), updated_at FROM etl.watermark")
        for row in cur.fetchall():
            print("watermark:", *row)
        cur.execute(
            "SELECT TOP (5) load_id, mode, status, rows_staged, customer_versions, product_versions, "
            "orders_upserted, lines_upserted, lines_deleted, started_at FROM etl.load_log ORDER BY load_id DESC"
        )
        print("recent loads (id, mode, status, staged, cust versions, prod versions, orders, lines, deleted, started):")
        for row in cur.fetchall():
            print("  ", *row)
        for table in ("dw.dim_customer", "dw.dim_product", "dw.fact_order", "dw.fact_order_line"):
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            print(f"{table}: {cur.fetchone()[0]:,} rows")


def main() -> None:
    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    parser = argparse.ArgumentParser(prog="python -m shop")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init").set_defaults(func=cmd_init)
    for name in ("seed", "simulate"):
        p = sub.add_parser(name)
        p.add_argument("--days", type=int, default=540 if name == "seed" else 1)
        p.add_argument("--start", type=date.fromisoformat, default=date(2025, 1, 1),
                       help="first day, if the shop has no history yet")
        p.add_argument("--seed", type=int, default=7, help="random seed")
        p.set_defaults(func=cmd_simulate)
    p = sub.add_parser("run")
    p.add_argument("--full", action="store_true", help="snapshot every table again instead of reading changes")
    p.set_defaults(func=cmd_run)
    sub.add_parser("status").set_defaults(func=cmd_status)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
