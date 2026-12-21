"""One pipeline run, as plain functions. The CLI calls run(); the Airflow DAG calls the steps one task at a time."""

from __future__ import annotations

import logging

from . import cdc, reconcile, warehouse
from .db import DbSettings, connect

log = logging.getLogger(__name__)


def begin(source: DbSettings, dw: DbSettings, full: bool = False) -> dict:
    """Wait for CDC to catch up, cut the LSN window, and open a load_log row."""
    with connect(source, autocommit=True) as src, connect(dw, autocommit=True) as tgt:
        cdc.wait_for_capture(src)
        window = cdc.plan_window(src, warehouse.get_watermark(tgt), full=full)
        load_id = warehouse.start_load(tgt, window)
    log.info("load %s: %s from %s to %s", load_id, window.mode, cdc.lsn_to_hex(window.from_lsn),
             cdc.lsn_to_hex(window.to_lsn))
    # plain strings so Airflow can pass it between tasks as XCom
    return {
        "load_id": load_id,
        "mode": window.mode,
        "from_lsn": cdc.lsn_to_hex(window.from_lsn),
        "to_lsn": cdc.lsn_to_hex(window.to_lsn),
    }


def extract(source: DbSettings, dw: DbSettings, plan: dict, table: str) -> int:
    window = cdc.Window(plan["mode"], cdc.hex_to_lsn(plan["from_lsn"]), cdc.hex_to_lsn(plan["to_lsn"]))
    with connect(source, autocommit=True) as src, connect(dw, autocommit=True) as tgt:
        rows = cdc.read_changes(src, table, window)
        staged = warehouse.stage(tgt, table, rows)
    log.info("load %s: staged %s rows for %s", plan["load_id"], staged, table)
    return staged


def load(dw: DbSettings, plan: dict) -> dict:
    with connect(dw, autocommit=True) as tgt:
        result = warehouse.run_load(tgt, plan["load_id"])
    log.info(
        "load %s: %s customer versions, %s product versions, %s orders, %s lines upserted, %s lines deleted",
        result["load_id"], result["customer_versions"], result["product_versions"],
        result["orders_upserted"], result["lines_upserted"], result["lines_deleted"],
    )
    return result


def check(source: DbSettings, dw: DbSettings, plan: dict) -> list[reconcile.CheckResult]:
    with connect(source, autocommit=True) as src, connect(dw, autocommit=True) as tgt:
        results = reconcile.reconcile(src, tgt, plan["load_id"])
    log.info("load %s: all %s reconciliation checks passed", plan["load_id"], len(results))
    return results


def run(source: DbSettings, dw: DbSettings, full: bool = False) -> dict:
    plan = begin(source, dw, full=full)
    for table in cdc.TABLES:
        extract(source, dw, plan, table)
    result = load(dw, plan)
    check(source, dw, plan)
    return result
