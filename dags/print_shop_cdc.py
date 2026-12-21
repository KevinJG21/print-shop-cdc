"""Hourly CDC load from the print shop's order database into the warehouse.

    simulate_shop_day -> begin_load -> extract (one task per table, in parallel) -> load_warehouse -> reconcile

The tasks are thin: each one calls a function in shop.pipeline, which is the same code the
CLI runs. Connections come from Airflow (shop_source, shop_dw), so no password lives in the DAG.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import BaseHook, Param, dag, task

from shop import pipeline
from shop.cdc import TABLES
from shop.db import DbSettings, connect


def db_settings(conn_id: str) -> DbSettings:
    conn = BaseHook.get_connection(conn_id)
    return DbSettings(
        host=conn.host,
        port=conn.port or 1433,
        user=conn.login,
        password=conn.password,
        database=conn.schema,
    )


@dag(
    dag_id="print_shop_cdc",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,           # runs share the staging tables, so never two at once
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    params={
        "simulate_days": Param(1, type="integer", minimum=0,
                               description="Shop days to simulate before loading. 0 runs the pipeline alone."),
        "full_reload": Param(False, type="boolean",
                             description="Snapshot every table instead of reading CDC changes."),
    },
    tags=["cdc", "sql-server"],
)
def print_shop_cdc():

    @task
    def simulate_shop_day(params: dict | None = None) -> int:
        """Demo only: stands in for the shop's real order traffic."""
        from shop.simulate import ShopSimulator

        days = params["simulate_days"]
        if not days:
            return 0
        with connect(db_settings("shop_source")) as conn:
            stats = ShopSimulator(conn).run(days)
        return sum(day.new_orders for day in stats)

    @task
    def begin_load(params: dict | None = None) -> dict:
        return pipeline.begin(db_settings("shop_source"), db_settings("shop_dw"), full=params["full_reload"])

    @task(max_active_tis_per_dagrun=4)
    def extract(table: str, plan: dict) -> int:
        return pipeline.extract(db_settings("shop_source"), db_settings("shop_dw"), plan, table)

    @task(retries=0)   # the procedure is all-or-nothing; a failure needs a look, not a blind retry
    def load_warehouse(plan: dict, staged: list[int]) -> dict:
        result = pipeline.load(db_settings("shop_dw"), plan)
        # keep the XCom small and JSON friendly
        return {key: (value.isoformat() if isinstance(value, datetime) else value)
                for key, value in result.items() if not isinstance(value, bytes)}

    @task(retries=0)   # a mismatch won't fix itself on retry
    def reconcile(plan: dict, loaded: dict) -> int:
        results = pipeline.check(db_settings("shop_source"), db_settings("shop_dw"), plan)
        return len(results)

    plan = begin_load()
    simulate_shop_day() >> plan
    staged = extract.partial(plan=plan).expand(table=list(TABLES))
    loaded = load_warehouse(plan, staged)
    reconcile(plan, loaded)


print_shop_cdc()
