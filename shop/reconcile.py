"""After each load: does the warehouse agree with the source?

The checks compare live source tables with the warehouse, so they assume nothing wrote to the
source between the run's LSN cut and now. That holds here because the DAG runs the simulator
and the pipeline one after the other. A busy production source would compare against counts
taken at the LSN cut instead.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

# name: (source query, warehouse query)
CHECKS: dict[str, tuple[str, str]] = {
    "customers": (
        "SELECT COUNT(*) FROM dbo.customers",
        "SELECT COUNT(*) FROM dw.dim_customer WHERE is_current = 1 AND is_deleted = 0",
    ),
    "products": (
        "SELECT COUNT(*) FROM dbo.products",
        "SELECT COUNT(*) FROM dw.dim_product WHERE is_current = 1 AND is_deleted = 0",
    ),
    "orders": (
        "SELECT COUNT(*) FROM dbo.orders",
        "SELECT COUNT(*) FROM dw.fact_order",
    ),
    "order_lines": (
        "SELECT COUNT(*) FROM dbo.order_items",
        "SELECT COUNT(*) FROM dw.fact_order_line",
    ),
    "revenue": (
        "SELECT ISNULL(SUM(quantity * unit_price), 0) FROM dbo.order_items",
        "SELECT ISNULL(SUM(line_revenue), 0) FROM dw.fact_order_line",
    ),
    "cancelled_orders": (
        "SELECT COUNT(*) FROM dbo.orders WHERE status = 'cancelled'",
        "SELECT COUNT(*) FROM dw.fact_order WHERE status = 'cancelled'",
    ),
}

# Warehouse-only rules: each query must return 0.
INTEGRITY: dict[str, str] = {
    "one_current_customer_row": """
        SELECT COUNT(*) FROM (SELECT customer_id FROM dw.dim_customer
                              GROUP BY customer_id HAVING SUM(CAST(is_current AS INT)) <> 1) x""",
    "one_current_product_row": """
        SELECT COUNT(*) FROM (SELECT product_id FROM dw.dim_product
                              GROUP BY product_id HAVING SUM(CAST(is_current AS INT)) <> 1) x""",
    "customer_versions_ordered": "SELECT COUNT(*) FROM dw.dim_customer WHERE valid_to < valid_from",
    "order_totals_match_lines": """
        SELECT COUNT(*) FROM dw.fact_order o
        WHERE o.order_revenue <> ISNULL((SELECT SUM(l.line_revenue) FROM dw.fact_order_line l
                                         WHERE l.order_id = o.order_id), 0)""",
}


class ReconciliationError(RuntimeError):
    pass


@dataclass(frozen=True)
class CheckResult:
    name: str
    source_value: Decimal
    target_value: Decimal

    @property
    def passed(self) -> bool:
        return self.source_value == self.target_value


def _scalar(conn, sql: str) -> Decimal:
    cur = conn.cursor()
    cur.execute(sql)
    return Decimal(cur.fetchone()[0])


def run_checks(src_conn, dw_conn) -> list[CheckResult]:
    results = [
        CheckResult(name, _scalar(src_conn, source_sql), _scalar(dw_conn, target_sql))
        for name, (source_sql, target_sql) in CHECKS.items()
    ]
    results += [CheckResult(name, Decimal(0), _scalar(dw_conn, sql)) for name, sql in INTEGRITY.items()]
    return results


def save(dw_conn, load_id: int, results: list[CheckResult]) -> None:
    cur = dw_conn.cursor()
    cur.execute("DELETE etl.reconciliation WHERE load_id = %d", (load_id,))
    cur.executemany(
        "INSERT etl.reconciliation (load_id, check_name, source_value, target_value, passed) "
        "VALUES (%d, %s, %s, %s, %d)",
        [(load_id, r.name, r.source_value, r.target_value, int(r.passed)) for r in results],
    )


def summarize_failures(results: list[CheckResult]) -> str:
    return "; ".join(f"{r.name}: source {r.source_value}, warehouse {r.target_value}" for r in results if not r.passed)


def reconcile(src_conn, dw_conn, load_id: int) -> list[CheckResult]:
    results = run_checks(src_conn, dw_conn)
    save(dw_conn, load_id, results)
    if not all(r.passed for r in results):
        raise ReconciliationError(f"Load {load_id} doesn't reconcile: {summarize_failures(results)}")
    return results
