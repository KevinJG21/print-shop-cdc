"""Warehouse side of a run: the load log, staging, and calling the load procedure.

Connections here are autocommit: etl.usp_run_load opens and commits its own transaction,
and an outer one from the driver would only get in the way of its error handling.
"""

from __future__ import annotations

from .cdc import TABLES, Window

SOURCE_NAME = "printshop"


def get_watermark(dw_conn) -> bytes | None:
    cur = dw_conn.cursor()
    cur.execute("SELECT last_lsn FROM etl.watermark WHERE source_name = %s", (SOURCE_NAME,))
    row = cur.fetchone()
    return row[0] if row else None


def start_load(dw_conn, window: Window) -> int:
    """Open a load_log row for this run and return its id.

    Any load still marked 'running' is from a run that died halfway; its transaction never
    committed, so it is marked abandoned and its LSN range gets picked up by this run.
    """
    cur = dw_conn.cursor()
    cur.execute("UPDATE etl.load_log SET status = 'abandoned', finished_at = SYSUTCDATETIME() WHERE status = 'running'")
    cur.execute(
        "INSERT etl.load_log (mode, from_lsn, to_lsn) OUTPUT inserted.load_id VALUES (%s, %s, %s)",
        (window.mode, window.from_lsn, window.to_lsn),
    )
    return cur.fetchone()[0]


def get_load(dw_conn, load_id: int) -> dict:
    cur = dw_conn.cursor(as_dict=True)
    cur.execute("SELECT * FROM etl.load_log WHERE load_id = %d", (load_id,))
    return cur.fetchone()


def stage(dw_conn, table: str, rows: list[tuple]) -> int:
    """Replace stg.<table> with this run's rows."""
    cur = dw_conn.cursor()
    cur.execute(f"TRUNCATE TABLE stg.{table}")
    if rows:
        # Bulk copy goes through the same TDS bulk-load path as bcp, far faster than row-by-row inserts.
        column_ids = list(range(1, len(TABLES[table]) + 2))   # cdc_op + every column
        dw_conn.bulk_copy(f"stg.{table}", rows, column_ids=column_ids, batch_size=5000)
    return len(rows)


def run_load(dw_conn, load_id: int) -> dict:
    """Apply staging to the star schema and move the watermark (one transaction, in T-SQL)."""
    cur = dw_conn.cursor()
    cur.execute("EXEC etl.usp_run_load @load_id = %d, @source_name = %s", (load_id, SOURCE_NAME))
    return get_load(dw_conn, load_id)
