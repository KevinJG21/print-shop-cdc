"""Reading changes out of the source database with SQL Server CDC.

How a run decides what to read:
  - The warehouse stores the last LSN it loaded (etl.watermark).
  - The next run reads from the LSN right after that one up to sys.fn_cdc_get_max_lsn().
  - If there's no watermark yet, the run takes a full snapshot of each table instead, and
    every run after that reads changes only.
"""

from __future__ import annotations

import time
from dataclasses import dataclass

# Columns copied into staging for each tracked table, in staging-table order (after cdc_op).
TABLES: dict[str, list[str]] = {
    "customers": ["customer_id", "first_name", "last_name", "email", "city", "state", "created_at", "updated_at"],
    "products": [
        "product_id", "sku", "product_name", "category", "material", "list_price",
        "filament_grams", "print_minutes", "is_active", "created_at", "updated_at",
    ],
    "orders": [
        "order_id", "customer_id", "channel", "status", "shipping_fee", "ordered_at",
        "print_started_at", "shipped_at", "delivered_at", "cancelled_at", "updated_at",
    ],
    "order_items": ["order_item_id", "order_id", "product_id", "quantity", "unit_price", "updated_at"],
}

# __$operation values returned by fn_cdc_get_net_changes_* with the 'all' row filter
OPERATIONS = {1: "D", 2: "I", 4: "U"}


class CdcGapError(RuntimeError):
    """The changes we need were already purged by the CDC cleanup job."""


class CaptureTimeout(RuntimeError):
    """The capture job didn't catch up in time (usually: SQL Server Agent isn't running)."""


@dataclass(frozen=True)
class Window:
    mode: str                 # "snapshot" or "cdc"
    from_lsn: bytes | None    # None for a snapshot
    to_lsn: bytes


def lsn_to_hex(lsn: bytes | None) -> str | None:
    return None if lsn is None else "0x" + lsn.hex().upper()


def hex_to_lsn(value: str | None) -> bytes | None:
    if value is None:
        return None
    return bytes.fromhex(value.removeprefix("0x"))


def capture_instance(table: str) -> str:
    return f"dbo_{table}"


def wait_for_capture(src_conn, timeout: float = 120, poll: float = 1.0) -> None:
    """Block until the CDC capture job has read everything committed so far (needs an autocommit connection).

    Writes a fresh value to dbo.cdc_heartbeat, then waits for that exact value to show up
    in its change table. The log is read in order, so once the heartbeat is captured,
    every transaction committed before it is captured too.
    """
    cur = src_conn.cursor()
    cur.execute(
        "UPDATE dbo.cdc_heartbeat SET beat = beat + 1, beat_at = SYSUTCDATETIME() OUTPUT inserted.beat WHERE id = 1"
    )
    beat = cur.fetchone()[0]

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        cur.execute("SELECT COUNT(*) FROM cdc.dbo_cdc_heartbeat_CT WHERE beat = %d", (beat,))
        if cur.fetchone()[0]:
            return
        time.sleep(poll)
    raise CaptureTimeout(
        f"CDC capture didn't pick up the heartbeat within {timeout:.0f}s. "
        "Is SQL Server Agent running (MSSQL_AGENT_ENABLED=true)?"
    )


def max_lsn(src_conn) -> bytes:
    cur = src_conn.cursor()
    cur.execute("SELECT sys.fn_cdc_get_max_lsn()")
    lsn = cur.fetchone()[0]
    if lsn is None:
        raise CaptureTimeout("sys.fn_cdc_get_max_lsn() is NULL: nothing has been captured yet.")
    return lsn


def plan_window(src_conn, last_lsn: bytes | None, full: bool = False) -> Window:
    """Work out the LSN range for this run. Call wait_for_capture first."""
    to_lsn = max_lsn(src_conn)
    if last_lsn is None or full:
        return Window("snapshot", None, to_lsn)

    cur = src_conn.cursor()
    cur.execute("SELECT sys.fn_cdc_increment_lsn(%s)", (last_lsn,))
    from_lsn = cur.fetchone()[0]

    # The cleanup job deletes change rows older than the retention period (3 days by default).
    # If our next LSN is older than what's left, some changes are gone for good.
    for table in TABLES:
        cur.execute("SELECT sys.fn_cdc_get_min_lsn(%s)", (capture_instance(table),))
        min_lsn = cur.fetchone()[0]
        if min_lsn is None:
            raise CdcGapError(f"CDC isn't enabled on dbo.{table}.")
        if from_lsn < min_lsn:
            raise CdcGapError(
                f"Changes for dbo.{table} before LSN {lsn_to_hex(min_lsn)} were cleaned up, "
                f"but the warehouse needs them from {lsn_to_hex(from_lsn)}. "
                "Run a full reload: python -m shop run --full"
            )
    return Window("cdc", from_lsn, to_lsn)


def read_changes(src_conn, table: str, window: Window) -> list[tuple]:
    """Rows for staging: (cdc_op, *columns). One row per key with its final state in the window."""
    columns = TABLES[table]
    cur = src_conn.cursor()

    if window.mode == "snapshot":
        cur.execute(f"SELECT 'I', {', '.join(columns)} FROM dbo.{table}")
        return cur.fetchall()

    if window.from_lsn > window.to_lsn:
        return []
    cur.execute(
        f"SELECT __$operation, {', '.join(columns)} "
        f"FROM cdc.fn_cdc_get_net_changes_{capture_instance(table)}(%s, %s, N'all')",
        (window.from_lsn, window.to_lsn),
    )
    return [(OPERATIONS[row[0]], *row[1:]) for row in cur.fetchall()]
