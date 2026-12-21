import pytest

from shop.cdc import TABLES, CdcGapError, Window, hex_to_lsn, lsn_to_hex, plan_window, read_changes

LSN_A = bytes.fromhex("0000002A000001580003")
LSN_B = bytes.fromhex("0000002A000001600001")


class FakeCursor:
    """Returns queued results in order and remembers what was executed."""

    def __init__(self, results):
        self.results = list(results)
        self.executed = []
        self._current = None

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        self._current = self.results.pop(0)

    def fetchone(self):
        return self._current[0]

    def fetchall(self):
        return self._current


class FakeConn:
    def __init__(self, results):
        self.cur = FakeCursor(results)

    def cursor(self):
        return self.cur


def test_lsn_hex_round_trip():
    assert lsn_to_hex(LSN_A) == "0x0000002A000001580003"
    assert hex_to_lsn(lsn_to_hex(LSN_A)) == LSN_A
    assert lsn_to_hex(None) is None and hex_to_lsn(None) is None


def test_first_run_is_a_snapshot():
    conn = FakeConn([[(LSN_B,)]])
    window = plan_window(conn, last_lsn=None)
    assert window == Window("snapshot", None, LSN_B)


def test_full_reload_forces_a_snapshot():
    conn = FakeConn([[(LSN_B,)]])
    assert plan_window(conn, last_lsn=LSN_A, full=True).mode == "snapshot"


def test_cdc_window_starts_after_the_watermark():
    incremented = bytes.fromhex("0000002A000001580004")
    min_lsns = [[(LSN_A,)] for _ in TABLES]
    conn = FakeConn([[(LSN_B,)], [(incremented,)], *min_lsns])
    window = plan_window(conn, last_lsn=LSN_A)
    assert window == Window("cdc", incremented, LSN_B)


def test_purged_changes_raise_a_gap_error():
    min_after_cleanup = bytes.fromhex("00000030000000000001")
    conn = FakeConn([[(LSN_B,)], [(LSN_A,)], [(min_after_cleanup,)]])
    with pytest.raises(CdcGapError, match="--full"):
        plan_window(conn, last_lsn=LSN_A)


def test_net_change_operations_map_to_staging_codes():
    rows = [(1, 10, "x"), (2, 11, "y"), (4, 12, "z")]
    conn = FakeConn([rows])
    staged = read_changes(conn, "customers", Window("cdc", LSN_A, LSN_B))
    assert [r[0] for r in staged] == ["D", "I", "U"]
    assert staged[0][1:] == (10, "x")
    sql, params = conn.cur.executed[0]
    assert "fn_cdc_get_net_changes_dbo_customers" in sql and params == (LSN_A, LSN_B)


def test_empty_window_reads_nothing():
    conn = FakeConn([])
    assert read_changes(conn, "orders", Window("cdc", LSN_B, LSN_A)) == []
    assert conn.cur.executed == []
