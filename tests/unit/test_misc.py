from decimal import Decimal

from shop.db import split_batches
from shop.reconcile import CheckResult, summarize_failures


def test_split_batches_on_go_lines_only():
    script = "SELECT 1\nGO\nSELECT category FROM t -- GO here is just a comment\n  go  \n\nGO\n"
    assert split_batches(script) == ["SELECT 1", "SELECT category FROM t -- GO here is just a comment"]


def test_check_passes_only_on_exact_match():
    assert CheckResult("orders", Decimal(5), Decimal(5)).passed
    assert not CheckResult("revenue", Decimal("10.00"), Decimal("9.99")).passed


def test_failure_summary_lists_only_failed_checks():
    results = [CheckResult("orders", Decimal(5), Decimal(5)), CheckResult("order_lines", Decimal(9), Decimal(8))]
    assert summarize_failures(results) == "order_lines: source 9, warehouse 8"
