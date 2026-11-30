"""Unit tests for the output check the controller runs before loading (controller/validate.py)."""

import copy
import csv
import json
from pathlib import Path

import pytest

from controller.validate import ResultCheckError, assert_results_consistent, check_results
from pipelines.base import FinalResult, QueryResult

EXPECTED = Path(__file__).resolve().parent.parent / "spec" / "expected"
INT_COLS = {
    "status_code",
    "request_count",
    "total_bytes",
    "rank",
    "distinct_host_count",
    "log_hour",
    "error_request_count",
    "total_request_count",
    "distinct_error_hosts",
}


def _rows(name: str) -> list[dict]:
    with open(EXPECTED / f"{name}.csv", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        for k in list(r):
            if k in INT_COLS:
                r[k] = int(r[k])
            elif k == "error_rate":
                r[k] = float(r[k])
    return rows


@pytest.fixture
def good() -> tuple[FinalResult, int]:
    parsed = json.loads((EXPECTED / "expected_counts.json").read_text())["parsed"]
    result = FinalResult(
        q1=QueryResult("q1", _rows("q1"), 0.0),
        q2=QueryResult("q2", _rows("q2"), 0.0),
        q3=QueryResult("q3", _rows("q3"), 0.0),
    )
    return result, parsed


def test_expected_results_pass(good):
    result, parsed = good
    assert check_results(result, parsed) == []
    assert_results_consistent(result, parsed)


def test_wrong_parsed_count_fails(good):
    result, parsed = good
    with pytest.raises(ResultCheckError, match="parsed records"):
        assert_results_consistent(result, parsed + 1)


def test_q2_order_and_rank(good):
    result, parsed = good
    bad = copy.deepcopy(result)
    bad.q2.rows[0], bad.q2.rows[1] = bad.q2.rows[1], bad.q2.rows[0]
    problems = check_results(bad, parsed)
    assert any("ranks" in p for p in problems)
    assert any("ordered" in p for p in problems)


def test_q3_error_rate_must_round_half_away(good):
    result, parsed = good
    bad = copy.deepcopy(result)
    row = next(r for r in bad.q3.rows if r["error_request_count"] > 0)
    row["error_rate"] = round(row["error_rate"] + 0.0001, 4)
    assert any("error_rate" in p for p in check_results(bad, parsed))


def test_q1_q3_error_totals_must_agree(good):
    result, parsed = good
    bad = copy.deepcopy(result)
    row = next(r for r in bad.q3.rows if r["error_request_count"] > 0)
    row["error_request_count"] -= 1
    problems = check_results(bad, parsed)
    assert any("Q1 status 400-599" in p for p in problems)
