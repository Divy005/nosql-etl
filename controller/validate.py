"""Output check run by the controller after ``finalize()`` and BEFORE anything is loaded.

The three queries are computed independently inside the engine, so they must agree with
each other and with the record counts the engine reported while ingesting. A failed check
raises ``ResultCheckError``; the controller then marks the run ``failed`` and loads
nothing, so a wrong result never reaches the reporting database.

Checks (all exact, integer arithmetic):

* Q1: sum(request_count) == parsed records; no duplicate (log_date, status_code).
* Q3: sum(total_request_count) == parsed records; no duplicate (log_date, log_hour);
  0 <= log_hour <= 23; errors <= total; distinct_error_hosts <= errors, and 0 when there
  are no errors; error_rate == round_half_away_from_zero(errors / total, 4).
* Q1 x Q3: requests with status 400..599 counted by Q1 == sum of Q3 error_request_count.
* Q2: 1..20 rows when anything was parsed, ranks 1..n, ordered by
  (request_count DESC, resource_path ASC), 1 <= distinct_host_count <= request_count.
"""

from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal

from pipelines.base import FinalResult


class ResultCheckError(RuntimeError):
    """The engine's results are inconsistent; nothing is loaded."""


def _expected_rate(errors: int, total: int) -> Decimal:
    return (Decimal(errors) / Decimal(total)).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)


def check_results(result: FinalResult, parsed_records: int) -> list[str]:
    """Return the list of problems found (empty list = all checks passed)."""
    problems: list[str] = []

    # ---- Q1
    q1 = result.q1.rows
    q1_total = sum(int(r["request_count"]) for r in q1)
    if q1_total != parsed_records:
        problems.append(f"Q1: sum(request_count) = {q1_total} != parsed records {parsed_records}")
    keys1 = [(r["log_date"], int(r["status_code"])) for r in q1]
    if len(set(keys1)) != len(keys1):
        problems.append("Q1: duplicate (log_date, status_code) rows")
    q1_errors = sum(int(r["request_count"]) for r in q1 if 400 <= int(r["status_code"]) <= 599)

    # ---- Q3
    q3 = result.q3.rows
    q3_total = sum(int(r["total_request_count"]) for r in q3)
    if q3_total != parsed_records:
        problems.append(
            f"Q3: sum(total_request_count) = {q3_total} != parsed records {parsed_records}"
        )
    keys3 = [(r["log_date"], int(r["log_hour"])) for r in q3]
    if len(set(keys3)) != len(keys3):
        problems.append("Q3: duplicate (log_date, log_hour) rows")
    q3_errors = 0
    for r in q3:
        hour, errors, total = (
            int(r["log_hour"]),
            int(r["error_request_count"]),
            int(r["total_request_count"]),
        )
        hosts = int(r["distinct_error_hosts"])
        q3_errors += errors
        where = f"Q3 {r['log_date']} hour {hour}"
        if not 0 <= hour <= 23:
            problems.append(f"{where}: log_hour out of range")
        if not 0 <= errors <= total or total < 1:
            problems.append(f"{where}: error_request_count {errors} / total {total} invalid")
            continue
        if not (hosts <= errors and (hosts > 0) == (errors > 0)):
            problems.append(f"{where}: distinct_error_hosts {hosts} vs errors {errors}")
        expected = _expected_rate(errors, total)
        got = Decimal(str(r["error_rate"])).quantize(Decimal("0.0001"))
        if got != expected:
            problems.append(f"{where}: error_rate {r['error_rate']} != {expected}")
    if q1_errors != q3_errors:
        problems.append(
            f"Q1 status 400-599 requests ({q1_errors}) != Q3 sum(error_request_count) ({q3_errors})"
        )

    # ---- Q2
    q2 = result.q2.rows
    if len(q2) > 20:
        problems.append(f"Q2: {len(q2)} rows (top 20 expected)")
    if parsed_records > 0 and not q2:
        problems.append("Q2: no rows although records were parsed")
    if [int(r["rank"]) for r in q2] != list(range(1, len(q2) + 1)):
        problems.append("Q2: ranks are not 1..n")
    order = [(-int(r["request_count"]), r["resource_path"]) for r in q2]
    if order != sorted(order):
        problems.append("Q2: rows not ordered by request_count DESC, resource_path ASC")
    for r in q2:
        hosts, count = int(r["distinct_host_count"]), int(r["request_count"])
        if not 1 <= hosts <= count:
            problems.append(f"Q2 rank {r['rank']}: distinct_host_count {hosts} vs count {count}")
    if q2 and int(q2[0]["request_count"]) > q1_total:
        problems.append("Q2: a resource has more requests than all parsed records")

    return problems


def assert_results_consistent(result: FinalResult, parsed_records: int) -> None:
    """Raise ``ResultCheckError`` listing every problem when any check fails."""
    problems = check_results(result, parsed_records)
    if problems:
        shown = "\n  - ".join(problems[:20])
        more = f"\n  (+{len(problems) - 20} more)" if len(problems) > 20 else ""
        raise ResultCheckError(f"Result check failed, nothing loaded:\n  - {shown}{more}")
