"""Write report/results.tex and report/data/*.dat: every number and chart series of the
final report, read from PostgreSQL.

    python scripts/report_data.py            # after scripts/run_experiments.sh

For every pipeline and batch size it takes the latest succeeded full-data run (as
``report.py --compare`` does), runs ``compare.py`` for it against the MongoDB run of the same
batch size, and writes LaTeX: the runtime table body, pgfplots coordinates and macros such as
``\\RtPigC`` (Pig, 100,000) used in the text. The report then never contains a number typed
by hand.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from db import reader  # noqa: E402

ENGINES = ("mongodb", "hive", "pig", "mapreduce")
LABEL = {"mongodb": "MongoDB", "hive": "Hive", "pig": "Pig", "mapreduce": "MapReduce"}
MACRO = {"mongodb": "Mongo", "hive": "Hive", "pig": "Pig", "mapreduce": "MR"}
SIZE_TAG = {50000: "L", 100000: "C", 500000: "D"}  # roman: 50k = L, 100k = C, 500k = D
OUT = ROOT / "report" / "results.tex"
DATA = ROOT / "report" / "data"


def _tex_escape(text: str) -> str:
    for ch in "\\{}$&#^_%~":
        text = text.replace(ch, "\\" + ch if ch not in "\\^~" else "?")
    return text


def _write(name: str, header: str, rows: list[str]) -> None:
    DATA.mkdir(parents=True, exist_ok=True)
    (DATA / name).write_text(header + "\n" + "\n".join(rows) + "\n", encoding="utf-8")


def table_macros(conn, latest: dict) -> list[str]:
    """LaTeX table bodies of the detailed results (results are identical in every run)."""
    ref = latest.get(("mongodb", 100000)) or next(iter(latest.values()))
    rid = ref["run_id"]
    out: list[str] = []

    def body(name: str, rows: list[str]) -> None:
        out.extend([f"\\newcommand{{\\{name}}}{{%", *[r + "%" for r in rows], "}"])

    q2 = reader.get_results(conn, rid, "q2")
    body(
        "QTwoBody",
        [
            f"{r['rank']} & \\code{{{_tex_escape(str(r['resource_path']))}}} & "
            f"{_num(r['request_count'])} & {int(r['total_bytes']) / 1e6:.1f} & "
            f"{_num(r['distinct_host_count'])} \\\\"
            for r in q2
        ],
    )
    q3 = reader.get_results(conn, rid, "q3")
    worst = sorted(q3, key=lambda r: (-int(r["error_request_count"]), str(r["log_date"])))[:10]
    body(
        "QThreeWorstBody",
        [
            f"{r['log_date']} & {int(r['log_hour']):02d} & {_num(r['error_request_count'])} & "
            f"{_num(r['total_request_count'])} & {float(r['error_rate']):.4f} & "
            f"{_num(r['distinct_error_hosts'])} \\\\"
            for r in worst
        ],
    )
    q1 = reader.get_results(conn, rid, "q1")
    body(
        "QOneHeadBody",
        [
            f"{r['log_date']} & {r['status_code']} & {_num(r['request_count'])} & "
            f"{_num(r['total_bytes'])} \\\\"
            for r in q1[:8]
        ],
    )
    total = sum(int(r["request_count"]) for r in q1)
    per_status: dict[int, list[int]] = {}
    for r in q1:
        agg = per_status.setdefault(int(r["status_code"]), [0, 0, 0])
        agg[0] += int(r["request_count"])
        agg[1] += int(r["total_bytes"])
        agg[2] += 1
    body(
        "StatusBody",
        [
            f"{c} & {_num(v[0])} & {100 * v[0] / total:.3f}\\% & {v[1] / 1e9:.2f} & {v[2]} \\\\"
            for c, v in sorted(per_status.items())
        ],
    )
    out.append(f"\\newcommand{{\\QOneRows}}{{{len(q1)}}}")
    out.append(f"\\newcommand{{\\QThreeRows}}{{{len(q3)}}}")
    out.append(f"\\newcommand{{\\TotalGB}}{{{sum(v[1] for v in per_status.values()) / 1e9:.1f}}}")
    out.append(f"\\newcommand{{\\DistinctDays}}{{{len({str(r['log_date']) for r in q1})}}}")
    zero_err = sum(1 for r in q3 if int(r["error_request_count"]) == 0)
    out.append(f"\\newcommand{{\\ZeroErrorHours}}{{{zero_err}}}")
    max_rate = max(q3, key=lambda r: float(r["error_rate"]))
    out.append(
        f"\\newcommand{{\\MaxRate}}{{{float(max_rate['error_rate']):.4f} on {max_rate['log_date']} "
        f"at {int(max_rate['log_hour']):02d}:00 ({max_rate['error_request_count']} of "
        f"{max_rate['total_request_count']})}}"
    )
    # Per-batch statistics of every engine at 100,000.
    rows = []
    for e in ENGINES:
        run = latest.get((e, 100000))
        if not run:
            continue
        t = sorted(_f(b["runtime_sec"]) for b in reader.get_batches(conn, run["run_id"]))
        rows.append(
            f"{LABEL[e]} & {len(t)} & {t[0]:.2f} & {t[len(t) // 2]:.2f} & {t[-1]:.2f} & "
            f"{sum(t) / len(t):.2f} & {_f(run['avg_batch_size']):,.1f} \\\\".replace(",", "{,}")
        )
    body("BatchStatsBody", rows)
    # The malformed record.
    sample = reader.get_malformed_samples(conn, rid)
    if sample:
        m = sample[0]
        out.append(f"\\newcommand{{\\MalLineNo}}{{{_num(m['line_no'])}}}")
        out.append(f"\\newcommand{{\\MalLine}}{{\\code{{{_tex_escape(str(m['raw_line']))}}}}}")
        out.append(f"\\newcommand{{\\MalBatch}}{{{m['batch_id']}}}")
    return out


def write_console_samples(latest: dict) -> None:
    """Real console output of report.py and compare.py for the report's appendix."""
    mr, mongo = latest.get(("mapreduce", 100000)), latest.get(("mongodb", 100000))
    if not (mr and mongo):
        return

    def run(args: list[str]) -> str:
        return subprocess.run(
            [sys.executable, *args], cwd=ROOT, capture_output=True, text=True
        ).stdout

    rep = run(["report.py", "--run-id", str(mr["run_id"])]).splitlines()
    end = next((i for i, line in enumerate(rep) if line.startswith("Q1  ")), len(rep))
    DATA.mkdir(parents=True, exist_ok=True)
    (DATA / "report_sample.txt").write_text("\n".join(rep[:end]).rstrip() + "\n", encoding="utf-8")
    cmp_out = run(["compare.py", "--run-a", str(mongo["run_id"]), "--run-b", str(mr["run_id"])])
    (DATA / "compare_sample.txt").write_text(cmp_out.rstrip() + "\n", encoding="utf-8")


def write_chart_data(conn, latest: dict) -> None:
    """report/data/*.dat: whitespace-separated tables read by pgfplots ``\\addplot table``."""
    # 1. Per-batch ingest time of every engine at batch size 100,000.
    per = {}
    for e in ENGINES:
        run = latest.get((e, 100000))
        if run:
            per[e] = [_f(b["runtime_sec"]) for b in reader.get_batches(conn, run["run_id"])]
    n = max((len(v) for v in per.values()), default=0)
    _write(
        "batches_100k.dat",
        "batch " + " ".join(ENGINES),
        [f"{i + 1} " + " ".join(f"{per[e][i]:.3f}" for e in ENGINES) for i in range(n)],
    )
    # 2. Per-query time per engine and batch size (pgfplots: one row per engine).
    for bs, tag in SIZE_TAG.items():
        rows = []
        for e in ENGINES:
            run = latest.get((e, bs))
            if run:
                q = {
                    x["query_id"]: _f(x["runtime_sec"])
                    for x in reader.get_query_runs(conn, run["run_id"])
                }
                rows.append(f"{LABEL[e]} {q['q1']:.2f} {q['q2']:.2f} {q['q3']:.2f}")
        _write(f"queries_{tag}.dat", "engine q1 q2 q3", rows)
    # 3. Ingest / aggregate per engine and batch size.
    rows = []
    for e in ENGINES:
        for bs, tag in SIZE_TAG.items():
            run = latest.get((e, bs))
            if run:
                rows.append(
                    f"{LABEL[e]}-{tag} {_f(run['ingest_runtime_sec']):.2f} "
                    f"{_f(run['aggregate_runtime_sec']):.2f} {_f(run['load_runtime_sec']):.3f}"
                )
    _write("split.dat", "label ingest aggregate load", rows)
    # 4. What the queries found (all runs are identical; use MongoDB at 100,000).
    ref = latest.get(("mongodb", 100000)) or next(iter(latest.values()))
    rid = ref["run_id"]
    q1 = reader.get_results(conn, rid, "q1")
    q2 = reader.get_results(conn, rid, "q2")
    q3 = reader.get_results(conn, rid, "q3")
    days: dict[str, list[int]] = {}
    status: dict[int, int] = {}
    for r in q1:
        d = str(r["log_date"])
        agg = days.setdefault(d, [0, 0, 0])
        agg[0] += int(r["request_count"])
        agg[1] += int(r["total_bytes"])
        if 400 <= int(r["status_code"]) <= 599:
            agg[2] += int(r["request_count"])
        status[int(r["status_code"])] = status.get(int(r["status_code"]), 0) + int(
            r["request_count"]
        )
    import datetime as dt

    start = dt.date(1995, 7, 1)
    _write(
        "daily.dat",
        "day date requests gbytes errors",
        [
            f"{(dt.date.fromisoformat(d) - start).days + 1} {d} {v[0]} {v[1] / 1e9:.3f} {v[2]}"
            for d, v in sorted(days.items())
        ],
    )
    _write("status.dat", "code requests", [f"{c} {n}" for c, n in sorted(status.items())])
    _write(
        "top10.dat",
        "rank requests hosts path",
        [
            f"{r['rank']} {r['request_count']} {r['distinct_host_count']} "
            "{" + _tex_escape(str(r["resource_path"])) + "}"
            for r in q2[:10]
        ],
    )
    hours: dict[int, list[int]] = {}
    for r in q3:
        h = hours.setdefault(int(r["log_hour"]), [0, 0, 0])
        h[0] += int(r["total_request_count"])
        h[1] += int(r["error_request_count"])
        h[2] += 1
    _write(
        "hourofday.dat",
        "hour avg_requests error_pct",
        [f"{h} {v[0] / v[2]:.1f} {100 * v[1] / v[0]:.3f}" for h, v in sorted(hours.items())],
    )


def _f(x) -> float:
    return float(x) if x is not None else 0.0


def _num(n: int) -> str:
    return f"{int(n):,}".replace(",", "{,}")


def main() -> int:
    conn = reader.connect()
    runs = reader.list_runs(conn, inputs=reader.FULL_DATA_INPUT)
    latest: dict[tuple[str, int], dict] = {}
    for r in runs:  # newest first
        latest.setdefault((r["pipeline"], r["batch_size"]), r)

    sizes = sorted({bs for (_, bs) in latest if bs in SIZE_TAG})
    lines: list[str] = ["% generated by scripts/report_data.py - do not edit"]
    table: list[str] = []
    coords: dict[str, list[str]] = {e: [] for e in ENGINES}
    split: dict[str, tuple[float, float, float]] = {}
    verdicts: dict[tuple[str, int], str] = {}

    for bs in sizes:
        ref = latest.get(("mongodb", bs))
        for e in ENGINES:
            run = latest.get((e, bs))
            if run is None:
                continue
            q = {
                x["query_id"]: _f(x["runtime_sec"])
                for x in reader.get_query_runs(conn, run["run_id"])
            }
            total, ingest = _f(run["runtime_sec"]), _f(run["ingest_runtime_sec"])
            agg, load = _f(run["aggregate_runtime_sec"]), _f(run["load_runtime_sec"])
            if e == "mongodb" or ref is None:
                verdict = "reference" if e == "mongodb" else "n/a"
            else:
                rc = subprocess.run(
                    [sys.executable, "compare.py", "--run-a", str(ref["run_id"]),
                     "--run-b", str(run["run_id"])],
                    cwd=ROOT, capture_output=True, text=True,
                ).returncode  # fmt: skip
                verdict = {0: "PASS", 1: "FAIL"}.get(rc, "missing")
            verdicts[(e, bs)] = verdict
            table.append(
                f"{_num(bs)} & {LABEL[e]} & {run['num_batches']} & {total:.1f} & {ingest:.1f} & "
                f"{agg:.1f} & {load:.2f} & {q.get('q1', 0):.1f} & {q.get('q2', 0):.1f} & "
                f"{q.get('q3', 0):.1f} & {verdict} \\\\"
            )
            coords[e].append(f"({_num(bs).replace('{,}', '')},{total:.1f})")
            tag = f"{MACRO[e]}{SIZE_TAG[bs]}"
            lines += [
                f"\\newcommand{{\\Rt{tag}}}{{{total:.1f}}}",
                f"\\newcommand{{\\Ing{tag}}}{{{ingest:.1f}}}",
                f"\\newcommand{{\\Agg{tag}}}{{{agg:.1f}}}",
                f"\\newcommand{{\\PerBatch{tag}}}{{{ingest / max(run['num_batches'], 1):.2f}}}",
            ]
            if bs == 100000:
                split[e] = (ingest, agg, load)
        lines.append("")

    any_run = next(iter(latest.values()))
    all_pass = "yes" if all(v in ("PASS", "reference") for v in verdicts.values()) else "no"
    lines += [
        f"\\newcommand{{\\TotalRecords}}{{{_num(any_run['total_records'])}}}",
        f"\\newcommand{{\\ParsedRecords}}{{{_num(any_run['parsed_records'])}}}",
        f"\\newcommand{{\\MalformedRecords}}{{{_num(any_run['malformed_records'])}}}",
        f"\\newcommand{{\\NumRuns}}{{{len(latest)}}}",
        f"\\newcommand{{\\AllPass}}{{{all_pass}}}",
        "",
        "\\newcommand{\\RuntimeTableBody}{%",
        *[t + "%" for t in table],
        "}",
        "",
    ]
    for e in ENGINES:
        lines.append(f"\\newcommand{{\\Coords{MACRO[e]}}}{{{' '.join(coords[e])}}}")
    # Ingest = batches * fixed + variable: solve from the 50,000 and 500,000 runs.
    for e in ENGINES:
        lo, hi = latest.get((e, 50000)), latest.get((e, 500000))
        if lo and hi and lo["num_batches"] != hi["num_batches"]:
            il, ih = _f(lo["ingest_runtime_sec"]), _f(hi["ingest_runtime_sec"])
            fixed = (il - ih) / (lo["num_batches"] - hi["num_batches"])
            variable = ih - hi["num_batches"] * fixed
            lines.append(f"\\newcommand{{\\Fixed{MACRO[e]}}}{{{fixed:.2f}}}")
            lines.append(f"\\newcommand{{\\Var{MACRO[e]}}}{{{variable:.0f}}}")
            speedup = _f(lo["runtime_sec"]) / _f(hi["runtime_sec"])
            lines.append(f"\\newcommand{{\\Speed{MACRO[e]}}}{{{speedup:.2f}}}")
            print(f"  {e:<10} fixed/batch {fixed:6.2f} s   variable {variable:6.1f} s")
    for e, (i, a, ld) in split.items():
        lines.append(f"\\newcommand{{\\Split{MACRO[e]}}}{{{i:.1f}/{a:.1f}/{ld:.2f}}}")
    write_chart_data(conn, latest)
    lines += table_macros(conn, latest)
    write_console_samples(latest)
    OUT.parent.mkdir(exist_ok=True)
    OUT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"wrote {OUT}")
    for (e, bs), v in sorted(verdicts.items(), key=lambda kv: (kv[0][1], kv[0][0])):
        print(f"  {bs:>7,}  {e:<10} {v}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
