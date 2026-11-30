"""Web UI for the NASA ETL tool: a thin layer over the real controller and PostgreSQL.

The UI never parses, filters or aggregates log data. It only
  * starts the real controller (``python -m controller.main --pipeline ... --batch-size ...``)
    as a subprocess and shows its output,
  * reads run metadata and results from PostgreSQL through ``db/reader.py``, and
  * runs the equivalence check through ``compare.compare_runs`` (the code behind compare.py).

Run from the repository root:
    python -m ui.server            # then open http://127.0.0.1:8050

Only the Python standard library is used on top of the project's own requirements.
"""

from __future__ import annotations

import argparse
import json
import mimetypes
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
import webbrowser
from datetime import date, datetime
from decimal import Decimal
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

REPO_ROOT = Path(__file__).resolve().parent.parent
STATIC_DIR = Path(__file__).resolve().parent / "static"
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import compare  # noqa: E402  (the equivalence checker behind compare.py)
from controller import config  # noqa: E402
from db import reader  # noqa: E402

ENGINES = ("mongodb", "hive", "pig", "mapreduce")
TEST_FILE = REPO_ROOT / "spec" / "test.log"

# Read-only queries the Database view may show. Each one is fixed SQL with one parameter
# (the run id), so the page shows exactly the statement that produced the rows.
SQL_VIEWS: dict[str, str] = {
    "etl_runs": "SELECT run_id, pipeline, batch_size, status, total_records, parsed_records, "
    "malformed_records, num_batches, avg_batch_size, runtime_sec, ingest_runtime_sec, "
    "aggregate_runtime_sec, load_runtime_sec, started_at, finished_at "
    "FROM etl_runs WHERE run_id = %s",
    "etl_batches": "SELECT batch_id, record_count, parsed_count, malformed_count, "
    "first_line_no, runtime_sec FROM etl_batches WHERE run_id = %s ORDER BY batch_id",
    "etl_query_runs": "SELECT pipeline, query_id, runtime_sec, row_count, executed_at "
    "FROM etl_query_runs WHERE run_id = %s ORDER BY query_id",
    "etl_malformed_samples": "SELECT batch_id, line_no, raw_line FROM etl_malformed_samples "
    "WHERE run_id = %s ORDER BY line_no",
    "q1_daily_traffic": "SELECT pipeline, run_id, batch_id, log_date, status_code, "
    "request_count, total_bytes, executed_at FROM q1_daily_traffic WHERE run_id = %s "
    "ORDER BY log_date, status_code",
    "q2_top_resources": "SELECT pipeline, run_id, batch_id, rank, resource_path, "
    "request_count, total_bytes, distinct_host_count, executed_at FROM q2_top_resources "
    "WHERE run_id = %s ORDER BY rank",
    "q3_hourly_errors": "SELECT pipeline, run_id, batch_id, log_date, log_hour, "
    "error_request_count, total_request_count, error_rate, distinct_error_hosts, executed_at "
    "FROM q3_hourly_errors WHERE run_id = %s ORDER BY log_date, log_hour",
}
SQL_COUNT = "SELECT COUNT(*) AS n FROM {table} WHERE run_id = %s"


# ------------------------------------------------------------------------------------------
# helpers
# ------------------------------------------------------------------------------------------
def _jsonable(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {k: _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    return value


def _tcp_open(host: str, port: int, timeout: float = 0.6) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _mongo_host_port() -> tuple[str, int]:
    uri = config.get_mongo_uri()
    m = re.match(r"mongodb(?:\+srv)?://(?:[^@/]+@)?([^/:,?]+)(?::(\d+))?", uri)
    if not m:
        return "localhost", 27017
    return m.group(1), int(m.group(2) or 27017)


def _hadoop_client_status() -> dict[str, Any]:
    """Is the hadoop-client container (Pig + MapReduce) running? Cheap: no JVM is started."""
    from pipelines import hadoop_client

    name = hadoop_client.container_name()
    try:
        out = subprocess.run(
            ["docker", "inspect", "-f", "{{.State.Running}}", name],
            capture_output=True,
            text=True,
            timeout=3,
        )
    except (OSError, subprocess.TimeoutExpired):
        return {"ok": False, "target": "docker not available"}
    return {
        "ok": out.returncode == 0 and out.stdout.strip() == "true",
        "target": f"container {name}",
    }


def _default_sigint() -> None:
    signal.signal(signal.SIGINT, signal.SIG_DFL)


def _implemented_engines() -> dict[str, bool]:
    import pipelines

    registry = getattr(pipelines, "_REGISTRY", {})
    out = {}
    for name in ENGINES:
        if name == "mongodb":
            try:
                import pipelines.mongodb.engine  # noqa: F401

                out[name] = True
            except Exception:
                out[name] = False
        else:
            out[name] = name in registry
    return out


_line_cache: dict[tuple[str, int, float], int] = {}


def count_lines(paths: list[Path]) -> int:
    """Physical lines in the input files, only to size the progress bar (display only)."""
    total = 0
    for p in paths:
        st = p.stat()
        key = (str(p), st.st_size, st.st_mtime)
        if key not in _line_cache:
            n, last = 0, b"\n"
            with open(p, "rb") as fh:
                while chunk := fh.read(1 << 22):
                    n += chunk.count(b"\n")
                    last = chunk[-1:]
            if st.st_size and last != b"\n":
                n += 1  # final line without a terminator still counts as a record
            _line_cache[key] = n
        total += _line_cache[key]
    return total


def resolve_input(choice: str, custom: str | None) -> list[Path]:
    if choice == "test":
        return [TEST_FILE]
    if choice == "custom" and custom:
        paths = [Path(p).expanduser() for p in custom.split(",") if p.strip()]
        return [p if p.is_absolute() else (REPO_ROOT / p) for p in paths]
    return [
        Path(p) if Path(p).is_absolute() else REPO_ROOT / p for p in config.default_input_files()
    ]


# ------------------------------------------------------------------------------------------
# run manager: one controller subprocess at a time
# ------------------------------------------------------------------------------------------
class Job:
    RUN_ID = re.compile(r"\[run_id=(\d+)\]")

    def __init__(self, pipeline: str, batch_size: int, inputs: list[Path], input_label: str):
        self.pipeline = pipeline
        self.batch_size = batch_size
        self.inputs = inputs
        self.input_label = input_label
        self.cmd = [
            sys.executable,
            "-u",
            "-m",
            "controller.main",
            "--pipeline",
            pipeline,
            "--batch-size",
            str(batch_size),
            "--input",
            *[str(p) for p in inputs],
        ]
        self.display_cmd = (
            f"python -m controller.main --pipeline {pipeline} --batch-size {batch_size}"
            + (
                ""
                if input_label == "full"
                else " --input "
                + " ".join(
                    os.path.relpath(p, REPO_ROOT) if str(p).startswith(str(REPO_ROOT)) else str(p)
                    for p in inputs
                )
            )
        )
        self.lines: list[str] = []
        self.run_id: int | None = None
        self.phase = "starting"
        self.status = "running"
        self.returncode: int | None = None
        self.started = time.time()
        self.ended: float | None = None
        self.expected_records: int | None = None
        self.proc: subprocess.Popen[str] | None = None
        self.lock = threading.Lock()

    def start(self) -> None:
        env = dict(os.environ, PYTHONUNBUFFERED="1", PYTHONIOENCODING="utf-8")
        kwargs: dict[str, Any] = {}
        if os.name == "nt":
            kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP  # type: ignore[attr-defined]
        else:
            # If the UI server was started in the background (`&`, nohup), SIGINT is ignored
            # and the controller would inherit that, so "Stop run" would do nothing. Give the
            # controller the default SIGINT handling so it can stop and clean up.
            kwargs["preexec_fn"] = _default_sigint
        self.proc = subprocess.Popen(
            self.cmd,
            cwd=REPO_ROOT,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            **kwargs,
        )
        threading.Thread(target=self._read, daemon=True).start()
        threading.Thread(target=self._size, daemon=True).start()

    def _size(self) -> None:
        try:
            self.expected_records = count_lines(self.inputs)
        except OSError:
            self.expected_records = None

    def _read(self) -> None:
        assert self.proc is not None and self.proc.stdout is not None
        for raw in self.proc.stdout:
            line = raw.rstrip("\n")
            with self.lock:
                self.lines.append(line)
                if self.run_id is None and (m := self.RUN_ID.search(line)):
                    self.run_id = int(m.group(1))
                if "Engine setup complete" in line:
                    self.phase = "ingest"
                elif "Ingestion complete" in line:
                    self.phase = "aggregate"
                elif "Aggregation complete" in line:
                    self.phase = "load"
                elif "Run Summary" in line:
                    self.phase = "done"
        rc = self.proc.wait()
        with self.lock:
            self.returncode = rc
            self.ended = time.time()
            if self.status == "running":
                self.status = "succeeded" if rc == 0 else "failed"
            if self.status == "succeeded":
                self.phase = "done"

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            with self.lock:
                self.status = "stopped"
            try:
                if os.name == "nt":
                    self.proc.send_signal(signal.CTRL_BREAK_EVENT)  # type: ignore[attr-defined]
                else:
                    self.proc.send_signal(signal.SIGINT)
                # The controller's cleanup (e.g. stopping a Hadoop job in the container and
                # deleting its HDFS folder) needs a few seconds before it may be killed.
                self.proc.wait(timeout=30)
            except Exception:
                self.proc.kill()

    def snapshot(self, offset: int) -> dict[str, Any]:
        with self.lock:
            return {
                "pipeline": self.pipeline,
                "batch_size": self.batch_size,
                "input": self.input_label,
                "inputs": [p.name for p in self.inputs],
                "command": self.display_cmd,
                "run_id": self.run_id,
                "phase": self.phase,
                "status": self.status,
                "returncode": self.returncode,
                "elapsed": (self.ended or time.time()) - self.started,
                "expected_records": self.expected_records,
                "log": self.lines[offset:],
                "offset": len(self.lines),
            }


class Runner:
    def __init__(self) -> None:
        self.job: Job | None = None
        self.lock = threading.Lock()

    def start(self, pipeline: str, batch_size: int, input_choice: str, custom: str | None) -> Job:
        with self.lock:
            if self.job and self.job.status == "running":
                raise RuntimeError("a run is already in progress")
            inputs = resolve_input(input_choice, custom)
            missing = [str(p) for p in inputs if not p.is_file()]
            if missing:
                raise FileNotFoundError("input file not found: " + ", ".join(missing))
            job = Job(pipeline, batch_size, inputs, input_choice)
            job.start()
            self.job = job
            return job


RUNNER = Runner()


# ------------------------------------------------------------------------------------------
# PostgreSQL reads (through db/reader.py)
# ------------------------------------------------------------------------------------------
def db_status() -> dict[str, Any]:
    try:
        with reader.connect() as conn:
            rows = reader._fetch(conn, "SELECT COUNT(*) AS n FROM etl_runs")
            return {"ok": True, "runs": rows[0]["n"]}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": str(exc).splitlines()[0][:200]}


def run_progress(run_id: int) -> dict[str, Any]:
    with reader.connect() as conn:
        run = reader.get_run(conn, run_id)
        batches = reader._fetch(
            conn,
            "SELECT batch_id, record_count, parsed_count, malformed_count, runtime_sec "
            "FROM etl_batches WHERE run_id = %s ORDER BY batch_id",
            (run_id,),
        )
        queries = reader.get_query_runs(conn, run_id)
    return _jsonable({"run": run, "batches": batches, "queries": queries})


def run_detail(run_id: int) -> dict[str, Any]:
    with reader.connect() as conn:
        run = reader.get_run(conn, run_id)
        if run is None:
            raise KeyError(run_id)
        out = {
            "run": run,
            "inputs": list(reader.input_names(run)),
            "queries": reader.get_query_runs(conn, run_id),
            "batches": reader.get_batches(conn, run_id),
            "malformed": reader.get_malformed_samples(conn, run_id)[:50],
            "result_batch_id": reader.result_batch_id(conn, run_id),
            "results": {q: reader.get_results(conn, run_id, q) for q in ("q1", "q2", "q3")},
        }
    return _jsonable(out)


def list_runs() -> list[dict[str, Any]]:
    with reader.connect() as conn:
        runs = reader.list_runs(conn, status=None)[:300]
        for r in runs:
            r["inputs"] = list(reader.input_names(r))
    return _jsonable(runs)


def comparison() -> dict[str, Any]:
    """Latest succeeded full-data run per (pipeline, batch size), with per-query times."""
    with reader.connect() as conn:
        runs = reader.list_runs(conn, inputs=reader.FULL_DATA_INPUT)
        latest: dict[tuple[str, int], dict[str, Any]] = {}
        for r in runs:  # newest first
            latest.setdefault((r["pipeline"], r["batch_size"]), r)
        rows = []
        for (_pipe, _bs), r in sorted(
            latest.items(),
            key=lambda kv: (kv[0][1], ENGINES.index(kv[0][0]) if kv[0][0] in ENGINES else 9),
        ):
            q = {x["query_id"]: x["runtime_sec"] for x in reader.get_query_runs(conn, r["run_id"])}
            rows.append({**r, "q1": q.get("q1"), "q2": q.get("q2"), "q3": q.get("q3")})
    fastest: dict[int, float] = {}
    for r in rows:
        t = float(r["runtime_sec"] or 0)
        fastest[r["batch_size"]] = min(fastest.get(r["batch_size"], t), t)
    for r in rows:
        f = fastest.get(r["batch_size"]) or 0
        r["vs_fastest"] = (float(r["runtime_sec"]) / f) if f else None
    return _jsonable({"rows": rows})


def equivalence(payload: dict[str, Any]) -> dict[str, Any]:
    reference = compare.canonical_engine_name(payload.get("reference") or compare.DEFAULT_REFERENCE)
    results = []
    with reader.connect() as conn:
        pairs = []
        if payload.get("run_a") and payload.get("run_b"):
            a, b = (
                reader.get_run(conn, int(payload["run_a"])),
                reader.get_run(conn, int(payload["run_b"])),
            )
            if a is None or b is None:
                raise KeyError("run not found")
            pairs.append((a, b))
        else:
            runs = reader.list_runs(conn, inputs=reader.FULL_DATA_INPUT)
            latest: dict[tuple[str, int], Any] = {}
            for r in runs:
                latest.setdefault((r["pipeline"], r["batch_size"]), r)
            for (pipe, bs), run in sorted(latest.items(), key=lambda kv: (kv[0][1], kv[0][0])):
                if pipe == reference or pipe not in ENGINES:
                    continue
                ref = latest.get((reference, bs)) or reader.latest_run(
                    conn, pipeline=reference, inputs=reader.FULL_DATA_INPUT
                )
                if ref is not None:
                    pairs.append((ref, run))
        for a, b in pairs:
            checks = compare.compare_runs(conn, a, b)
            results.append(
                {
                    "a": {
                        "run_id": a["run_id"],
                        "pipeline": a["pipeline"],
                        "batch_size": a["batch_size"],
                    },
                    "b": {
                        "run_id": b["run_id"],
                        "pipeline": b["pipeline"],
                        "batch_size": b["batch_size"],
                    },
                    "passed": all(c.passed for c in checks),
                    "checks": [
                        {
                            "name": c.name,
                            "passed": c.passed,
                            "summary": c.summary,
                            "details": list(c.details),
                        }
                        for c in checks
                    ],
                }
            )
    return _jsonable({"reference": reference, "results": results})


def sql_view(run_id: int, table: str) -> dict[str, Any]:
    if table not in SQL_VIEWS:
        raise KeyError(table)
    sql = SQL_VIEWS[table]
    with reader.connect() as conn:
        rows = reader._fetch(conn, sql + " LIMIT 200", (run_id,))
        counts = {
            t: reader._fetch(conn, SQL_COUNT.format(table=t), (run_id,))[0]["n"] for t in SQL_VIEWS
        }
    shown = sql.replace("%s", str(int(run_id)))
    return _jsonable({"table": table, "sql": shown + ";", "rows": rows, "counts": counts})


def status() -> dict[str, Any]:
    mh, mp = _mongo_host_port()
    hive_host = os.getenv("HIVE_HOST", "localhost")
    hive_port = int(os.getenv("HIVE_PORT", "10000"))
    data = []
    for p in resolve_input("full", None):
        data.append(
            {
                "name": p.name,
                "exists": p.is_file(),
                "mb": round(p.stat().st_size / 1e6, 1) if p.is_file() else None,
            }
        )
    return {
        "engines": _implemented_engines(),
        "services": {
            "postgres": db_status(),
            "mongodb": {"ok": _tcp_open(mh, mp), "target": f"{mh}:{mp}"},
            "hive": {"ok": _tcp_open(hive_host, hive_port), "target": f"{hive_host}:{hive_port}"},
            "hadoop": _hadoop_client_status(),
        },
        "data": data,
        "test_file": TEST_FILE.is_file(),
        "job": RUNNER.job.snapshot(10**9) if RUNNER.job else None,
    }


# ------------------------------------------------------------------------------------------
# HTTP
# ------------------------------------------------------------------------------------------
class Handler(BaseHTTPRequestHandler):
    server_version = "nasa-etl-ui/1.0"

    def log_message(self, fmt: str, *args: Any) -> None:  # keep the console for the tool
        pass

    def _send(self, code: int, body: bytes, ctype: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, obj: Any, code: int = 200) -> None:
        self._send(code, json.dumps(obj).encode(), "application/json; charset=utf-8")

    def _error(self, code: int, msg: str) -> None:
        self._json({"error": msg}, code)

    def _body(self) -> dict[str, Any]:
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n) or b"{}") if n else {}

    def do_GET(self) -> None:  # noqa: N802
        url = urlparse(self.path)
        qs = {k: v[0] for k, v in parse_qs(url.query).items()}
        path = url.path
        try:
            if path == "/api/status":
                return self._json(status())
            if path == "/api/runs":
                return self._json(list_runs())
            if m := re.fullmatch(r"/api/runs/(\d+)", path):
                return self._json(run_detail(int(m.group(1))))
            if m := re.fullmatch(r"/api/runs/(\d+)/progress", path):
                return self._json(run_progress(int(m.group(1))))
            if path == "/api/job":
                job = RUNNER.job
                return self._json(job.snapshot(int(qs.get("offset", 0))) if job else None)
            if path == "/api/compare":
                return self._json(comparison())
            if path == "/api/sql":
                return self._json(sql_view(int(qs["run_id"]), qs.get("table", "etl_runs")))
            return self._static(path)
        except KeyError as exc:
            return self._error(404, f"not found: {exc}")
        except Exception as exc:  # noqa: BLE001
            return self._error(500, f"{type(exc).__name__}: {exc}")

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        try:
            body = self._body()
            if path == "/api/run":
                pipeline = compare.canonical_engine_name(str(body.get("pipeline", "")))
                if pipeline not in ENGINES:
                    return self._error(400, f"unknown pipeline '{pipeline}'")
                batch_size = int(body.get("batch_size", 100000))
                if not 1 <= batch_size <= 10_000_000:
                    return self._error(400, "batch size must be between 1 and 10,000,000")
                choice = body.get("input", "full")
                if choice not in ("full", "test", "custom"):
                    return self._error(400, "input must be full, test or custom")
                job = RUNNER.start(pipeline, batch_size, choice, body.get("custom"))
                return self._json(job.snapshot(0))
            if path == "/api/stop":
                if RUNNER.job:
                    RUNNER.job.stop()
                return self._json({"ok": True})
            if path == "/api/equivalence":
                return self._json(equivalence(body))
            return self._error(404, "not found")
        except (RuntimeError, FileNotFoundError, ValueError) as exc:
            return self._error(409, str(exc))
        except KeyError as exc:
            return self._error(404, f"not found: {exc}")
        except Exception as exc:  # noqa: BLE001
            return self._error(500, f"{type(exc).__name__}: {exc}")

    def _static(self, path: str) -> None:
        rel = "index.html" if path in ("", "/") else path.lstrip("/")
        target = (STATIC_DIR / rel).resolve()
        if STATIC_DIR not in target.parents and target != STATIC_DIR / "index.html":
            return self._error(404, "not found")
        if not target.is_file():
            return self._error(404, "not found")
        ctype = mimetypes.guess_type(target.name)[0] or "application/octet-stream"
        if target.suffix == ".js":
            ctype = "text/javascript"
        self._send(
            HTTPStatus.OK,
            target.read_bytes(),
            ctype + ("; charset=utf-8" if ctype.startswith("text") else ""),
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Web UI for the NASA ETL tool")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8050)
    parser.add_argument("--open", action="store_true", help="open the browser")
    args = parser.parse_args()
    httpd = ThreadingHTTPServer((args.host, args.port), Handler)
    url = f"http://{args.host}:{args.port}"
    print(f"NASA ETL UI running at {url}  (Ctrl+C to stop)")
    if args.open:
        webbrowser.open(url)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        if RUNNER.job:
            RUNNER.job.stop()


if __name__ == "__main__":
    main()
