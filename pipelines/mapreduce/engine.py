"""MapReduce pipeline engine (Contract 1): Hadoop Streaming jobs do all parsing and querying.

Python's only jobs (Hard Rule 3): stage the raw bytes of a batch in a file the
hadoop-client container can read, start ``jobs/driver.sh`` there, and read counters, up to
5 malformed samples and the final query rows back. No regex, filtering or grouping here:
that is in the streaming mappers/reducers under ``jobs/`` which Hadoop runs.

Flow per run::

    setup()          fresh HDFS folder /nasa_etl/mapreduce/run<id>/
    process_batch()  write raw bytes -> hadoop fs -put (HDFS) -> map-only parse job
                     (parse.py) -> PARSED / MALFORMED counters -> <=5 malformed samples
                     -> delete the raw copy
    finalize()       Q1: 1 job;  Q2: 2 chained jobs;  Q3: 2 chained jobs  (each query timed)
    cleanup()        remove the run's HDFS folder (unless --keep-data)
"""

from __future__ import annotations

import re
import time

from pipelines import hadoop_client as hc
from pipelines.base import BatchStats, Engine, FinalResult, QueryResult

DRIVER = "/etl/mapreduce/driver.sh"

_COUNTER_RE = re.compile(r"^(PARSED|MALFORMED|Mapinputrecords)=(\d+)$")


def _unesc(text: str) -> str:
    """Decode the TAB/backslash escaping of resource_path used by jobs/common.py."""
    out = []
    i = 0
    while i < len(text):
        if text[i] == "\\" and i + 1 < len(text):
            out.append("\t" if text[i + 1] == "t" else text[i + 1])
            i += 2
        else:
            out.append(text[i])
            i += 1
    return "".join(out)


class MapReduceEngine(Engine):
    """Hadoop MapReduce (Streaming, Python mappers/reducers) implementation."""

    name = "mapreduce"

    def is_available(self) -> bool:
        """Used by the contract test to skip (not fail) where Hadoop is not running."""
        return hc.is_available()

    def _driver(self, *args: object) -> dict[str, list[str]]:
        proc = hc.run(["bash", DRIVER, *(str(a) for a in args)])
        return hc.split_sections(proc.stdout)

    # ------------------------------------------------------------------ Contract 1
    def setup(self, run_id: int) -> None:
        hc.staging_dir().mkdir(parents=True, exist_ok=True)
        self._driver("setup", run_id)

    def process_batch(
        self,
        run_id: int,
        batch_id: int,
        lines: list[str],
        first_line_no: int,
    ) -> BatchStats:
        if not lines:
            return BatchStats(record_count=0, parsed_count=0, malformed_count=0)

        # 1. Raw lines -> file in the folder shared with the container. The batcher decoded
        #    the bytes as Latin-1, so encoding back gives the ORIGINAL bytes of every line.
        #    A "<line_no><TAB>" prefix (framing only) keeps the line number of malformed lines.
        staged = hc.staging_dir() / f"mr_run{run_id}_batch{batch_id}.txt"
        with open(staged, "wb") as f:
            for i, line in enumerate(lines):
                f.write(f"{first_line_no + i}\t".encode("ascii"))
                f.write(line.encode("latin-1"))
                f.write(b"\n")
        try:
            # 2. put into HDFS + map-only parse job, counters printed by the driver.
            out = self._driver("parse", run_id, batch_id, f"{hc.staging_mount()}/{staged.name}")
        finally:
            staged.unlink(missing_ok=True)

        counters = {}
        for row in out.get("COUNTERS", []):
            m = _COUNTER_RE.match(row)
            if m:
                counters[m.group(1)] = int(m.group(2))
        parsed_count = counters.get("PARSED", 0)
        malformed_count = counters.get("MALFORMED", 0)
        map_input = counters.get("Mapinputrecords", -1)
        if parsed_count + malformed_count != len(lines) or map_input != len(lines):
            raise RuntimeError(
                f"MapReduce batch {batch_id}: counters PARSED={parsed_count} "
                f"MALFORMED={malformed_count} 'Map input records'={map_input} do not add up "
                f"to the {len(lines)} lines sent (a line was split in transport: Hadoop also "
                f"ends a record at a lone carriage return)."
            )

        # 3. Up to 5 malformed samples (line_no, raw_line).
        samples: list[tuple[int, str]] = []
        if malformed_count:
            proc = hc.run(["bash", DRIVER, "samples", str(run_id), str(batch_id)])
            rows = [r for r in proc.stdout.split("\n") if r.startswith("M\t")]
            for r in rows[:5]:
                _tag, line_no, raw = r.split("\t", 2)
                samples.append((int(line_no), raw))
            samples.sort()

        # 4. The raw copy is no longer needed.
        self._driver("drop_raw", run_id, batch_id)

        return BatchStats(
            record_count=len(lines),
            parsed_count=parsed_count,
            malformed_count=malformed_count,
            malformed_samples=samples,
        )

    def _query(self, query: str, run_id: int) -> tuple[list[list[str]], float]:
        t0 = time.perf_counter()
        rows = self._driver(query, run_id).get("ROWS", [])
        return [r.split("\t") for r in rows], time.perf_counter() - t0

    def finalize(self, run_id: int) -> FinalResult:
        r1, t1 = self._query("q1", run_id)
        q1_rows = [
            {
                "log_date": d,
                "status_code": int(s),
                "request_count": int(c),
                "total_bytes": int(b),
            }
            for d, s, c, b in r1
        ]

        r2, t2 = self._query("q2", run_id)
        q2_rows = []
        for fields in r2:
            # resource_path is the LAST field (escaped, may contain a TAB).
            rank, count, nbytes, hosts = fields[:4]
            q2_rows.append(
                {
                    "rank": int(rank),
                    "resource_path": _unesc("\t".join(fields[4:])),
                    "request_count": int(count),
                    "total_bytes": int(nbytes),
                    "distinct_host_count": int(hosts),
                }
            )

        r3, t3 = self._query("q3", run_id)
        q3_rows = [
            {
                "log_date": d,
                "log_hour": int(h),
                "error_request_count": int(e),
                "total_request_count": int(t),
                "error_rate": float(rate),
                "distinct_error_hosts": int(dh),
            }
            for d, h, e, t, rate, dh in r3
        ]

        return FinalResult(
            q1=QueryResult(query_id="q1", rows=q1_rows, runtime_sec=t1),
            q2=QueryResult(query_id="q2", rows=q2_rows, runtime_sec=t2),
            q3=QueryResult(query_id="q3", rows=q3_rows, runtime_sec=t3),
        )

    def cleanup(self, run_id: int) -> None:
        try:
            self._driver("clean", run_id)
        except Exception:
            pass
        finally:
            for stale in hc.staging_dir().glob(f"mr_run{run_id}_batch*.txt"):
                stale.unlink(missing_ok=True)
