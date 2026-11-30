"""Apache Pig pipeline engine (Contract 1): Pig Latin does all parsing and querying.

Python's only jobs (Hard Rule 3): stage the raw lines of a batch in a file the
hadoop-client container can read, start ``scripts/driver.sh`` there, and read counts, up to
5 malformed samples and the final query rows back. Parsing, cleaning, grouping and
aggregation are in the Pig Latin scripts under ``scripts/``, which Pig compiles to
MapReduce jobs on HDFS.

Flow per run::

    setup()          fresh HDFS folder /nasa_etl/pig/run<id>/
    process_batch()  write lines -> parse.pig: fs -put (HDFS), REGEX_EXTRACT_ALL parsing,
                     SPLIT into parsed (BinStorage) / malformed, counts -> read back
    finalize()       q1.pig, q2.pig, q3.pig over every batch of the run (each timed)
    cleanup()        remove the run's HDFS folder (unless --keep-data)
"""

from __future__ import annotations

import time

from pipelines import hadoop_client as hc
from pipelines.base import BatchStats, Engine, FinalResult, QueryResult

DRIVER = "/etl/pig/driver.sh"


class PigEngine(Engine):
    """Apache Pig (Pig Latin compiled to MapReduce on HDFS) implementation."""

    name = "pig"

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

        # 1. Raw lines -> UTF-8 text file in the folder shared with the container (Pig's
        #    TextLoader reads UTF-8; the Latin-1 characters survive the round trip). Each line
        #    gets a "<line_no><TAB>" prefix (framing only) so malformed lines keep their number.
        staged = hc.staging_dir() / f"pig_run{run_id}_batch{batch_id}.txt"
        with open(staged, "w", encoding="utf-8", newline="\n") as f:
            f.writelines(f"{first_line_no + i}\t{line}\n" for i, line in enumerate(lines))
        try:
            # 2. parse.pig: put into HDFS, parse, store parsed/malformed/counts, print them.
            out = self._driver("parse", run_id, batch_id, f"{hc.staging_mount()}/{staged.name}")
        finally:
            staged.unlink(missing_ok=True)

        counts = {}
        for row in out.get("COUNTS", []):
            ok, n = row.split("\t")
            counts[int(ok)] = int(n)
        parsed_count = counts.get(1, 0)
        malformed_count = counts.get(0, 0)
        if parsed_count + malformed_count != len(lines):
            raise RuntimeError(
                f"Pig batch {batch_id}: parsed ({parsed_count}) + malformed ({malformed_count}) "
                f"!= lines sent ({len(lines)}). A line was split or lost in transport "
                "(Hadoop also ends a record at a lone carriage return)."
            )

        # 3. Up to 5 malformed samples (line_no, raw_line), lowest line numbers first.
        samples = []
        for row in out.get("MALFORMED", []):
            line_no, raw = row.split("\t", 1)
            samples.append((int(line_no), raw))
        samples = sorted(samples)[:5]

        return BatchStats(
            record_count=len(lines),
            parsed_count=parsed_count,
            malformed_count=malformed_count,
            malformed_samples=samples,
        )

    def _query(self, query: str, run_id: int) -> tuple[list[str], float]:
        t0 = time.perf_counter()
        rows = self._driver(query, run_id).get("ROWS", [])
        return rows, time.perf_counter() - t0

    def finalize(self, run_id: int) -> FinalResult:
        r1, t1 = self._query("q1", run_id)
        q1_rows = []
        for row in r1:
            d, s, c, b = row.split("\t")
            q1_rows.append(
                {
                    "log_date": d,
                    "status_code": int(s),
                    "request_count": int(c),
                    "total_bytes": int(b),
                }
            )

        r2, t2 = self._query("q2", run_id)
        q2_rows = []
        for rank, row in enumerate(r2, start=1):
            # resource_path is the LAST field: it may contain a TAB itself.
            c, b, h, path = row.split("\t", 3)
            q2_rows.append(
                {
                    "rank": rank,
                    "resource_path": path,
                    "request_count": int(c),
                    "total_bytes": int(b),
                    "distinct_host_count": int(h),
                }
            )

        r3, t3 = self._query("q3", run_id)
        q3_rows = []
        for row in r3:
            d, h, e, t, rate, dh = row.split("\t")
            q3_rows.append(
                {
                    "log_date": d,
                    "log_hour": int(h),
                    "error_request_count": int(e),
                    "total_request_count": int(t),
                    "error_rate": float(rate),
                    "distinct_error_hosts": int(dh),
                }
            )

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
            for stale in hc.staging_dir().glob(f"pig_run{run_id}_batch*.txt"):
                stale.unlink(missing_ok=True)
