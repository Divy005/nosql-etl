"""Unit tests for the MapReduce streaming jobs, without Hadoop.

Hadoop Streaming is "mapper | sort by key | reducer". These tests run exactly that, with the
shuffle key widths read from driver.sh and Hadoop's key-only sort, using the real job scripts
(pipelines/mapreduce/jobs/*.py) on spec/test.log, batched as the engine does it (batches of
7, raw Latin-1 bytes, "<line_no>TAB" framing), and compare with spec/expected/. The full
engine on Hadoop is covered by test_contract.py --engine mapreduce.
"""

import csv
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

from controller.batcher import read_batches
from pipelines.mapreduce.engine import _unesc

ROOT = Path(__file__).resolve().parent.parent
JOBS = ROOT / "pipelines" / "mapreduce" / "jobs"
SPEC = ROOT / "spec"


def _run(args: list[str], data: bytes) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, *args], input=data, capture_output=True, check=True, cwd=JOBS
    )


def _key_widths() -> dict[str, int]:
    """Shuffle key width of every job, as driver.sh passes it to Hadoop.

    driver.sh sets stream.num.map.output.key.fields AND stream.num.reduce.output.key.fields
    (which also re-keys the combiner's output) to this value.
    """
    text = (JOBS / "driver.sh").read_text(encoding="utf-8")
    assert '-D "stream.num.reduce.output.key.fields=$keys"' in text
    return {m.group(1): int(m.group(2)) for m in re.finditer(r"streaming (\S+) (\d+) ", text)}


KEYS = _key_widths()


def _sort(data: bytes, key_fields: int) -> bytes:
    """Hadoop's shuffle: sort by the first ``key_fields`` fields ONLY.

    Value order within a key is undefined in Hadoop, so the input is reversed first: a
    reducer that relied on value order, or a key narrower than its grouping, would see a
    group's rows interleaved, as on a real cluster.
    """
    lines = data.splitlines(keepends=True)[::-1]
    return b"".join(sorted(lines, key=lambda line: line.split(b"\t")[:key_fields]))


def _job(data: bytes, script: str, m: str, r: str, job: str, combine: bool = True) -> bytes:
    k = KEYS[job]
    out = _sort(_run([script, m], data).stdout, k)
    if combine:
        # The combiner runs on sorted map output; its output is re-keyed and shuffled again.
        out = _sort(_run([script, r], out).stdout, k)
    return _run([script, r], out).stdout


@pytest.fixture(scope="module")
def parse_output() -> tuple[bytes, dict[str, int]]:
    parsed = b""
    counters = {"PARSED": 0, "MALFORMED": 0}
    for _bid, first, lines in read_batches([SPEC / "test.log"], 7):
        raw = b"".join(
            f"{first + i}\t".encode() + line.encode("latin-1") + b"\n"
            for i, line in enumerate(lines)
        )
        proc = _run(["parse.py"], raw)
        parsed += proc.stdout
        for m in re.finditer(rb"reporter:counter:NASA_ETL,(\w+),(\d+)", proc.stderr):
            counters[m.group(1).decode()] += int(m.group(2))
    return parsed, counters


def _expected(name: str) -> list[dict]:
    with open(SPEC / "expected" / f"{name}.csv", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_parse_counters(parse_output):
    _, counters = parse_output
    exp = json.loads((SPEC / "expected" / "expected_counts.json").read_text())
    assert counters["PARSED"] == exp["parsed"]
    assert counters["MALFORMED"] == exp["malformed"]


def test_parse_keeps_every_line(parse_output):
    out, _ = parse_output
    tags = [line[:2] for line in out.decode("utf-8").splitlines()]
    assert len(tags) == sum(1 for _ in open(SPEC / "test.log", "rb"))
    assert set(tags) <= {"P\t", "M\t"}


def test_q1(parse_output):
    out = _job(parse_output[0], "q1.py", "map", "reduce", "q1").decode()
    got = [line.split("\t") for line in out.splitlines()]
    exp = [
        [r["log_date"], r["status_code"], r["request_count"], r["total_bytes"]]
        for r in _expected("q1")
    ]
    assert got == exp


def test_q2(parse_output):
    pairs = _job(parse_output[0], "q2.py", "pairs_map", "pairs_reduce", "q2-pairs")
    out = _job(pairs, "q2.py", "top_map", "top_reduce", "q2-top", combine=False).decode()
    got = []
    for line in out.splitlines():
        rank, count, nbytes, hosts, path = line.split("\t", 4)
        got.append([rank, _unesc(path), count, nbytes, hosts])
    exp = [
        [
            r["rank"],
            r["resource_path"],
            r["request_count"],
            r["total_bytes"],
            r["distinct_host_count"],
        ]
        for r in _expected("q2")
    ]
    assert got == exp


def test_q3(parse_output):
    hours = _job(parse_output[0], "q3.py", "hourhost_map", "hourhost_reduce", "q3-hourhost")
    out = _job(hours, "q3.py", "hour_map", "hour_reduce", "q3-hour", combine=False).decode()
    got = [line.split("\t") for line in out.splitlines()]
    exp = _expected("q3")
    assert len(got) == len(exp)
    for g, e in zip(got, exp, strict=True):
        assert g[0] == e["log_date"]
        assert int(g[1]) == int(e["log_hour"])
        assert int(g[2]) == int(e["error_request_count"])
        assert int(g[3]) == int(e["total_request_count"])
        assert float(g[4]) == float(e["error_rate"])
        assert int(g[5]) == int(e["distinct_error_hosts"])


def test_escape_round_trip():
    sys.path.insert(0, str(JOBS))
    try:
        from common import esc, unesc
    finally:
        sys.path.remove(str(JOBS))
    for s in ["/a\tb", "/x\\t", "\\\\", "", "/plain", "/tab\t\\end\\"]:
        assert unesc(esc(s)) == s
        assert _unesc(esc(s)) == s
        assert "\t" not in esc(s)


def test_parse_regexes_match_spec():
    spec = (SPEC / "parsing_spec.md").read_text(encoding="utf-8")
    blocks = re.findall(r"```regex\n(.*?)\n```", spec, re.S)
    sys.path.insert(0, str(JOBS))
    try:
        import parse
    finally:
        sys.path.remove(str(JOBS))
    assert parse.LINE_REGEX.pattern == blocks[0]
    assert parse.REQUEST_REGEX.pattern == blocks[1]
