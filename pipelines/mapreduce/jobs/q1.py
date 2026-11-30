#!/usr/bin/env python3
"""Query 1 (daily traffic summary) as one MapReduce job.

map      parsed record      -> key (log_date, status_code)   value (1, bytes)
combine  = reduce (same record shape in and out, sums are associative)
reduce   (log_date, status_code) -> request_count = sum(count), total_bytes = sum(bytes)

Run with ``stream.num.map.output.key.fields=2`` and a single reducer, so the output is
ordered by (log_date, status_code) (status codes are always 3 digits, so text order works).
"""

import os
import sys

# Hadoop ships common.py next to this script in the task's working directory; Python puts
# the directory of the *resolved* script symlink on sys.path, so add the working directory.
sys.path.insert(0, os.getcwd())
from common import emit, grouped, parsed_records


def mapper() -> None:
    for f in parsed_records():
        log_date, status, nbytes = f[3], f[7], f[8]
        emit(log_date, status, 1, nbytes)


def reducer() -> None:
    for (log_date, status), values in grouped(2):
        count = sum(int(v[0]) for v in values)
        total = sum(int(v[1]) for v in values)
        emit(log_date, status, count, total)


if __name__ == "__main__":
    {"map": mapper, "reduce": reducer}[sys.argv[1]]()
