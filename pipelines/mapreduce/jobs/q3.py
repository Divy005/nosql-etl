#!/usr/bin/env python3
"""Query 3 (hourly error analysis) as two chained MapReduce jobs. Error = 400..599.

Job A  "hourhost"
  map      parsed record -> key (log_date, log_hour, error_host)  value (1, is_error)
           error_host = host for an error request, "" otherwise (hosts are never empty),
           so all non-error requests of an hour share ONE key: the shuffle carries about
           one key per hour plus one per (hour, error host).
  combine  = reduce
  reduce   key -> (total, errors)

Job B  "hour"    (single reducer, output ordered by date and hour)
  map      row -> key (log_date, log_hour)  value (total, errors, 1 if error_host else 0)
  reduce   error_request_count, total_request_count, distinct_error_hosts and
           error_rate = round_half_away_from_zero(errors / total, 4) computed with
           integers: k = (errors * 20000 + total) // (2 * total), rate = k / 10000.

log_hour travels zero-padded ("00".."23") so text order = numeric order.
"""

import os
import sys

# Hadoop ships common.py next to this script in the task's working directory; Python puts
# the directory of the *resolved* script symlink on sys.path, so add the working directory.
sys.path.insert(0, os.getcwd())
from common import emit, grouped, is_error, parsed_records, records


def hourhost_mapper() -> None:
    for f in parsed_records():
        host, log_date, log_hour, status = f[1], f[3], int(f[4]), int(f[7])
        err = is_error(status)
        emit(log_date, f"{log_hour:02d}", host if err else "", 1, 1 if err else 0)


def hourhost_reducer() -> None:  # also the combiner of job A
    for (log_date, hh, err_host), values in grouped(3):
        emit(
            log_date,
            hh,
            err_host,
            sum(int(v[0]) for v in values),
            sum(int(v[1]) for v in values),
        )


def hour_mapper() -> None:
    for line in records():
        log_date, hh, err_host, total, errors = line.split("\t")
        emit(log_date, hh, total, errors, 1 if err_host else 0)


def hour_reducer() -> None:
    for (log_date, hh), values in grouped(2):
        total = sum(int(v[0]) for v in values)
        errors = sum(int(v[1]) for v in values)
        hosts = sum(int(v[2]) for v in values)
        k = (errors * 20000 + total) // (2 * total)  # exact half-away-from-zero, 4 places
        rate = f"{k // 10000}.{k % 10000:04d}"
        emit(log_date, int(hh), errors, total, rate, hosts)


if __name__ == "__main__":
    {
        "hourhost_map": hourhost_mapper,
        "hourhost_reduce": hourhost_reducer,
        "hour_map": hour_mapper,
        "hour_reduce": hour_reducer,
    }[sys.argv[1]]()
