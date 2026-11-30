#!/usr/bin/env python3
"""Query 2 (top 20 resources) as two chained MapReduce jobs.

Job A  "pairs"   (distinct hosts without holding host sets in memory)
  map      parsed record  -> key (esc(resource_path), host)   value (1, bytes)
  combine  = reduce
  reduce   one output row per distinct (resource_path, host): count, bytes

Job B  "top"     (single reducer)
  map      pair row       -> key esc(resource_path)           value (count, bytes)
  reduce   per resource_path: request_count = sum, total_bytes = sum,
           distinct_host_count = number of pair rows; keep the best 20 by
           (request_count DESC, resource_path ASC) and write them with their rank.

resource_path is compared decoded, as a Python str: code-point order, which equals the
UTF-8 byte order the specification asks for.
"""

import heapq
import os
import sys

# Hadoop ships common.py next to this script in the task's working directory; Python puts
# the directory of the *resolved* script symlink on sys.path, so add the working directory.
sys.path.insert(0, os.getcwd())
from common import emit, esc, grouped, parsed_records, records, unesc

TOP_N = 20


def pairs_mapper() -> None:
    for f in parsed_records():
        host, nbytes, path = f[1], f[8], f[9]
        emit(esc(path), host, 1, nbytes)


def pairs_reducer() -> None:  # also the combiner of job A
    for (path_esc, host), values in grouped(2):
        emit(path_esc, host, sum(int(v[0]) for v in values), sum(int(v[1]) for v in values))


def top_mapper() -> None:
    for line in records():
        path_esc, _host, count, nbytes = line.split("\t")
        emit(path_esc, count, nbytes)


class _Desc:
    """Wraps a path so that heapq (a min-heap) keeps the 20 best rows.

    "Better" = higher request_count, then smaller path. The heap root must be the WORST of
    the kept rows, so the ordering here is reversed on the path.
    """

    __slots__ = ("path",)

    def __init__(self, path: str) -> None:
        self.path = path

    def __lt__(self, other: "_Desc") -> bool:
        return self.path > other.path

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _Desc) and self.path == other.path


def top_reducer() -> None:
    heap: list = []  # entries (request_count, _Desc(path), total_bytes, distinct_hosts)
    for (path_esc,), values in grouped(1):
        path = unesc(path_esc)
        count = sum(int(v[0]) for v in values)
        nbytes = sum(int(v[1]) for v in values)
        hosts = len(values)  # one pair row per distinct host
        entry = (count, _Desc(path), nbytes, hosts)
        if len(heap) < TOP_N:
            heapq.heappush(heap, entry)
        elif entry[:2] > heap[0][:2]:
            heapq.heapreplace(heap, entry)
    best = sorted(heap, key=lambda e: (-e[0], e[1].path))
    for rank, (count, path, nbytes, hosts) in enumerate(best, start=1):
        # resource_path last and escaped: it is the only field that may contain a TAB.
        emit(rank, count, nbytes, hosts, esc(path.path))


if __name__ == "__main__":
    {
        "pairs_map": pairs_mapper,
        "pairs_reduce": pairs_reducer,
        "top_map": top_mapper,
        "top_reduce": top_reducer,
    }[sys.argv[1]]()
