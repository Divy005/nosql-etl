"""Helpers shared by the streaming mappers/reducers (shipped to every task with -files).

Records are UTF-8 text lines of TAB-separated fields. ``resource_path`` is the only value
that can contain TAB or backslash; when it has to be part of a shuffle KEY it is escaped
with :func:`esc` (injective, so grouping is unchanged) and decoded with :func:`unesc`.
"""

import sys
from collections.abc import Iterator


def records() -> Iterator[str]:
    """Input lines of the task (UTF-8), without the trailing newline."""
    for raw in sys.stdin.buffer:
        yield raw.decode("utf-8").rstrip("\n")


def emit(*fields: object) -> None:
    sys.stdout.buffer.write(("\t".join(str(f) for f in fields) + "\n").encode("utf-8"))


def parsed_records() -> Iterator[list[str]]:
    """Parsed records of the parse job, fields in output order (malformed 'M' lines skipped).

    Returns [line_no, host, timestamp, log_date, log_hour, http_method, protocol_version,
    status_code, bytes_transferred, resource_path].
    """
    for line in records():
        if line.startswith("P\t"):
            yield line[2:].split("\t", 9)


def esc(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\t", "\\t")


def unesc(text: str) -> str:
    out = []
    i = 0
    while i < len(text):
        c = text[i]
        if c == "\\" and i + 1 < len(text):
            nxt = text[i + 1]
            out.append("\t" if nxt == "t" else nxt)
            i += 2
        else:
            out.append(c)
            i += 1
    return "".join(out)


def is_error(status_code: int) -> bool:
    return 400 <= status_code <= 599


def grouped(n_key_fields: int) -> Iterator[tuple[tuple[str, ...], list[list[str]]]]:
    """Reducer input grouped by the first ``n_key_fields`` fields (input is sorted by key)."""
    current: tuple[str, ...] | None = None
    values: list[list[str]] = []
    for line in records():
        parts = line.split("\t")
        key = tuple(parts[:n_key_fields])
        if key != current:
            if current is not None:
                yield current, values
            current, values = key, []
        values.append(parts[n_key_fields:])
    if current is not None:
        yield current, values
