#!/usr/bin/env python3
"""MapReduce parse job (map-only, Hadoop Streaming): one raw batch -> tagged records.

Input  (one HDFS file per batch, raw bytes of the original log + framing):
    <line_no> TAB <raw log line, original Latin-1 bytes>
Output (UTF-8 text, one record per input line, never dropped):
    P TAB line_no TAB host TAB timestamp TAB log_date TAB log_hour TAB http_method
      TAB protocol_version TAB status_code TAB bytes_transferred TAB resource_path
    M TAB line_no TAB raw_line

``resource_path`` and ``raw_line`` are the only fields that may contain a TAB, so they are
always the LAST field and readers split with a max-split. Every other field is ``\\S+`` or
numeric by construction.

Counters (group ``NASA_ETL``): ``PARSED`` and ``MALFORMED``, incremented once per task at
the end (one stderr line per task instead of one per record). The engine reads them from
the job's console output and checks PARSED + MALFORMED == lines sent.

Parsing rules: spec/parsing_spec.md, byte for byte. Python's ``re`` with ``re.ASCII``
(``\\s \\S \\d`` are ASCII classes, as in Java and PCRE) and ``fullmatch`` (whole line).
"""

import re
import sys

LINE_REGEX = re.compile(
    r"^(\S+) \S+ \S+ \[(\d{2})/([A-Za-z]{3})/(\d{4}):(\d{2}):(\d{2}):(\d{2}) ([+-]\d{4})\] "
    r'"(.*)" (\d{3}) (\d+|-)\s*$',
    re.ASCII,
)
REQUEST_REGEX = re.compile(r"^(\S+)\s+(.*?)(?:\s+(HTTP/\S+))?\s*$", re.ASCII)

MONTHS = {
    "Jan": "01",
    "Feb": "02",
    "Mar": "03",
    "Apr": "04",
    "May": "05",
    "Jun": "06",
    "Jul": "07",
    "Aug": "08",
    "Sep": "09",
    "Oct": "10",
    "Nov": "11",
    "Dec": "12",
}


def parse(line: str) -> tuple | None:
    """Return the 9 structured fields of a log line, or None when it is malformed."""
    m = LINE_REGEX.fullmatch(line)
    if m is None:
        return None
    host, dd, mon, yyyy, hh, mi, ss, _tz, request, status, nbytes = m.groups()
    month = MONTHS.get(mon)
    if month is None:  # case-sensitive Jan..Dec, anything else is malformed
        return None
    log_date = f"{yyyy}-{month}-{dd}"
    timestamp = f"{log_date} {hh}:{mi}:{ss}"
    r = REQUEST_REGEX.fullmatch(request)
    if r is None:  # e.g. an empty request "": parsed, but method/path/protocol are ""
        method = path = protocol = ""
    else:
        method, path, protocol = r.group(1), r.group(2), r.group(3) or ""
    bytes_transferred = 0 if nbytes == "-" else int(nbytes)
    return (
        host,
        timestamp,
        log_date,
        str(int(hh)),
        method,
        protocol,
        str(int(status)),
        str(bytes_transferred),
        path,
    )


def main() -> None:
    out = sys.stdout.buffer
    parsed = malformed = 0
    for raw in sys.stdin.buffer:
        # Hadoop Streaming hands over one record per line; strip exactly the "\n" it adds.
        if raw.endswith(b"\n"):
            raw = raw[:-1]
        line_no, _, body = raw.partition(b"\t")
        line = body.decode("latin-1")  # the original bytes of the log line
        line_no_s = line_no.decode("ascii")
        fields = parse(line)
        if fields is None:
            malformed += 1
            out.write(("M\t" + line_no_s + "\t" + line + "\n").encode("utf-8"))
        else:
            parsed += 1
            out.write(("P\t" + line_no_s + "\t" + "\t".join(fields) + "\n").encode("utf-8"))
    out.flush()
    sys.stderr.write(f"reporter:counter:NASA_ETL,PARSED,{parsed}\n")
    sys.stderr.write(f"reporter:counter:NASA_ETL,MALFORMED,{malformed}\n")
    sys.stderr.flush()


if __name__ == "__main__":
    main()
