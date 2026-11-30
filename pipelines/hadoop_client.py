"""Shared helper for the two Hadoop-client engines (Pig and MapReduce).

Both engines run their jobs inside the ``hadoop-client`` container of the compose profile
``hadoop`` (Hadoop 2.7.4 + Pig 0.17.0 + Python 3, see ``docker/hadoop-client``). Python on
the host only does three things, exactly like the Hive engine:

1. writes the raw lines of a batch to a staging folder that is mounted into the container,
2. starts a driver shell script inside the container (``docker exec``) which copies the
   batch into HDFS and runs the Pig script / MapReduce jobs on it,
3. reads the small outputs back (counts, up to 5 malformed samples, the final query rows).

Settings (environment / ``.env``):
``HADOOP_CLIENT_CONTAINER`` (default ``nosql_hadoop_client``), ``HADOOP_STAGING_DIR``
(host folder, default ``.hadoop_staging``) and ``HADOOP_STAGING_MOUNT`` (where it appears in
the container, default ``/staging``). HDFS paths (``/nasa_etl/<engine>/run<id>/``) are set
by the driver scripts.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import controller.config  # noqa: F401  (loads .env before the os.getenv calls below)

_PROJECT_ROOT = Path(__file__).resolve().parents[1]


def container_name() -> str:
    return os.getenv("HADOOP_CLIENT_CONTAINER", "nosql_hadoop_client")


def staging_dir() -> Path:
    path = Path(os.getenv("HADOOP_STAGING_DIR", ".hadoop_staging"))
    return path if path.is_absolute() else _PROJECT_ROOT / path


def staging_mount() -> str:
    return os.getenv("HADOOP_STAGING_MOUNT", "/staging").rstrip("/")


SECTION_MARKER = "##SECTION:"


class HadoopClientError(RuntimeError):
    """A command inside the hadoop-client container failed."""


def run(args: list[str], timeout_sec: float | None = None) -> subprocess.CompletedProcess:
    """Run ``args`` inside the hadoop-client container and return the finished process.

    stdout and stderr are captured as UTF-8 text. Raises ``HadoopClientError`` with the
    tail of stderr when the command exits with a non-zero status.
    """
    cmd = ["docker", "exec", container_name(), *args]
    proc = subprocess.run(
        cmd,
        capture_output=True,
        timeout=timeout_sec,
        check=False,
    )
    out = proc.stdout.decode("utf-8", errors="strict")
    err = proc.stderr.decode("utf-8", errors="replace")
    result = subprocess.CompletedProcess(cmd, proc.returncode, out, err)
    if proc.returncode != 0:
        tail = "\n".join(err.strip().splitlines()[-40:])
        raise HadoopClientError(
            f"command failed in container {container_name()} "
            f"(exit {proc.returncode}): {' '.join(args)}\n{tail}"
        )
    return result


def is_available() -> bool:
    """True when docker is installed, the container runs and HDFS answers."""
    if shutil.which("docker") is None:
        return False
    try:
        run(["hdfs", "dfs", "-test", "-d", "/"], timeout_sec=60)
        return True
    except (HadoopClientError, subprocess.TimeoutExpired, OSError):
        return False


def split_sections(stdout: str) -> dict[str, list[str]]:
    """Split driver output into sections introduced by lines ``##SECTION:NAME``.

    The driver scripts print e.g. ``##SECTION:COUNTERS`` followed by the counter rows and
    ``##SECTION:ROWS`` followed by the result rows. Lines before the first marker are ignored.
    """
    sections: dict[str, list[str]] = {}
    current: list[str] | None = None
    for line in stdout.split("\n"):
        if line.startswith(SECTION_MARKER):
            current = sections.setdefault(line[len(SECTION_MARKER) :], [])
        elif current is not None and line != "":
            current.append(line)
    return sections
