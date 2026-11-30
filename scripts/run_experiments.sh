#!/usr/bin/env bash
# Four-engine experiment: every pipeline on the full NASA data at the same batch sizes,
# one after another on the same machine, then the equivalence check and the runtime table.
#
#   bash scripts/run_experiments.sh                      # default: 100000 50000 500000
#   bash scripts/run_experiments.sh 100000               # one batch size
#   ENGINES="pig mapreduce" bash scripts/run_experiments.sh 100000
#
# Needs: docker compose --profile mongo --profile hadoop up -d   (all services healthy),
#        the data in data/ (bash scripts/get_data.sh) and the Python venv.
# Each run's console output goes to logs/<engine>_<batch size>.txt (git-ignored).
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PY="${PYTHON:-$ROOT/.venv/bin/python}"
[ -x "$PY" ] || PY=python
ENGINES="${ENGINES:-mongodb hive pig mapreduce}"
BATCH_SIZES="${*:-100000 50000 500000}"
mkdir -p logs
export PYTHONUNBUFFERED=1  # live progress in the log files

for bs in $BATCH_SIZES; do
    for engine in $ENGINES; do
        log="logs/${engine}_${bs}.txt"
        echo "=== $(date '+%F %T')  $engine  batch size $bs  -> $log"
        if "$PY" -m controller.main --pipeline "$engine" --batch-size "$bs" >"$log" 2>&1; then
            grep -E "Run ID|Total Runtime|Ingest|Aggregate|Load|Malformed Records" "$log" |
                sed 's/^/    /'
        else
            echo "    FAILED (see $log)"
            tail -5 "$log" | sed 's/^/    /'
        fi
    done
done

echo
echo "=== Equivalence: every pipeline against MongoDB (latest full-data runs)"
"$PY" compare.py --engine all
echo
echo "=== Runtimes"
"$PY" report.py --compare
