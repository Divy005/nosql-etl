#!/usr/bin/env bash
# Pig pipeline driver, run INSIDE the hadoop-client container by the engine
# (pipelines/pig/engine.py) through "docker exec". All data processing is in the .pig
# scripts next to this file; Pig compiles them to MapReduce jobs (LocalJobRunner, HDFS).
#
#   driver.sh setup  RUN                       fresh HDFS folder for the run
#   driver.sh parse  RUN BATCH STAGED_FILE     parse.pig on one batch (one Pig JVM)
#   driver.sh q1|q2|q3 RUN                     the query script, prints its rows
#   driver.sh clean  RUN                       remove the run's HDFS folder
#
# Output for the engine is on stdout in sections "##SECTION:NAME" (Pig logs go to stderr).
set -euo pipefail

SCRIPTS=/etl/pig
BASE="${HDFS_BASE_DIR:-/nasa_etl}/pig"
cmd="$1"
run="$2"
RUN_DIR="$BASE/run$run"

pig_run() {
    # -x mapreduce with mapreduce.framework.name=local: LocalJobRunner on HDFS.
    # -l: Pig's own log file goes to /tmp, not the working directory.
    pig -x mapreduce -l /tmp -f "$@"
}

case "$cmd" in
setup)
    hadoop fs -rm -r -f -skipTrash "$RUN_DIR" >/dev/null 2>&1 || true
    hadoop fs -mkdir -p "$RUN_DIR/raw" "$RUN_DIR/parsed" "$RUN_DIR/malformed" "$RUN_DIR/counts"
    ;;
parse)
    batch="$3"
    staged="$4"
    pig_run "$SCRIPTS/parse.pig" \
        -param "JOBNAME=nasa-pig-run$run-parse-batch$batch" \
        -param "STAGED=$staged" \
        -param "RAW=$RUN_DIR/raw/batch$batch.txt" \
        -param "PARSED=$RUN_DIR/parsed/batch$batch" \
        -param "MALFORMED=$RUN_DIR/malformed/batch$batch" \
        -param "COUNTS=$RUN_DIR/counts/batch$batch"
    ;;
q1|q2|q3)
    out="$RUN_DIR/$cmd"
    hadoop fs -rm -r -f -skipTrash "$out" >/dev/null 2>&1 || true
    pig_run "$SCRIPTS/$cmd.pig" \
        -param "JOBNAME=nasa-pig-run$run-$cmd" \
        -param "PARSED=$RUN_DIR/parsed/batch*" \
        -param "OUT=$out"
    ;;
clean)
    # A stopped run (UI "Stop run", Ctrl+C) can leave this run's job running in the container:
    # its JVM command line carries the job name "nasa-pig-run<id>-...". Stop it first.
    pkill -f "nasa-pig-run$run-" >/dev/null 2>&1 || true
    hadoop fs -rm -r -f -skipTrash "$RUN_DIR" >/dev/null 2>&1 || true
    ;;
*)
    echo "unknown command: $cmd" >&2
    exit 2
    ;;
esac
