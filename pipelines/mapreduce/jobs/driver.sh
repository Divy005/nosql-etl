#!/usr/bin/env bash
# MapReduce pipeline driver, run INSIDE the hadoop-client container by the engine
# (pipelines/mapreduce/engine.py) through "docker exec". Every data step is a Hadoop
# Streaming job; this script only moves files in HDFS and starts the jobs.
#
#   driver.sh setup  RUN                       fresh HDFS folder for the run
#   driver.sh parse  RUN BATCH STAGED_FILE     put the batch into HDFS + map-only parse job
#   driver.sh q1|q2|q3 RUN                     the query's job chain, then print the result
#   driver.sh clean  RUN                       remove the run's HDFS folder
#
# Output for the engine is on stdout in sections "##SECTION:NAME" (Hadoop logs go to stderr).
set -euo pipefail

JOBS=/etl/mapreduce
BASE="${HDFS_BASE_DIR:-/nasa_etl}/mapreduce"
STREAMING=$(ls "$HADOOP_HOME"/share/hadoop/tools/lib/hadoop-streaming-*.jar | head -n 1)

cmd="$1"
run="$2"
RUN_DIR="$BASE/run$run"

# streaming JOB_NAME KEY_FIELDS REDUCERS INPUT OUTPUT SCRIPT MAP_ARG [REDUCE_ARG [COMBINER]]
streaming() {
    local name="$1" keys="$2" reducers="$3" input="$4" output="$5" script="$6"
    local map_arg="$7" reduce_arg="${8:-}" combine="${9:-}"
    local args=(
        -D "mapreduce.job.name=nasa-mr-run$run-$name"
        -D "mapreduce.job.reduces=$reducers"
        -D "stream.num.map.output.key.fields=$keys"
        # The COMBINER's output is split into key/value with the reduce-side setting
        # (default: 1 field). Without this the shuffle key after the combiner would be only
        # the first field and the reducer would see one group's rows interleaved.
        -D "stream.num.reduce.output.key.fields=$keys"
        -files "$JOBS/$script,$JOBS/common.py"
        -input "$input" -output "$output"
        -mapper "python3 $script $map_arg"
    )
    if [ "$reducers" -gt 0 ]; then
        args+=(-reducer "python3 $script $reduce_arg")
        if [ -n "$combine" ]; then
            args+=(-combiner "python3 $script $reduce_arg")
        fi
    fi
    hadoop fs -rm -r -f -skipTrash "$output" >/dev/null 2>&1 || true
    hadoop jar "$STREAMING" "${args[@]}"
}

case "$cmd" in
setup)
    hadoop fs -rm -r -f -skipTrash "$RUN_DIR" >/dev/null 2>&1 || true
    hadoop fs -mkdir -p "$RUN_DIR/raw" "$RUN_DIR/parsed"
    ;;

parse)
    batch="$3"
    staged="$4"
    raw="$RUN_DIR/raw/batch$batch.txt"
    out="$RUN_DIR/parsed/batch$batch"
    log=$(mktemp)
    # 1. Load: the raw batch file into HDFS.
    hadoop fs -put -f "$staged" "$raw"
    # 2. Transform: map-only streaming job, parsed + malformed records, counters.
    if ! hadoop jar "$STREAMING" \
        -D "mapreduce.job.name=nasa-mr-run$run-parse-batch$batch" \
        -D mapreduce.job.reduces=0 \
        -files "$JOBS/parse.py" \
        -input "$raw" -output "$out" \
        -mapper "python3 parse.py" 2>"$log"; then
        cat "$log" >&2
        exit 1
    fi
    # 3. Counters of the job (NASA_ETL.PARSED / MALFORMED and Map input records).
    echo "##SECTION:COUNTERS"
    grep -E '^[[:space:]]+(PARSED|MALFORMED|Map input records)=' "$log" | tr -d '[:blank:]' || true
    rm -f "$log"
    ;;

samples)
    # Up to 5 malformed lines of a batch (called only when the counter says there are some).
    batch="$3"
    set +o pipefail
    hadoop fs -cat "$RUN_DIR/parsed/batch$batch/part-*" | grep -m 5 '^M' || true
    ;;

drop_raw)
    batch="$3"
    hadoop fs -rm -f -skipTrash "$RUN_DIR/raw/batch$batch.txt" >/dev/null
    ;;

q1)
    streaming q1 2 1 "$RUN_DIR/parsed/batch*" "$RUN_DIR/q1" q1.py map reduce combine
    echo "##SECTION:ROWS"
    hadoop fs -cat "$RUN_DIR/q1/part-*"
    ;;

q2)
    streaming q2-pairs 2 1 "$RUN_DIR/parsed/batch*" "$RUN_DIR/q2_pairs" \
        q2.py pairs_map pairs_reduce combine
    streaming q2-top 1 1 "$RUN_DIR/q2_pairs" "$RUN_DIR/q2" q2.py top_map top_reduce
    echo "##SECTION:ROWS"
    hadoop fs -cat "$RUN_DIR/q2/part-*"
    ;;

q3)
    streaming q3-hourhost 3 1 "$RUN_DIR/parsed/batch*" "$RUN_DIR/q3_hourhost" \
        q3.py hourhost_map hourhost_reduce combine
    streaming q3-hour 2 1 "$RUN_DIR/q3_hourhost" "$RUN_DIR/q3" q3.py hour_map hour_reduce
    echo "##SECTION:ROWS"
    hadoop fs -cat "$RUN_DIR/q3/part-*"
    ;;

clean)
    # A stopped run (UI "Stop run", Ctrl+C) can leave this run's job running in the container:
    # its JVM command line carries the job name "nasa-mr-run<id>-...". Stop it first.
    pkill -f "nasa-mr-run$run-" >/dev/null 2>&1 || true
    hadoop fs -rm -r -f -skipTrash "$RUN_DIR" >/dev/null 2>&1 || true
    ;;

*)
    echo "unknown command: $cmd" >&2
    exit 2
    ;;
esac
