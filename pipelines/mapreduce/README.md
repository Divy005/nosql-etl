# Hadoop MapReduce Pipeline

Hadoop Streaming jobs with Python mappers and reducers, on HDFS. Every parse, filter,
group and aggregate step is a MapReduce job. The engine ([`engine.py`](engine.py)) only stages
batches, starts the driver and reads the small outputs back.

| File | What it is |
| :--- | :--- |
| [`jobs/parse.py`](jobs/parse.py) | map-only parse job (one per batch), Hadoop counters `PARSED` / `MALFORMED` |
| [`jobs/q1.py`](jobs/q1.py) | Q1: one job (map → combine → reduce) |
| [`jobs/q2.py`](jobs/q2.py) | Q2: two chained jobs, distinct (path, host) pairs → top-20 reducer |
| [`jobs/q3.py`](jobs/q3.py) | Q3: two chained jobs, (hour, error host) → per hour + exact error rate |
| [`jobs/common.py`](jobs/common.py) | record I/O, key grouping in reducers, TAB escaping of `resource_path` |
| [`jobs/driver.sh`](jobs/driver.sh) | runs inside the `hadoop-client` container: HDFS moves + `hadoop jar hadoop-streaming` |

## Where it runs

Compose profile `hadoop`, service `hadoop-client` ([`docker/hadoop-client`](../../docker/hadoop-client)):
Hadoop 2.7.4 (same version as the namenode/datanode used by Hive), Python 3, Pig 0.17.0.
`mapreduce.framework.name=local`: jobs run in the LocalJobRunner of the client JVM (up to 4
map tasks in parallel) and read and write the shared HDFS. This is the same execution mode Hive
uses inside `hive-server`, so the Hadoop-based engines are compared on equal terms.

```bash
docker compose --profile hadoop up -d            # namenode, datanode, Hive, hadoop-client
pytest tests/test_contract.py --engine mapreduce  # ~5 min (each job has a few seconds of start-up)
python -m controller.main --pipeline mapreduce --batch-size 100000
```

## Flow

```
process_batch(batch b)                                     HDFS /nasa_etl/mapreduce/run<id>/
  host:  raw bytes of the batch + "<line_no>\t" framing -> .hadoop_staging/
  ctr:   hadoop fs -put               -> raw/batch<b>.txt
         streaming job, 0 reducers    -> parsed/batch<b>/part-*     ("P\t..." or "M\t..." per line)
         counters PARSED, MALFORMED, "Map input records" -> engine checks they add up to the batch
         (only if MALFORMED > 0) first 5 "M" lines -> malformed samples
         hadoop fs -rm raw/batch<b>.txt
finalize()
  Q1  parsed/batch*  --q1 map/combine/reduce-->                          q1/
  Q2  parsed/batch*  --pairs map/combine/reduce--> q2_pairs/ --top map/reduce(1)--> q2/
  Q3  parsed/batch*  --hourhost map/combine/reduce--> q3_hourhost/ --hour map/reduce(1)--> q3/
```

## Design decisions

* **The parse job keeps every line.** Malformed lines are written as `M\tline_no\traw` next to the
  parsed `P\t...` records, so nothing is dropped. The query mappers simply skip `M` lines.
* **Counters, not a counting job.** The mapper adds its totals to the Hadoop counters
  `NASA_ETL.PARSED` / `NASA_ETL.MALFORMED` once per task, and the engine reads them from the job
  output. The built-in `Map input records` counter is checked too, which catches any line Hadoop
  split differently from our batcher (Hadoop also ends a record at a lone `\r`).
* **The batch goes in as its original bytes.** The batcher decoded Latin-1, and the engine encodes
  Latin-1 again, so HDFS holds the exact bytes of the log. The mapper decodes Latin-1 and writes
  UTF-8.
* **Python `re` with `re.ASCII` and `fullmatch`** gives the same regex semantics as the other
  engines (`\s \S \d` are ASCII classes, and the whole line must match). Unit test: the patterns
  equal `spec/parsing_spec.md` byte for byte.
* **Distinct counts without in-memory sets.** Q2 first reduces to one row per distinct
  `(resource_path, host)`, so the second job counts rows. Q3 keys stage 1 by
  `(date, hour, error_host)` with `error_host = ""` for non-errors, so the shuffle carries about
  one key per hour plus one per (hour, error host) instead of one per (hour, host).
* **Combiners everywhere they are valid** (Q1, Q2 pairs, Q3 stage 1: sums are associative and
  the record shape is the same in and out).
* **`stream.num.reduce.output.key.fields` = the key width.** Streaming splits the combiner's
  output into key and value with the *reduce-side* setting (default 1 field). Without it, the
  shuffle key after the combiner was only `log_date`, and the Q1 reducer saw one group's rows
  interleaved (13 rows instead of 9 on the test file). The contract test caught this.
* **`resource_path` is the only field that can contain a TAB**, so it is always the last field of a
  record, and it is escaped (`\\` and `\t`) when it has to be part of a shuffle key.
* **Exact error rate:** `k = (errors * 20000 + total) // (2 * total)`, `rate = k / 10000`
  (half away from zero, no floating point).
* **Top 20 in one reducer** with a 20-entry heap ordered by `(request_count DESC, path ASC)`.
  Python `str` order is code-point order, which equals the UTF-8 byte order the spec requires.

## Tests

* `tests/test_mapreduce_jobs.py`: the real mapper/reducer scripts piped as
  `map | sort | reduce` on `spec/test.log`, compared with `spec/expected/`. No Hadoop needed;
  runs in CI.
* `tests/test_contract.py --engine mapreduce`: the full engine on Hadoop (skipped when the
  `hadoop-client` container is not running).
