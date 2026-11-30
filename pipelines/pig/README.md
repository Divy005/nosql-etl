# Apache Pig Pipeline

Pig Latin scripts compiled by Pig 0.17.0 into MapReduce jobs on HDFS. All parsing, cleaning,
grouping and aggregation is in the `.pig` files. The engine ([`engine.py`](engine.py)) only
stages batches, starts the driver and reads the small outputs back.

| File | What it is |
| :--- | :--- |
| [`scripts/parse.pig`](scripts/parse.pig) | per batch: `fs -put` into HDFS, `REGEX_EXTRACT_ALL` parsing, `SPLIT` into parsed / malformed, counts |
| [`scripts/q1.pig`](scripts/q1.pig) | Q1: `GROUP BY (log_date, status_code)`, `COUNT_STAR`, `SUM` |
| [`scripts/q2.pig`](scripts/q2.pig) | Q2: two `GROUP`s (distinct (path, host) pairs, then per path), `ORDER`, `LIMIT 20` |
| [`scripts/q3.pig`](scripts/q3.pig) | Q3: `GROUP` by (date, hour, error host), then by (date, hour), exact error rate |
| [`scripts/common_load.pig`](scripts/common_load.pig) | macro `load_parsed()`: typed `LOAD` of all batches (`BinStorage`) |
| [`scripts/driver.sh`](scripts/driver.sh) | runs inside the `hadoop-client` container: `pig -x mapreduce -f ...` |

## Where it runs

The same `hadoop-client` container as the MapReduce pipeline (compose profile `hadoop`).
`pig -x mapreduce` with `mapreduce.framework.name=local`: Pig plans real MapReduce jobs that run
in the LocalJobRunner and read and write the shared HDFS. This is the same execution mode Hive
uses.

```bash
docker compose --profile hadoop up -d
pytest tests/test_contract.py --engine pig        # 4-13 min: one Pig JVM per batch + 3 queries
python -m controller.main --pipeline pig --batch-size 100000
```

## Flow

```
process_batch(batch b)  - one Pig JVM, one MapReduce job (multi-query)  HDFS /nasa_etl/pig/run<id>/
  host:  "<line_no>\t<raw line>" as UTF-8 -> .hadoop_staging/
  pig:   fs -put                                   -> raw/batch<b>.txt
         TextLoader -> REGEX_EXTRACT_ALL -> SPLIT  -> parsed/batch<b>     (BinStorage, typed)
                                                   -> malformed/batch<b>  (line_no \t raw line)
                                                   -> counts/batch<b>     (ok \t n)
         exec; fs -rm raw; fs -cat counts and malformed -> engine
finalize()
  q1.pig  load_parsed(parsed/batch*) -> GROUP -> ORDER                  -> q1/   (3 MR jobs)
  q2.pig  GROUP (path, host) -> GROUP path -> ORDER -> LIMIT 20         -> q2/   (5 MR jobs)
  q3.pig  GROUP (date, hour, error host) -> GROUP (date, hour) -> ORDER -> q3/   (4 MR jobs)
```

## Design decisions

* **One Pig process per batch does everything.** `fs -put`, the parse, the three `STORE`s
  (executed together by `exec;` as one multi-query MapReduce job), deleting the raw copy and
  printing the counts all run in one JVM. Pig's start-up and planning (about 5 s) is the
  per-batch fixed cost that makes large batches cheaper.
* **Regexes = `spec/parsing_spec.md`**, with backslashes doubled for Pig string literals and a
  `(?d)` prefix (Java `UNIX_LINES`, the same reason as in Hive). `REGEX_EXTRACT_ALL` uses
  `Matcher.matches()`, so the whole line must match. Unit test: `tests/test_pig_scripts.py`
  unescapes the literals in `parse.pig` and compares them with the spec.
* **Malformed = no match, or a month outside `Jan|...|Dec`** (`matches` is case-sensitive and
  whole-string). Malformed lines are stored, never filtered away.
* **`BinStorage` for parsed records.** It keeps types, and it keeps `''` distinct from null, so
  an empty `resource_path` stays a real group. It is also immune to TABs inside paths.
  `PigStorage` is used only for the small final outputs, with `resource_path` last.
* **Nulls from the request split become `''`** (`(chararray)req.$1 is null ? '' : ...`): an
  empty request is a parsed line whose method, path and protocol are all empty.
* **Q2 distinct hosts with two algebraic `GROUP`s**, not a nested `DISTINCT`. `COUNT_STAR` and
  `SUM` get combiners, and no bag ever holds all requests of a popular resource.
* **Exact error rate in Pig:** `(errors * 20000L + total) / (2L * total)` is long (integer)
  division, then `/ 10000.0`.
* **Ranks** are the line order of Pig's `ORDER ... LIMIT 20` output (Pig keeps the order of a
  `LIMIT` after `ORDER`). The engine numbers the rows 1..20, as the Hive engine does.
* **Marker lines:** `sh echo "##SECTION:NAME";` (double quotes; without them Pig's `sh`
  dropped the text after `#`).

## Tests

* `tests/test_pig_scripts.py`: regexes and month list in `parse.pig` are the spec's, and the
  query scripts load through the shared macro. Runs in CI.
* `tests/test_contract.py --engine pig`: the full engine on Hadoop (skipped without the
  `hadoop-client` container).
