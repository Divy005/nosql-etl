# NASA Web Server Log Analytics: Multi-Pipeline ETL Framework

A comparative, multi-pipeline ETL and reporting framework designed for large-scale web server log analytics (NASA Kennedy Space Center HTTP access logs, July & August 1995). The tool provides a unified command-line controller and standardized contracts to execute the identical parsing, cleaning, and multi-query analytical workload across four distinct NoSQL and distributed processing engines: **MongoDB**, **Apache Hive**, **Apache Pig**, and **Hadoop MapReduce**. Results and execution metadata are systematically loaded into a relational **PostgreSQL** database for reporting and cross-engine performance benchmarks.

---

## Team & Responsibilities

| Member | Phase | Responsibility Area |
| :--- | :--- | :--- |
| **Divy Dobariya** (BT2024225) | 1 | MongoDB pipeline, engine interface, controller (menu, batcher, timer, run bookkeeping), output check before loading |
| **Dilksh** (BT2024253) | 1 | Hive pipeline, Hadoop environment for Hive/Pig/MapReduce, PostgreSQL schema and loader, multi-engine comparison |
| **Shivansh Shah** (BT2024243) | 1 + 2 | Pig pipeline, parsing specification, 63-line edge-case file and reference implementation, full-data verification |
| **Nishanth Karamsetty** (BT2024094) | 1 + 2 | MapReduce pipeline, contract test for all engines, `report.py` / `compare.py`, batch-size experiment protocol |

---

## Pipeline Status

| Engine | Technology | Status | Owner |
| :--- | :--- | :---: | :--- |
| **MongoDB** | Aggregation pipeline (`$regexFind`, `$group`, `$merge`) | ✅ contract test + full data | Divy |
| **Apache Hive** | HiveQL (`RLIKE`, `regexp_extract`, partitioned ORC tables on HDFS) | ✅ contract test + full data, PASS vs MongoDB | Dilksh |
| **Apache Pig** | Pig Latin (`REGEX_EXTRACT_ALL`, `SPLIT`, `GROUP`, `BinStorage` on HDFS) | ✅ contract test + full data, PASS vs MongoDB | Shivansh |
| **MapReduce** | Hadoop Streaming, Python mappers/reducers, counters, chained jobs on HDFS | ✅ contract test + full data, PASS vs MongoDB | Nishanth |

Phase 2 report: [`docs/final_report.pdf`](docs/final_report.pdf) · demo script for the video:
[`docs/demo_script.md`](docs/demo_script.md) · four-engine results: [Experiments](#four-engine-experiments).

---

## Architecture

```
                       +-----------------------------+
                       |   Raw NASA HTTP Log Files   |
                       |  (Jul 1995 & Aug 1995 Logs) |
                       +--------------+--------------+
                                      |
                                      v
                       +-----------------------------+
                       |    CLI Engine Controller    |
                       |    (controller/main.py)     |
                       +--------------+--------------+
                                      |
                      Streams raw batches (N lines)
                                      |
         +----------------------------+----------------------------+
         |                            |                            |
         v                            v                            v
+------------------+         +------------------+         +------------------+
| MongoDB Pipeline |         |  Hive Pipeline   |         | Pig / MapReduce  |
| (In-engine parse |         | (HDFS / HiveQL   |         | (hadoop-client:  |
|  & aggregation)  |         |  aggregation)    |         |  Pig Latin and   |
|                  |         |                  |         |  Streaming jobs) |
+--------+---------+         +--------+---------+         +--------+---------+
         |                            |                            |
         +----------------------------+----------------------------+
                                      |
                           Standardized Result Sets
                             (Q1, Q2, Q3 + Timings)
                                      |
                                      v
                       +-----------------------------+
                       |  Output check (validate.py) |
                       |  Q1/Q3 totals = parsed, ... |
                       +--------------+--------------+
                                      |
                                      v
                       +-----------------------------+
                       |   PostgreSQL Data Loader    |
                       |      (db/loader.py)         |
                       +--------------+--------------+
                                      |
                                      v
                       +-----------------------------+
                       | PostgreSQL Relational Store |
                       | (runs, batches, q1, q2, q3) |
                       +-----------------------------+
```

---

## Prerequisites

- Python 3.11 or higher
- Docker & Docker Compose
- Git
- `bash` + `curl` or `wget` for the dataset script (on Windows use **Git Bash**)
- ~1.5 GB free disk (≈360 MB of logs plus the MongoDB working collections)

---

## Quick Start

### 1. Clone & configure
```bash
git clone <repo-url> nosql-etl
cd nosql-etl
cp .env.example .env          # edit ports/passwords here if 5432/27017 are taken
```

### 2. Start services
```bash
docker compose --profile mongo up -d     # PostgreSQL (schema auto-loaded) + MongoDB
docker compose ps                        # wait until both show "healthy"
```
`db/schema.sql` is loaded only when the PostgreSQL volume is first created. To reset the
database: `docker compose down -v` then `up -d` again.

For the **Hive, Pig and MapReduce** pipelines start the Hadoop profile as well (about 4 GB of
RAM; stop `mongo` first on a small machine):
```bash
docker compose --profile hadoop up -d    # HDFS, Hive metastore, HiveServer2, hadoop-client
docker compose --profile hadoop ps       # hive-server shows "healthy" after about a minute
```
`hadoop-client` (Hadoop 2.7.4 + Pig 0.17.0 + Python 3) is built locally from
[`docker/hadoop-client`](docker/hadoop-client) the first time (downloads ~500 MB from
archive.apache.org). Its multi-arch base image runs natively on Apple silicon.

### 3. Install Python dependencies
```bash
python -m venv .venv
source .venv/bin/activate     # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 4. Get the dataset
```bash
bash scripts/get_data.sh      # downloads + gunzips the two official files into data/
```
If the download fails (the host `ita.ee.lbl.gov` is sometimes slow or blocked), download
[NASA_access_log_Jul95.gz](https://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz) and
[NASA_access_log_Aug95.gz](https://ita.ee.lbl.gov/traces/NASA_access_log_Aug95.gz) in a browser,
put them in `data/`, and run the script again: it then only decompresses them. Decompression
is the only change ever made to the input files. `data/` is git-ignored; never commit it.

### 5. Run a pipeline
```bash
python -m controller.main --pipeline mongodb --batch-size 100000
python -m controller.main                  # interactive menu: engine + batch size
```
Engine names follow the project statement: `mongodb`, `hive`, `pig`, `mapreduce`. Shorthands
`mongo` and `mr` are accepted for `--pipeline` and `--engine` and are always recorded under the
full name. Options: `--input FILE ...` (default: both files in `DATA_DIR`), `--keep-data` (keep the
engine's working collections/tables/HDFS folders after the run).

Before anything is loaded, the controller checks the results
([`controller/validate.py`](controller/validate.py)):
- Q1 and Q3 totals equal the parsed records.
- Q1's 4xx/5xx requests equal Q3's errors.
- Every `error_rate` is the exact half-away rounding.
- Q2 is ranked and ordered.

If a check fails, the run is marked `failed` and nothing is stored.

All four engines at the same batch sizes, then the equivalence check and the runtime table:
```bash
bash scripts/run_experiments.sh                 # 100000 50000 500000 (several hours in total)
```

### 6. Look at the results
Every run writes to PostgreSQL: `etl_runs` (status, counts, runtimes), `etl_batches`,
`etl_malformed_samples`, `etl_query_runs`, and the result tables `q1_daily_traffic`,
`q2_top_resources`, `q3_hourly_errors` (each row carries `pipeline`, `run_id`, `batch_id`,
`executed_at`).

```bash
docker compose exec postgres psql -U postgres -d nasa_analytics \
  -c "SELECT run_id, pipeline, status, total_records, malformed_records, runtime_sec FROM etl_runs;"
```
#### Report: results + run metadata (`report.py`)
Reads only PostgreSQL, so it works after any run and is outside the timed span.
```bash
python report.py                      # latest succeeded run
python report.py --pipeline hive      # latest run of one pipeline (aliases: mongo, mr)
python report.py --run-id 3 --full    # one run, every result row
python report.py --export docs/sample_outputs     # also write the run's results as CSV
python report.py --compare            # runtimes of all pipelines side by side
```
It prints the pipeline, query name, runtime, batch ID, batch size and average batch size of the
run, the three result sets, the batches and the malformed lines. `--compare` shows the latest
full-data run of every pipeline and batch size (total, ingest, aggregate, load, Q1/Q2/Q3, and the
ratio to the fastest at that batch size).

#### Checker: do the pipelines agree? (`compare.py`)
```bash
python compare.py                     # Hive vs MongoDB
python compare.py --engine all        # every pipeline that has a run, each vs MongoDB
python compare.py --run-a 3 --run-b 2 # two explicit runs
```
It compares the record counts and every result cell (Q1 by `(log_date, status_code)`, Q2 by `rank`,
Q3 by `(log_date, log_hour)`, `error_rate` exactly), ignoring `id`, `run_id`, `batch_id`,
`pipeline` and `executed_at`, and prints PASS or FAIL per query. Exit status 0 = all PASS,
1 = a difference, 2 = a run is missing. It only compares runs on the same input files.

---

## Web UI

A browser front end for the same tool: pick the engine and batch size, run the real
controller, and watch batches, runtimes and results live. It only starts
`python -m controller.main` and reads PostgreSQL; it does not process any data itself.

```bash
python -m ui.server --open     # http://localhost:8050
```

Tabs: **Run** (pipeline selection, live progress, controller output, run summary),
**Results** (run metadata and Q1–Q3 from PostgreSQL), **Compare** (runtimes of all engines
and batch sizes, equivalence check against MongoDB), **Database** (the stored rows and the
SQL that reads them). See `ui/README.md`.

---

## Four-engine experiments

All four engines ran on the full data, one machine (Apple M4, Docker with 8 GB), at the same
batch sizes (`bash scripts/run_experiments.sh`). Total runtime in seconds, from the first read
until the results are committed in PostgreSQL:

| Batch size | Batches | MongoDB | Hive | Pig | MapReduce | `compare.py` vs MongoDB |
| ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| 50,000 | 70 | **131.7** | 817.0 | 881.5 | 431.0 | PASS (all three) |
| 100,000 | 35 | **122.2** | 596.1 | 509.2 | 256.6 | PASS (all three) |
| 500,000 | 7 | 130.9 | 381.5 | 247.0 | **103.1** | PASS (all three) |

Every run reads 3,461,613 records (3,461,612 parsed + 1 malformed). The stored Q1 (295 rows),
Q2 (20) and Q3 (1,369) of all twelve runs are identical.

MongoDB has almost no fixed cost per batch (0.02 s). The Hadoop engines pay one per batch for
JVM start-up and job submission:
- MapReduce: 4.7 s
- Hive: 6.9 s
- Pig: 10.1 s

Larger batches therefore make them 2–4× faster, and at 500,000 MapReduce is the fastest engine.
The Hive and HDFS images are amd64 and run emulated on Apple silicon.

More detail:
- [`docs/final_report.pdf`](docs/final_report.pdf): the analysis.
- [`docs/sample_outputs/phase2_all_runs.csv`](docs/sample_outputs/phase2_all_runs.csv): every run.
- `python report.py --compare`: per-query times.

The report's numbers are generated from PostgreSQL by `scripts/report_data.py`. Rebuild it with:
```bash
python scripts/report_data.py && (cd report && tectonic final_report.tex) && cp report/final_report.pdf docs/
```

---

## MongoDB results (full data, Phase 1)

| Batch size | Total | Ingest | Aggregate | Records (parsed + malformed) |
| ---: | ---: | ---: | ---: | :--- |
| 50,000 | 113.8 s | 92.3 s | 20.1 s | 3,461,613 (3,461,612 + 1) |
| 100,000 | 113.2 s | 91.9 s | 19.9 s | 3,461,613 (3,461,612 + 1) |
| 500,000 | 111.7 s | 89.9 s | 20.5 s | 3,461,613 (3,461,612 + 1) |

The single malformed record is the truncated last line of the official July file. Details,
tuning measurements and the rounding investigation are in
[`pipelines/mongodb/README.md`](pipelines/mongodb/README.md); result CSVs in
[`docs/sample_outputs/`](docs/sample_outputs/).

---

## Running Tests

```bash
ruff check . && ruff format --check .        # lint
pytest tests/test_batcher.py                  # batcher unit tests
pytest tests --ignore=tests/test_contract.py  # all unit tests (loader/report need PostgreSQL)
pytest tests/test_contract.py --engine dummy  # controller/framework smoke test
pytest tests/test_contract.py --engine mongodb   # needs MongoDB running
pytest tests/test_contract.py --engine hive      # needs the hadoop profile
pytest tests/test_contract.py --engine pig       # needs the hadoop profile (hadoop-client)
pytest tests/test_contract.py --engine mapreduce # needs the hadoop profile (hadoop-client)
```
Without Hadoop, the Pig and MapReduce logic is still covered:
- `tests/test_mapreduce_jobs.py` runs the real streaming scripts as `map | sort | reduce` on the
  fixture.
- `tests/test_pig_scripts.py` checks that the regexes in `parse.pig` are the spec's.

The contract test feeds `spec/test.log` (edge cases: empty/truncated lines, bad month, `-`
bytes, quotes in the request, case-different hosts, a Q2 tie at rank 20, an exact `.5`
rounding tie) in batches of 7 and compares every row with `spec/expected/`, which is
generated by `python -m tests.reference_impl`. CI runs all of the above on every push and PR
to `main`. See [CONTRIBUTING.md](CONTRIBUTING.md) for the team workflow and how to add an
engine.

---

## Repository Layout

```
nosql-etl/
├── README.md                     # Project documentation & team guide
├── CONTRIBUTING.md               # Contribution workflow & pipeline guidelines
├── .env.example                  # Environment configuration template
├── .gitignore                    # Git ignore definitions
├── .gitattributes                # Enforce LF line endings
├── pyproject.toml                # Ruff & Pytest configuration
├── .pre-commit-config.yaml       # Pre-commit hooks for formatting & large file checks
├── .github/
│   ├── workflows/ci.yml          # GitHub Actions CI matrix & service containers
│   └── pull_request_template.md  # Standard PR checklist
├── docker-compose.yml            # PostgreSQL, MongoDB, Hadoop/HDFS, Hive, hadoop-client
├── docker/hadoop-client/         # Image for Pig + MapReduce (Hadoop 2.7.4, Pig 0.17.0, Python 3)
├── requirements.txt              # Production & test dependencies
├── scripts/
│   ├── get_data.sh               # Idempotent dataset downloader
│   └── run_experiments.sh        # All engines x batch sizes, then compare + runtimes
├── spec/
│   ├── parsing_spec.md           # Authoritative parsing & aggregation rules
│   ├── test.log                  # Edge-case fixture log file
│   └── expected/                 # Ground-truth query outputs & counts
├── db/
│   ├── schema.sql                # PostgreSQL relational database contract
│   ├── loader.py                 # Standardized relational loader
│   └── reader.py                 # Read side shared by report.py and compare.py
├── report.py                     # Report: run metadata + results, --compare runtimes
├── compare.py                    # Checker: PASS/FAIL equivalence of two pipelines
├── controller/
│   ├── main.py                   # CLI entry point & menu
│   ├── batcher.py                # Pure line streaming & batch partitioning
│   ├── config.py                 # Configuration loader
│   ├── timing.py                 # Performance measurement utilities
│   └── validate.py               # Output check before loading
├── pipelines/
│   ├── base.py                   # Abstract engine contract (Engine, BatchStats, FinalResult)
│   ├── dummy/                    # Mock engine for framework testing
│   ├── mongodb/                  # MongoDB aggregation pipeline implementation
│   ├── hadoop_client.py          # docker exec helper shared by Pig and MapReduce
│   ├── hive/                     # Hive pipeline (HiveQL)
│   ├── pig/                      # Pig pipeline (scripts/*.pig + driver.sh)
│   └── mapreduce/                # MapReduce pipeline (jobs/*.py streaming + driver.sh)
├── tests/
│   ├── reference_impl.py         # Ground-truth parser to generate spec/expected/
│   ├── test_batcher.py           # Batching unit tests
│   ├── test_contract.py          # Strict engine contract compliance suite
│   └── conftest.py               # Pytest fixtures and options
└── docs/
    ├── project_statement.pdf     # Official DAS 839 project specification
    ├── final_report.pdf          # Phase 2 compact report (source: report/final_report.tex)
    ├── demo_script.md            # Shot list for the video presentation
    └── sample_outputs/           # Small result CSVs from full-data runs (< 1 MB each)
```
