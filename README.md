# NASA Web Server Log Analytics: Multi-Pipeline ETL Framework

DAS 839 NoSQL Systems, end-semester project.

One ETL and reporting tool for the NASA Kennedy Space Center HTTP access logs (July and August 1995, 3,461,613 lines). The same parsing rules, batches and three analytical queries run on any of four engines:
- **MongoDB**
- **Apache Hive**
- **Apache Pig**
- **Hadoop MapReduce**

Every result and every runtime is loaded into **PostgreSQL**, so the engines can be compared on equal terms. The tool can be driven from the command line or from a web UI.

| Deliverable | Where |
| :--- | :--- |
| Final report (PDF) | [`docs/final_report.pdf`](docs/final_report.pdf) (LaTeX source in [`report/`](report/)) |
| Relational schema and load scripts | [`db/schema.sql`](db/schema.sql), [`db/loader.py`](db/loader.py) |
| Sample outputs of every engine | [`docs/sample_outputs/`](docs/sample_outputs/) |
| Parsing specification | [`spec/parsing_spec.md`](spec/parsing_spec.md) |
| Project statement | [`docs/project_statement.pdf`](docs/project_statement.pdf) |

---

## Team

| Member | Engine | Shared work |
| :--- | :--- | :--- |
| **Divy Dobariya** (BT2024225) | MongoDB | Engine interface; controller (menu, batcher, timer, run bookkeeping); output check before loading; web UI |
| **Dilksh** (BT2024253) | Hive | Hadoop environment for Hive, Pig and MapReduce; PostgreSQL schema and loader; multi-engine comparison |
| **Shivansh Shah** (BT2024243) | Pig | Parsing specification; 63-line edge-case file and reference implementation; full-data verification |
| **Nishanth Karamsetty** (BT2024094) | MapReduce | Contract test for all engines; `report.py` and `compare.py`; batch-size experiment protocol |

---

## The workload

| Query | Question | Result |
| :--- | :--- | :--- |
| **Q1** Daily traffic | Requests and bytes per `(log_date, status_code)` | 295 rows |
| **Q2** Top resources | Top 20 paths by requests, with bytes and distinct hosts (ties: path ascending) | 20 rows |
| **Q3** Hourly errors | Per `(log_date, log_hour)`: error requests (status 400–599), total, error rate (4 decimals, half away from zero), distinct error hosts | 1,369 rows |

A line is **malformed** if it does not fully match the line pattern or its month is not Jan–Dec. Malformed lines are counted and sampled, never dropped silently. On the full data there is exactly one: the truncated last line of the official July file.

---

## Architecture

```
  NASA log files (Jul95 + Aug95, raw)
              │
              ▼
  ┌───────────────────────────┐      CLI menu / --pipeline, or the web UI
  │ Controller                │      reads both files as one stream (Latin-1),
  │ controller/main.py        │      cuts batches of N lines, times the run
  └─────────────┬─────────────┘
                │  same bytes, same batches for every engine
                ▼
  ┌───────────────────────────────────────────────────────────┐
  │ Engine interface (pipelines/base.py)                      │
  │   setup(run_id) · process_batch(batch) · finalize()       │
  ├──────────────┬──────────────┬──────────────┬──────────────┤
  │ MongoDB      │ Hive         │ Pig          │ MapReduce    │
  │ $regexFind,  │ HiveQL,      │ Pig Latin,   │ Hadoop       │
  │ $group       │ ORC on HDFS  │ HDFS         │ Streaming    │
  └──────────────┴──────┬───────┴──────────────┴──────────────┘
                        │  Q1, Q2, Q3 (run once over all batches) + timings
                        ▼
  ┌───────────────────────────┐
  │ Output check              │  Q1/Q3 totals = parsed records, 4xx/5xx consistent,
  │ controller/validate.py    │  exact rounding, Q2 ranked; a failure fails the run
  └─────────────┬─────────────┘
                ▼
  ┌───────────────────────────┐
  │ PostgreSQL (one txn)      │  etl_runs, etl_batches, etl_malformed_samples,
  │ db/loader.py              │  etl_query_runs, q1_daily_traffic, q2_top_resources,
  └─────────────┬─────────────┘  q3_hourly_errors
                ▼
     report.py · compare.py · web UI   (read only from PostgreSQL)
```

**Key design decisions:**
- **The controller batches and the engine parses.** Python never parses or aggregates log data, so every engine gets byte-identical input and does its own work.
- **Ingest per batch, query once.** Distinct hosts and a top 20 cannot be added up across batches, so Q1–Q3 run once over everything that was ingested. The result rows carry the last batch ID.
- **Timing:**
  - Total = from the first read to the commit of the results in PostgreSQL.
  - It is split into **Ingest** (all `process_batch` calls), **Aggregate** (Q1 + Q2 + Q3) and **Load**.
- **Equivalence is tested, not assumed.** There is one written specification, a 63-line edge-case file with expected answers from an independent Python implementation, a contract test for every engine, and `compare.py` for the full data.

---

## Prerequisites

- Python 3.11 or newer
- Docker with Docker Compose
- Git
- `bash` with `curl` or `wget`, for the dataset script. On Windows, use WSL or Git Bash.
- Free disk space:
  - about 1.5 GB for MongoDB and PostgreSQL alone
  - several GB more with the Hadoop images
- RAM:
  - about 4–5 GB for the Hadoop profile
  - 8 GB for Docker is comfortable

---

## Quick start

### 1. Clone and configure
```bash
git clone https://github.com/Divy005/nosql-etl.git
cd nosql-etl
cp .env.example .env          # change ports or passwords here if 5432 / 27017 are taken
```

### 2. Start the services
```bash
docker compose --profile mongo up -d       # PostgreSQL (schema loaded automatically) + MongoDB
docker compose ps                          # wait until both are "healthy"
```
For **Hive, Pig and MapReduce**, also start the Hadoop profile:
```bash
docker compose --profile hadoop up -d      # HDFS, Hive metastore, HiveServer2, hadoop-client
docker compose --profile hadoop ps         # hive-server is "healthy" after about a minute
```
- **The `hadoop-client` image** (Hadoop 2.7.4, Pig 0.17.0 and Python 3) is built from [`docker/hadoop-client`](docker/hadoop-client) the first time. This downloads about 500 MB.
- **On a small machine,** stop the `mongo` profile while you run the Hadoop engines.
- **Schema loading:** `db/schema.sql` is loaded only when the PostgreSQL volume is first created. To reset the database, run `docker compose down -v`, then `up -d` again.

### 3. Install the Python dependencies
```bash
python -m venv .venv
source .venv/bin/activate     # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 4. Get the dataset
```bash
bash scripts/get_data.sh      # downloads and decompresses both official files into data/
```
If the download fails (`ita.ee.lbl.gov` is sometimes slow or blocked):
1. Download [NASA_access_log_Jul95.gz](https://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz) and [NASA_access_log_Aug95.gz](https://ita.ee.lbl.gov/traces/NASA_access_log_Aug95.gz) in a browser.
2. Put them in `data/`.
3. Run the script again. This time it only decompresses them.

`data/` is git-ignored; never commit it.

### 5. Run a pipeline
```bash
python -m controller.main                                           # interactive menu: engine + batch size
python -m controller.main --pipeline mongodb --batch-size 100000    # full data
python -m controller.main --pipeline pig --batch-size 100 --input spec/test.log   # 63-line test file, one batch
```
- **Pipelines:** `mongodb`, `hive`, `pig`, `mapreduce`. The shorthands `mongo` and `mr` are also accepted.
- **Options:**
  - `--input FILE ...` (default: both files in `DATA_DIR`)
  - `--keep-data` keeps the engine's working collections, tables and HDFS folders.
- **Each run prints:**
  - per-batch counts
  - "Result check passed"
  - a run summary: batches, average batch size, records, parsed, malformed, and Total / Ingest / Aggregate / Load
- **Stopping a run:** Ctrl+C (or *Stop run* in the UI) records the run as `failed` and cleans up the engine.

### 6. Web UI
```bash
python -m ui.server --open     # http://localhost:8050
```
A browser front end for the same tool. It only starts `python -m controller.main` and reads PostgreSQL; it does not process any data itself.

| Tab | Shows |
| :--- | :--- |
| **Run** | Pipeline selection, batch size and input; live batch progress; the controller's own output; run summary |
| **Results** | Run metadata, per-query runtime with batch ID, batch size and average batch size, and Q1–Q3 as charts and tables |
| **Compare** | Runtimes of all engines and batch sizes, and an equivalence check against MongoDB |
| **Database** | The stored rows of every table for a run, with the SQL that reads them |

The 3D view is off by default; turn it on with the button in the Run tab. See [`ui/README.md`](ui/README.md).

### 7. Reports and equivalence (read only from PostgreSQL)
```bash
python report.py                      # latest succeeded run: metadata, the three result sets, batches, malformed lines
python report.py --run-id 3 --full    # one run, every result row
python report.py --compare            # runtimes of all pipelines side by side (Total, Ingest, Aggregate, Load, Q1–Q3, vs fastest)
python report.py --export docs/sample_outputs   # also write the run's results as CSV

python compare.py --engine all        # every pipeline vs MongoDB: record counts and every Q1–Q3 cell, PASS / FAIL
python compare.py --run-a 3 --run-b 2 # two explicit runs
```
`compare.py` exits with:
- 0 when everything passes
- 1 on a difference
- 2 when a run is missing

```bash
docker compose exec postgres psql -U postgres -d nasa_analytics \
  -c "SELECT run_id, pipeline, batch_size, status, total_records, malformed_records, runtime_sec FROM etl_runs;"
```

### 8. All four engines at all batch sizes
```bash
bash scripts/run_experiments.sh       # 4 engines × 50,000 / 100,000 / 500,000, then compare + runtimes (several hours)
python scripts/report_data.py         # regenerates the report's tables and figures from PostgreSQL
```

---

## Results (full data, one machine)

All four engines ran on the full data on one machine (Apple M4, Docker with 8 GB) at the same batch sizes. Total runtime is in seconds, from the first read until the results are committed in PostgreSQL.

| Batch size | Batches | MongoDB | Hive | Pig | MapReduce | `compare.py` vs MongoDB |
| ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| 50,000 | 70 | **131.7** | 817.0 | 881.5 | 431.0 | PASS (all three) |
| 100,000 | 35 | **122.2** | 596.1 | 509.2 | 256.6 | PASS (all three) |
| 500,000 | 7 | 130.9 | 381.5 | 247.0 | **103.1** | PASS (all three) |

- **Same answers everywhere:** every run reads 3,461,613 records (3,461,612 parsed + 1 malformed), and Q1 (295 rows), Q2 (20) and Q3 (1,369) are identical across all twelve runs.
- **MongoDB** has almost no fixed cost per batch (0.02 s), so batch size barely changes its runtime.
- **The Hadoop engines pay a fixed cost for every batch** (JVM start-up and job submission):
  - MapReduce: 4.7 s
  - Hive: 6.9 s
  - Pig: 10.1 s

  Larger batches therefore make them 2–4× faster, and at 500,000 MapReduce is the fastest engine.
- **Caveat:** the Hive and HDFS images are amd64 and ran emulated on Apple silicon.

The analysis is in [`docs/final_report.pdf`](docs/final_report.pdf). Every run is in [`docs/sample_outputs/phase2_all_runs.csv`](docs/sample_outputs/phase2_all_runs.csv). Each engine's README has the details for that engine: [MongoDB](pipelines/mongodb/README.md) · [Hive](pipelines/hive/README.md) · [Pig](pipelines/pig/README.md) · [MapReduce](pipelines/mapreduce/README.md).

---

## Tests

```bash
ruff check . && ruff format --check .            # lint
pytest tests --ignore=tests/test_contract.py     # all unit tests (loader, report and compare need PostgreSQL)
pytest tests/test_contract.py --engine dummy     # controller / framework smoke test
pytest tests/test_contract.py --engine mongodb   # needs MongoDB
pytest tests/test_contract.py --engine hive      # needs the hadoop profile
pytest tests/test_contract.py --engine pig       # needs the hadoop profile (hadoop-client)
pytest tests/test_contract.py --engine mapreduce # needs the hadoop profile (hadoop-client)
```
**The contract test** feeds [`spec/test.log`](spec/test.log) to an engine in batches of 7 and compares every row with [`spec/expected/`](spec/expected/). That file contains edge cases:
- empty and truncated lines, and a bad month
- `-` as bytes, and quotes inside the request
- hosts that differ only in case
- a Q2 tie at rank 20
- an exact `.5` rounding tie

`spec/expected/` is generated by `python -m tests.reference_impl`.

**Without Hadoop, the Pig and MapReduce logic is still tested:**
- `tests/test_mapreduce_jobs.py` runs the real streaming scripts as `map | sort | reduce`.
- `tests/test_pig_scripts.py` checks that the regexes in `parse.pig` are the specification's.

**CI** (GitHub Actions) runs lint, the unit tests and the dummy and MongoDB contract tests on every push and pull request. See [CONTRIBUTING.md](CONTRIBUTING.md) for the team workflow and for how to add an engine.

---

## Repository layout

```
nosql-etl/
├── README.md, CONTRIBUTING.md        # this guide; team workflow and how to add an engine
├── docker-compose.yml                # PostgreSQL, MongoDB (profile mongo); HDFS, Hive, hadoop-client (profile hadoop)
├── docker/hadoop-client/             # image for Pig + MapReduce (Hadoop 2.7.4, Pig 0.17.0, Python 3)
├── .env.example                      # configuration template (copy to .env)
├── requirements.txt, pyproject.toml  # dependencies; ruff and pytest settings
├── .github/                          # CI workflow and pull-request template
├── controller/
│   ├── main.py                       # CLI entry point and menu; runs one ETL run end to end
│   ├── batcher.py                    # streams the input files and cuts batches
│   ├── timing.py, config.py          # timers; settings from .env
│   └── validate.py                   # output check before loading
├── pipelines/
│   ├── base.py                       # the engine interface (Engine, BatchStats, FinalResult)
│   ├── mongodb/                      # MongoDB aggregation pipeline
│   ├── hive/                         # Hive pipeline (HiveQL, ORC on HDFS)
│   ├── pig/                          # Pig pipeline (scripts/*.pig + driver.sh)
│   ├── mapreduce/                    # MapReduce pipeline (jobs/*.py streaming + driver.sh)
│   ├── hadoop_client.py              # docker exec helper shared by Pig and MapReduce
│   └── dummy/                        # mock engine for framework tests
├── db/
│   ├── schema.sql                    # PostgreSQL reporting schema (7 tables)
│   ├── loader.py                     # writes runs, batches, samples and results
│   └── reader.py                     # read side used by report.py, compare.py and the UI
├── report.py                         # run report and runtime comparison
├── compare.py                        # PASS / FAIL equivalence of two pipelines
├── ui/                               # web UI (python -m ui.server); three.js and Chart.js vendored, MIT
├── spec/                             # parsing specification, test.log, expected answers
├── tests/                            # unit tests, contract test, reference implementation
├── scripts/
│   ├── get_data.sh                   # downloads and decompresses the dataset
│   ├── run_experiments.sh            # all engines × batch sizes, then compare + runtimes
│   └── report_data.py                # report tables and figures from PostgreSQL
├── report/                           # LaTeX source of the final report
└── docs/
    ├── final_report.pdf              # Phase 2 report
    ├── project_statement.pdf         # DAS 839 project statement
    ├── demo_script.md                # shot list for the video
    └── sample_outputs/               # result CSVs of every engine (< 1 MB each)
```
