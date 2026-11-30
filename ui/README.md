# Web UI

A browser front end for the same tool. It is a thin layer: it **starts the real controller**
and **reads PostgreSQL**, and it never parses, filters or aggregates log data itself.

| UI action | What actually runs |
|---|---|
| **Run** tab → choose engine, batch size, input → *Run pipeline* | `python -m controller.main --pipeline <engine> --batch-size <N> [--input spec/test.log]` as a subprocess; its output is shown live |
| Live batch counter, ring, per-batch chart, 3D animation | new rows in `etl_batches` (the controller commits one row per batch) |
| **Results** tab | `db/reader.py`: `etl_runs`, `etl_query_runs`, `etl_batches`, `etl_malformed_samples`, `q1_…`, `q2_…`, `q3_…` |
| **Compare** tab, 3D bars and table | latest succeeded full-data run per engine and batch size, from `etl_runs` / `etl_query_runs` |
| *Run equivalence check* | `compare.compare_runs` (the code behind `compare.py`) against MongoDB |
| **Database** tab | the exact read-only SQL shown on screen, run against `nasa_analytics` |

## Start it

From the repository root, with the usual `.env` and services running
(`docker compose --profile mongo --profile hadoop up -d`):

```bash
python -m ui.server            # http://127.0.0.1:8050
python -m ui.server --open     # also opens the browser
python -m ui.server --port 9000
```

No extra Python packages are needed (standard library + the project's `requirements.txt`).
three.js and Chart.js are vendored in `ui/static/vendor/` (MIT licences included), so the
page works offline.

Inside WSL, open `http://localhost:8050` in the Windows browser; WSL forwards localhost.

## Demo flow (covers the project statement's video requirements)

1. **Run** tab: pick an engine card (the pipeline-selection interface) → batch size → *Run pipeline*.
   The console shows the controller's real output; batches stream through the 3D view.
2. When it finishes, the **Run summary** shows Total / Ingest / Aggregate / Load and Q1–Q3.
3. *Show in PostgreSQL →* opens the **Database** tab on that run: the SQL and the stored rows.
4. **Results** tab: run metadata, per-query runtime, batch ID, batch size, average batch size,
   and the three result sets.
5. **Compare** tab: runtimes of all engines and batch sizes, and *Run equivalence check* → PASS.

Tip: for live Hadoop runs (Hive, Pig, MapReduce) use the 63-line test file with batch size 100
(one batch; about 1–2 minutes, mostly job start-up), and show the stored full-data runs in
Results / Compare.

## Engines and services

The header pills show what each engine needs:

| Pill | Needed by | Start it |
|---|---|---|
| PostgreSQL | every run (results and metadata) | `docker compose up -d` |
| MongoDB | MongoDB | `docker compose --profile mongo up -d` |
| Hive / Hadoop | Hive (HiveServer2) | `docker compose --profile hadoop up -d` |
| Pig / MapReduce | Pig and MapReduce (the `hadoop-client` container on the same HDFS) | `docker compose --profile hadoop up -d` |

## Notes

- One run at a time. *Stop run* interrupts the controller (SIGINT): the run is recorded as
  `failed` ("stopped by the user"), and the engine cleans up. For Pig and MapReduce that
  includes stopping the run's job inside the `hadoop-client` container.
- The batch count shown before a run is an estimate for the official files (3,461,613 lines);
  during a run the total comes from the actual input size.
- The server listens on 127.0.0.1 only.
