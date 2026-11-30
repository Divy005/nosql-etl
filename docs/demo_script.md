# Phase 2 video: demo script

Target length is 12–15 minutes. The project statement requires:
- every member visible on webcam, with their name shown, presenting their own part;
- a **live** run of the tool: pipeline selection → execution → results stored in PostgreSQL → report with runtime and batch statistics.

Static slides or screenshots of results are not enough.

## Before recording (not in the video)

```bash
cd nosql-etl
docker compose --profile mongo --profile hadoop up -d   # wait until all show "healthy"
source .venv/bin/activate
pytest tests/test_contract.py --engine pig -q            # make sure Hadoop is warm
```
- Have three terminals open, with a large font: (1) controller, (2) psql, (3) report / compare.
- Keep `logs/` from the experiment runs ready for the comparison part.

## Shot list

| # | Who | Time | What is on screen | What to say |
| :- | :- | :- | :- | :- |
| 1 | All four | 0:30 | All webcams, names as captions | Group, course, the problem: one log-analytics workload on four engines |
| 2 | Divy | 1:30 | Architecture figure from the report; `pipelines/base.py` | Controller reads and batches; the engine parses and queries; three-call interface; byte-identical batches; timer from first read to committed results |
| 3 | Shivansh | 1:30 | `spec/parsing_spec.md`, `spec/test.log` | Line regex, month rule, `-` bytes = 0, malformed lines counted and never dropped, 63-line edge-case file, contract test |
| 4 | Divy | **3:00 LIVE** | Terminal 1: `python -m controller.main` → menu → choose **1. MongoDB**, batch size 100000 | Batches stream past; per-batch counts; "Result check passed"; run summary: batches 35, avg batch size 98,903.2, runtime |
| 5 | Dilksh | 1:30 | Terminal 2: `psql` on `etl_runs`, `etl_batches`, `q1_daily_traffic` for that run | Results are stored with `pipeline`, `run_id`, `batch_id`, `executed_at`; schema walk-through |
| 6 | Dilksh | 1:30 | Terminal 3: `python report.py --pipeline mongodb` | Report: pipeline, query name, runtime, batch ID, batch size, average batch size, the three result tables, malformed sample |
| 7 | Shivansh | 2:00 | `pipelines/pig/scripts/parse.pig`, `q2.pig`; then **LIVE**: `python -m controller.main --pipeline pig --batch-size 500000` (7 batches, a few minutes; cut the wait) | `REGEX_EXTRACT_ALL`, `SPLIT` parsed/malformed, `BinStorage`, two-step distinct hosts, the exact error-rate trick |
| 8 | Nishanth | 2:00 | `pipelines/mapreduce/jobs/parse.py`, `driver.sh`; **LIVE**: `python -m controller.main --pipeline mapreduce --batch-size 500000` (cut the wait) | Map-only parse job with counters, chained jobs for Q2/Q3, combiners, the combiner key-field bug the contract test caught |
| 9 | Nishanth | 1:00 | `python compare.py --engine all` | PASS for record counts, Q1, Q2 and Q3 for every engine vs MongoDB |
| 10 | Dilksh | 1:30 | `python report.py --compare` + the runtime chart from the report | Runtime per engine and batch size; ingest vs aggregate split; why Hadoop engines pay per batch |
| 11 | All four | 0:45 | Webcams | Conclusions: correctness identical; which engine fits semi-structured log analytics best, and why |

## Commands in order (copy-paste during recording)

```bash
python -m controller.main                         # menu: 1 (MongoDB), batch size 100000
docker compose exec postgres psql -U postgres -d nasa_analytics -c \
  "SELECT run_id, pipeline, status, batch_size, num_batches, avg_batch_size, total_records,
          malformed_records, runtime_sec FROM etl_runs ORDER BY run_id DESC LIMIT 5;"
docker compose exec postgres psql -U postgres -d nasa_analytics -c \
  "SELECT pipeline, run_id, batch_id, executed_at, log_date, status_code, request_count, total_bytes
   FROM q1_daily_traffic WHERE run_id = (SELECT max(run_id) FROM etl_runs) LIMIT 8;"
python report.py --pipeline mongodb
python -m controller.main --pipeline pig --batch-size 500000
python -m controller.main --pipeline mapreduce --batch-size 500000
python compare.py --engine all
python report.py --compare
```

## Tips

- Record with one screen share and every webcam visible (Zoom/Meet gallery plus screen share,
  or OBS). Show each speaker's name on screen.
- For live Pig/MapReduce runs, keep the run in the video and speed up the waiting part, with a
  visible "x8" or "cut" label. Do not replace the run with a screenshot.
