# Progress and measured results

This repository is a clean copy of a project developed locally, phase by phase. The development
history is not included. Where a result names a development commit, it is described by phase
(for example "the phase 6 commit") instead of by hash.

**Status:** complete. Phases 1 to 7 are done; phase 8 (real traces from a local Ollama model) was
not built because it was optional. **All data is synthetic.**
**Machine used for every measurement:** Apple M2, 16 GB RAM, macOS 26.7.3, Python 3.11.16. Java:
OpenJDK 21.0.11 (only for the optional Spark engine).

| Phase | What | Status |
|---|---|---|
| 1 | Trace generator | done |
| 2 | Ingestion | done |
| 3 | Metrics and anomaly detection | done (thresholds frozen before any evaluation data existed) |
| 4 | Dashboard, CI, README | done (CI runs on every push; see the README badge) |
| 5 | dbt | done |
| 6 | PySpark and Iceberg | done, with a benchmark |
| 7 | Airflow | done |
| 8 | Ollama traces (optional) | not built (optional) |

## Open items

1. **CI result on GitHub: not recorded here.** The workflow (`.github/workflows/ci.yml`) runs on
   every push, and the README badge shows the current result. Its commands pass locally. The
   PHASES.md items "CI runs the tests on every push and passes" and "CI runs dbt on a small
   dataset" stay open until a passing run is recorded.

## Notes

- The phase 5 commit's message says the fresh-clone test was repeated. It was, but that run happened
  before a fix in the same commit (the dbt staging-schema swap), so that exact code was not
  fresh-clone tested; the phase 6 and phase 7 fresh-clone tests cover it.
- Airflow's constraints file is kept in `constraints/` with its SHA-256, so installing Airflow needs
  no download from GitHub.
- A failing dbt test once left a half-updated database (phase 5). Fixed: dbt builds and tests in a
  `staging` schema, and one transaction publishes all tables (DECISIONS 50, 51).
- Phase 1's validation gaps were decided in phase 2: rule 11 added, completion tokens allowed on
  failed calls, unknown features allowed (DECISIONS 20 to 22).

## Measured results

Record the command, date, row count and machine for every number.

| Date | Command | Rows | Result |
|---|---|---|---|
| 2026-12-28 | `python -m llmlens generate` (defaults, seed 42), 3 runs, Apple M2 16 GB | 1,010,000 raw rows in 60 files, 24 MB | Generation 2.4 s each run (median 2.4 s); whole command incl. Python start and summary: 3.42 s median (3.39, 3.42, 3.56) |
| 2026-12-28 | `pytest` (phase 1) | 5,000 to 60,000 rows per test | 14 passed in 1.50 s |
| 2026-12-28 | `python -m llmlens ingest` on fresh copies of `data/dev` raw, 3 runs, Apple M2 16 GB, DuckDB 2.0.1 | 1,010,000 raw rows, 60 files | Ingest 3.6 s each run (median 3.6 s); whole command 3.85 s median (3.82, 3.86, 3.85) |
| 2026-12-28 | `python -m llmlens ingest` then `check --expect-clean 995000 --expect-quarantined 5000 --expect-duplicates 10000 --expect-each-reason 500` on `data/dev` | 1,010,000 | 995,000 clean + 5,000 quarantined + 10,000 duplicate; 22 of 22 checks passed. Second ingest: 0 new files |
| 2026-12-28 | `kill -9` of a full ingest after 1.5 s (scratch copy of `data/dev`), then rerun | 1,010,000 | Before rerun: 26 of 60 files in manifest, 0 rows from unlisted files. After rerun: 22 of 22 checks passed; all 3 tables identical to a clean run (0 rows differ, ignoring `ingested_at`) |
| 2026-12-28 | `pytest` (phases 1 and 2) | small | 29 passed in 4.78 s |
| 2026-12-28 | Regenerate seed 42 with the phase 3 generator, compare SHA-256 of all 61 files with `data/dev` | 1,010,000 | All 61 identical |
| 2026-12-28 | Tuning attempt 1 (the only one): `metrics`, `detect`, `score` on `data/dev`, seed 42, strength 1.0, DATA_SPEC starting thresholds | 2,160 model-hours, 2,088 judged | 8/8 detected, 43/43 flags matched, 0 false alarms, delay 0 h for all. Closest normal hour: latency 1.26x, cost 1.22x, error +0.041, quality -0.020. Weakest flagged hour: 3.74x, 3.24x, +0.227, -0.240. No change made |
| 2026-12-28 | Thresholds frozen: the threshold-freeze commit (16:14:37 +0530); `data/eval` did not exist | | |
| 2026-12-28 | `python -m llmlens evaluate` (seeds 7-11 x strengths 1.0, 0.5, 0.25, 0.0), Apple M2 | 20 datasets x 1,010,000 raw rows; 2.0 GB | 2 min 4 s. See table below and `data/eval/report.md` |
| 2026-12-28 | `pytest` (phases 1 to 3) | small | 48 passed in 8.90 s |
| 2026-12-29 | Fresh clone (snapshot of the working folder) following only README + SETUP.md, Python 3.11.16 | | `pip install` ok; `pytest` 61 passed in 28.71 s (cold); pipeline 8.7 s, 105 MB, 22/22 checks, 8/8 incidents; dashboard health check 200 on localhost only |
| 2026-12-29 | Publishing check (local): detect-secrets 1.5.0 on all 5 commits + next commit; pattern scan of 5,536 history lines; path/email grep over every revision | | 0 secrets (3 detect-secrets hits are the SHA-256 data fingerprints in a test); 0 personal paths or emails in files; 0 blobs over 1 MB; commit author details checked |

| 2026-12-29 | Scratch venv: install `dbt-core`, `dbt-duckdb` with duckdb 2.0.1, pyarrow 26.0.1, streamlit 1.69.0 forced | | dbt-core 1.12.8, dbt-duckdb 1.12.0; no pinned version changed; protobuf 7.37.1 to 6.33.6 and python-dateutil 4.0.0 to 2.9.0.post0; `pip check` clean; tiny project builds, a failing test gives exit code 1 |
| 2026-12-29 | Old `metrics` vs dbt `hourly_metrics` on `data/dev` (phase 3 table saved first) | 2,160 rows | Same 2,160 (hour, model) keys and column types. calls, ok_calls, error_rate, p95: bit-identical. avg_cost (477 rows), total_cost (487), avg_quality (469) differ in the last binary digit, max 3.6e-15; 0 rows beyond 1e-9. anomalies: same 43 keys and metrics, values within 7.8e-16. score.json identical. Two dbt runs: bit-identical |
| 2026-12-29 | `python -m llmlens evaluate` after the switch to dbt (thresholds and detect SQL unchanged since the threshold-freeze commit) | 20 datasets, 2.6 GB | 1 min 11 s (raw data reused). `report.md` identical to phase 3. Flagged hours identical in 20/20 datasets; judged and hourly row counts 20/20; `score.json` identical in 15/20, the other 5 (all strength 0.25) differ only in near-miss value/baseline decimals, max 8.9e-16 |
| 2026-12-29 | Failing dbt test demo: scratch copy of `data/dev`, 1 row set to status 'cancelled', then `transform && detect` | 995,000 | `accepted_values_fct_llm_calls_status` FAIL 1; PASS 29, ERROR 1, SKIP 11; exit code 1; detect not run (no anomalies table) |
| 2026-12-29 | `pytest` (phases 1 to 5) | small | 68 passed in 63.71 s |
| 2026-12-29 | DuckDB 2.0.1 capability check (scratch) | | `ALTER TABLE ... SET SCHEMA`: parser error (not supported). `CREATE OR REPLACE TABLE` + `DROP TABLE` in a transaction: undone by ROLLBACK and by a killed process (`os._exit`) |
| 2026-12-29 | `pytest` after the staging-schema swap | small | 73 passed in 87.51 s |
| 2026-12-29 | Old (phase 3 SQL from the phase 4 commit, scratch copy) vs dbt with swap on `data/dev` | 2,160 rows | Same keys; calls, ok_calls, error_rate, p95 bit-identical; avg_cost 420, total_cost 423, avg_quality 407 rows differ in the last digit, max 3.6e-15, 0 beyond 1e-9; anomalies same 43 keys; score.json identical. Live schema has no `staging` or `stg_traces` after publishing |
| 2026-12-29 | `python -m llmlens evaluate` with the swap | 20 datasets | 20/20 published; `report.md` identical |
| 2026-12-29 | Fresh clone (snapshot) following only README + SETUP.md, Python 3.11.16 | 1,010,000 | `pip install` 21 s, `pip check` clean; `pytest` 68 passed in 79.36 s (cold); pipeline 12 s, 137 MB, 22/22 checks, dbt 41/41, 8/8 incidents, 43 flags, 0 false alarms; dashboard health ok, headline numbers equal phase 4 |
| 2026-12-30 | Phase 6 compatibility check (scratch venv: requirements.txt + pyspark 4.1.4; Java 21.0.11 via JAVA_HOME for the command only) | 33,483-row raw file (copy) | Spark 4.1.4, Scala 2.13.17, Iceberg 1.12.0 (`iceberg-spark-runtime-4.1_2.13`, SHA-1 checked). pyspark adds only py4j 0.10.9.9; no pinned package changed. Spark `_metadata.row_index` = DuckDB `file_row_number` for 33,483/33,483 rows (same trace_id). Iceberg table (format v2, 2 snapshots) read by DuckDB 2.0.1 `iceberg_scan`: 1,010 rows, snapshot 1 = 1,000 rows equal to the source; dbt 1.12.8 model on `iceberg_scan` builds and its test passes. Spark start 14.8 s |
| 2026-12-30 | DuckDB NaN bug (found in phase 6): file with NaN latency + NaN quality among finite rows, Parquet min/max without NaN | 5 rows | Before the fix: NaN latency got no reason (NaN quality was caught). After: both quarantined; Spark gives the same rows and reasons. `WHERE isnan(x)` alone returned 0 of 1 NaN rows on such a file |
| 2026-12-30 | Recheck after the fix: rebuild `data/dev` and all 20 eval datasets from their raw files in scratch, compare with the existing ones | 21 x 1,010,000 | clean_traces, quarantine, manifest: 0 rows differ in all 21. Flags: same keys in all 21; values within 1.7e-15. score.json: identical in 16; in the 5 strength-0.25 runs only near-miss decimals differ (max 1.7e-15). Two rebuilds with the SAME code differ the same way (DuckDB stores about 975,000 of 995,000 clean rows in a different position on each fresh ingest, so later sums add in a different order); with vs without the fix: layer identical |
| 2026-12-30 | `python -m llmlens ingest` after the fix, fresh copies of `data/dev` raw, 3 runs | 1,010,000 | Ingest 3.6 s each run (median 3.6 s, unchanged); whole command 3.90 s median (3.90, 3.91, 3.90); 22/22 checks each |
| 2026-12-30 | `pytest` (phases 1 to 6), Apple M2 | small | 90 passed in 230.49 s; `pytest -m "not spark"`: 75 passed in 87.48 s |
| 2026-12-30 | Spark engine on `data/dev` copy (`data/dev-spark`): ingest, check, transform, detect, score; compare with `data/dev` (DuckDB) | 1,010,000 | One Spark batch: 995,000 clean + 5,000 quarantined + 10,000 duplicate, 22/22 checks, dbt 39/39. vs DuckDB: clean_traces (incl. cost, bit-identical) 0 rows differ, quarantine 0, manifest 0; hourly_metrics keys and counts identical, decimals within 8.9e-15; flags identical (43); score.json identical. Single run, not a benchmark: Spark ingest 22.3 s vs DuckDB 3.6 s |
| 2026-12-30 | Spark kill test on full `data/dev` copy: `os._exit` after each table write, then rerun | 1,010,000 | After model_prices / clean_traces / quarantine / ingest_manifest: every rerun identical to a clean run (0 rows differ in all 3 tables), manifest counts 995,000 / 5,000 / 10,000, 0 duplicate trace_ids, 22/22 checks; no Spark process left behind |
| 2026-12-30 | Time travel and schema evolution demo (copy of `data/dev` raw, 2 batches of 15 days, then ADD COLUMN region, then 1 more file) | 1,010,003 | First snapshot 497,475 rows in Spark and DuckDB (newest day 2026-11-15); after ALTER: ingest works, 995,003 rows with region NULL, old snapshot readable with 14 columns, check 8/8, dbt builds 995,003 rows |
| 2026-12-30 | `generate --rows 10000000 --data-dir data/bench` | 10,100,000 | 24.8 s, 192 MB, 60 files (deleted after review) |
| 2026-12-30 | DuckDB ingest of `data/bench`, 3 fresh runs | 10,100,000 | 20.2 / 20.3 / 20.1 s (median 20.2 s), peak memory 1.7-1.8 GB, 22/22 checks |
| 2026-12-30 | Spark ingest of `data/bench`, baseline, 3 runs (`benchmarks/spark_ingest.py`) | 10,100,000 | 46.6 / 48.2 / 48.0 s (median 48.0 s); MERGE clean_traces 17.8 s of it, 920 MB spilled; output identical to DuckDB every run |
| 2026-12-30 | Same baseline later that day | 10,100,000 | 50.5 / 59.4 / 63.9 s (median 59.4 s): machine drift larger than any tuning effect |
| 2026-12-30 | Interleaved: base, 8 GB memory, 16 MB partitions, no left_anti join (3 rounds) | 10,100,000 | Medians 58.3 / 58.4 / 57.7 / 56.1 s; per-round ratios inconsistent (e.g. no-join 1.39, 0.96, 0.88); 12/12 runs identical to DuckDB. Write distribution `none`: OutOfMemoryError. None kept |
| 2026-12-30 | Spark ports on the Mac's LAN address | - | web UI 4040, driver and block manager ports: accepted on 127.0.0.1, refused on the LAN address |
| 2026-12-30 | Fresh-clone test of the phase 6 commit (local clone in scratch, README steps) | 1,010,000 | pip check clean; 90 tests passed; DuckDB and Spark pipelines 22/22 checks, dbt 39/39; both scores identical to each other and to `data/dev`. First attempt failed only because the test script wrote its log inside the clone (hygiene test caught a scratch path) |
| 2026-12-30 | Constraints file `constraints/airflow-3.4.1-py3.11.txt` | - | SHA-256 522bc033...26584b matches the published value; 746 lines, only comments and `name==version` pins (no URLs, indexes or git sources) |
| 2026-12-30 | `pip install apache-airflow==3.4.1 --constraint ...` into `.venv-airflow` | - | Installed; pip check clean; 134 packages, the 131 that the file pins all at its versions (0 different); 299 MB. `.venv` pins unchanged |
| 2026-12-30 | Airflow listening sockets (`lsof`) and LAN check | - | Only 127.0.0.1:8080; refused on the Mac's LAN address; health endpoint 200 on 127.0.0.1 |
| 2026-12-30 | Real Airflow run 1: scheduled run after unpause, scratch copy of `data/dev` raw | 1,010,000 | All 5 tasks success on attempt 1; vs `data/dev`: 0 rows differ (clean, quarantine, manifest), hourly keys and values identical, 43 flags identical, score.json identical |
| 2026-12-30 | Real Airflow run 2: manual rerun of the same folder | 1,010,000 | Ingest: 0 new files; all 11 tables identical in every column (incl. ingested_at and dbt outputs); score.json identical |
| 2026-12-30 | Real Airflow run 3: fresh scratch copy with one dt=2026-11-15 file made unreadable during attempt 1 | 1,010,000 | Attempt 1 loaded 28 files, failed with PermissionError; permission restored while up_for_retry; attempt 2 loaded 32 files (538,597 raw); result identical to `data/dev`, 0 duplicate trace_ids; file hash unchanged |
| 2026-12-30 | Real Airflow run 4: backfill 2026-11-10..12 after damaging those dates (33,263 clean, 902 quarantine, 11 manifest rows differing) | 101,031 in range | Backfill 2.3 s, 6 files in one transaction; afterwards identical to `data/dev` in all compared tables, flags and score |
| 2026-12-30 | `pytest -m "not spark"` in `.venv` | small | 84 passed, 1 skipped (DAG tests need `.venv-airflow`) |
| 2026-12-30 | `pytest tests/test_dag.py` in `.venv-airflow` | 5,000 | 10 passed (incl. a real `dag.test` run of all 5 tasks) |
| 2026-12-30 | Final review: `du -sh data/dev data/eval` | - | data/dev 193 MB (raw 24 MB); data/eval 3.8 GB (20 datasets of 192 MB each after several rebuilds; 2.6 GB recorded on 2026-12-29) |
| 2026-12-30 | Final review: `dbt ls` by resource type | - | 6 models, 33 tests (dbt build reports 39 = models + tests) |
| 2026-12-30 | Final review: screenshot headline vs `data/dev` (`fct_llm_calls`, `anomalies`) | 995,000 | $2,958.07 cost, 995,000 calls, 1.68% errors, p95 3,682 ms, 43 anomalies: all equal to `docs/images/dashboard.png`. The sidebar now also shows the clean-layer engine caption (added in phase 6) |
| 2026-12-30 | Phase 7 fresh-clone pipeline step times (generate, ingest, check, transform, detect, score) | 1,010,000 | 3 + 4 + 1 + 4 + 0 + 0 s (whole seconds per command), about 12 s |
| 2026-12-30 | Final review: `pytest` in `.venv`; `pytest tests/test_dag.py` in `.venv-airflow` | small | 99 passed, 1 skipped in 241.53 s; 10 passed in 14.49 s |
| 2026-12-30 | Final review, repeated: `pytest` in `.venv`; `pytest tests/test_dag.py` in `.venv-airflow` | small | 99 passed, 1 skipped in 246.05 s; 10 passed in 15.08 s |
| 2026-12-30 | Fresh-clone test of the final-review commit plus the final-review doc edits (local clone in scratch; README and SETUP steps) | 1,010,000 | pip check clean in both environments; 99 passed, 1 skipped; DuckDB pipeline 22/22 checks, dbt 39/39, 43 flags; Spark pipeline the same; backfill 2026-11-10..12 then 22/22; constraints hash ok; 10 DAG tests; scheduled DAG run: all 5 tasks success on attempt 1; DuckDB and Spark scores identical to `data/dev` |
| 2026-12-30 | After removing 3 unused names (`DEFAULT_ENGINE`, `ensure_iceberg_extension`, `SPARK_VERSION`): `pytest` in `.venv`; `pytest tests/test_dag.py` in `.venv-airflow` | small | 99 passed, 1 skipped in 241.83 s; 10 passed in 15.01 s |

### Phase 3 evaluation (synthetic data, seeds 7-11, frozen thresholds)

| Strength | Recall | Precision | False alarms | Per 1,000 judged model-hours | Delay h (mean / median / max) |
|---|---|---|---|---|---|
| 1.0 | 40/40 (100%) | 175/175 (100%) | 0 | 0.00 of 10,440 | 0.00 / 0 / 0 |
| 0.5 | 40/40 (100%) | 169/169 (100%) | 0 | 0.00 of 10,440 | 0.03 / 0 / 1 |
| 0.25 | 1/40 (2.5%) | 1/1 (100%), based on one flag only | 0 | 0.00 of 10,440 | 2 / 2 / 2 |
| 0.0 | not defined | n/a | 0 | 0.00 of 10,440 | - |

Recall by type at 0.25: latency 0/10, cost 0/10, error 1/10, quality 0/10. At 1.0 and 0.5 every type is 10/10.

**False alarms: 0 in 10,440 distinct judged model-hours (seeds 7-11).** Each row above judges the same 10,440 model-hours, so they must not be added up. The four strengths of a seed are not independent samples. They use the same seed, so the same incident plan and the same random numbers: only rows inside incident windows differ between strengths (tested in `test_weaker_strength_changes_only_incident_rows`). Every normal hour is therefore the same data at all four strengths, and re-judging it four times adds no new evidence. Full report: `docs/EVALUATION.md`.
