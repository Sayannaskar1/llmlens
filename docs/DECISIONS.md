# Decisions

Add new entries at the bottom. Do not rewrite old ones. If a decision changes, add an entry that
says which one it replaces.

| # | Decision | Why | Trade-off |
|---|---|---|---|
| 1 | No Docker | Docker problems ended an earlier project | Setup differs from most production systems |
| 2 | Synthetic data with a saved answer file | No free source of real LLM logs with known incidents. Detection can be measured | Results do not transfer directly to real systems |
| 3 | Batch, not streaming | Simpler to finish, and hourly checks are enough for this goal | No Kafka experience shown |
| 4 | DuckDB first, Spark later | A working demo comes early, and it gives a correct result to compare Spark with | The clean step is written twice |
| 5 | Parquet for raw data | Compact, typed, and readable by every tool used here | Not readable in a text editor |
| 6 | Quarantine instead of dropping bad rows | Problems stay visible and can be fixed later | An extra table to maintain |
| 7 | One transaction per file | Simple crash safety | A very large file means a large transaction |
| 8 | Median of the previous 72 hours as baseline | Easy to explain, and hardly moved by a short incident | Ignores weekly patterns. Slow changes can go unnoticed |
| 9 | Tune on seed 42, report on seed 7 | Avoids choosing thresholds that only fit one dataset | Both sets come from the same generator |
| 10 | No prompt or response text stored | Real prompts can contain private data | Individual answers cannot be inspected |
| 11 | Separate environment for Airflow | Its pinned packages conflict easily | Two environments to manage |
| 12 | Raw files named `-1-main` and `-2-late` | A late file is needed for late duplicates. Numbers make main sort before late, so originals are seen first | File names are longer |
| 13 | Build the whole dataset in `_tmp/`, then move the incident file and rename the raw folder | An interrupted run never leaves a partial `raw/`, and the raw layer is never cleaned by code. Considered: renaming each file as it is finished | A failed run wastes its work; it starts again from nothing |
| 14 | One random generator for the plan, plus one per day seeded with (seed, day) | Same rows every time, one day in memory at a time | Changing the number of days changes every day's rows |
| 15 | Bad rows are broken base rows; duplicates are extra rows | Makes the stated total of about 1.01 x rows true | Valid rows are 0.5% fewer than `--rows` |
| 16 | `error_spike` uses one error type, saved in the answer file | Lets the dashboard answer "which error type caused it" and lets scoring check it | Real incidents can mix error types |
| 17 | 10% of ok calls are unscored | Real systems rarely score every answer, so the pipeline must handle nulls | Slightly fewer quality values per hour |
| 18 | Incident times written with `Z` | Makes UTC explicit | Readers must accept the `Z` suffix |
| 19 | Use Python 3.11 from `uv` | Already installed and supported. The default 3.14 is outside the allowed range | Must call `python3.11` explicitly when making `.venv` |
| 20 | Rule 11 `inconsistent_error`: ok with an error type, or error without one | A call cannot both succeed and fail; such a row would confuse error metrics | One more rule to explain |
| 21 | Allow completion tokens on failed calls | A real call can fail midway after returning tokens | Cost of a failed call can include output tokens |
| 22 | Allow unknown feature names | Apps add features; rejecting them would hide real traffic | A typo in a feature name is not caught |
| 23 | Cost is fixed when a row is loaded | Matches what the call cost at the time, and reloading old data is not needed when prices change. Considered: computing cost at query time from current prices | A price fix does not reach old rows unless the clean layer is rebuilt from raw |
| 24 | Stop at the first failed file | Nothing is skipped silently and files load strictly in order. Considered: skip it and report at the end | One bad file blocks the files after it until fixed |
| 25 | Load only `raw/dt=*/*.parquet`, skipping hidden files | `_tmp/`, `.DS_Store` and macOS `._` files must never be read as data | A file put in the wrong folder is silently ignored |
| 26 | DuckDB primary keys on `trace_id`, (`source_file`, `row_number`) and the manifest's `source_file` | The database itself refuses duplicates, as a safety net under the pipeline logic | Slightly slower inserts |
| 27 | DuckDB 2.0.1 | Current version, installed with pip, no server | 2.0 changed some Python API calls, so older examples online may not work |
| 28 | Evaluate on seeds 7 to 11 instead of only seed 7 (replaces part of #9) | 40 incidents per strength instead of 8, so one lucky seed cannot decide the result | Five times the evaluation data (2.0 GB on disk) |
| 29 | `--incident-strength` option, evaluated at 1.0, 0.5, 0.25 and 0.0 | Full-size incidents are easy to catch; weaker ones show where detection fails. 0.0 measures false alarms on data with no incidents | Strength scales every type the same way, which real incidents do not |
| 30 | Baseline window by time (`RANGE ... INTERVAL 72 HOURS`), not by rows | Missing hours must not stretch the window back in time | Needs DuckDB's interval window frames |
| 31 | `quantile_cont` for p95 | Interpolates like NumPy's default, so values are easy to check by hand | The p95 may not equal any single call's latency |
| 32 | Thresholds kept at the starting values, frozen in the threshold-freeze commit | On seed 42 they caught 8/8 with 0 false alarms, and normal hours never came near them (latency 1.26x, cost 1.22x, error +0.041, quality -0.020). Lowering them would have used knowledge of the weaker evaluation strengths | Incidents at strength 0.25 are mostly missed |
| 33 | `metrics` and `detect` rebuild their tables in full each run | Simple, idempotent, and late data is handled automatically | Slower than incremental updates at large scale (phase 7 adds date ranges) |
| 34 | False alarms reported per 1,000 judged model-hours, next to precision | Precision alone hides how noisy a detector is when it flags little | One more number to explain |
| 35 | Pin `pyarrow==26.0.1` (was 27.0.0) | Streamlit 1.69.0 requires pyarrow < 27. Checked: both versions write value-identical files; only the writer's version stamp differs | The byte fingerprint now belongs to one pyarrow version |
| 36 | Exact-byte fingerprint test on macOS only; value test against a committed fixture on every platform | Maths functions and library versions can change the last digits or file bytes on another OS. The value test checks counts, IDs, text, timestamps and whole numbers exactly, decimals within one rounding step | A 109 KB fixture in `tests/fixtures/` |
| 37 | All dashboard queries in `llmlens/dashboard_data.py`, short read-only connections | Tests compare every number with SQL, and the dashboard never blocks the pipeline's single writer | A second file for one page |
| 38 | Flagged hours drawn as red diamonds, baseline as a dashed line | Colour alone fails for colour-blind readers and in print | Busier charts |
| 39 | Cost chart shows average cost per ok call | It is the value the detector judges, so baseline and flags line up. Total cost is in the headline numbers | Total cost over time is not charted |
| 40 | Evaluation section rendered from `docs/EVALUATION.md` | The numbers live in one file, not copied into code | The dashboard depends on the doc's headings |
| 41 | `.streamlit/config.toml`: listen on localhost only, no usage statistics | The fresh-clone test showed Streamlit listening on every network interface and looking up the public IP | The dashboard cannot be opened from another device |
| 42 | Repo hygiene test runs with every test run | Personal paths, emails, data, secrets files and files over 1 MB are caught before they are committed | Must keep its allowed list (fixtures, one email) up to date |
| 43 | CI workflow written during development, before the project was on GitHub | Publishing was a separate, later step | CI could not run until the repository was published |
| 44 | Develop locally without GitHub; publish later from a clean copy without the development history | Keep the development machine off GitHub; publish only reviewed files | Commit hashes from development are described by phase in the docs |
| 45 | dbt runs as a separate process from `python -m llmlens transform`, with the database path passed in an environment variable | Same `--data-dir` interface as every other command; dbt's own exit code decides whether the pipeline continues | Starting dbt costs about 2 s per run, so the test suite is slower |
| 46 | No dbt packages (no `dbt_utils`); a small home-made `unique_combination` test instead | `dbt deps` downloads packages from GitHub, and this project installs nothing from there | A few lines of extra Jinja to maintain |
| 47 | Session time zone UTC set in `profiles.yml` and checked by a dbt test | On a machine with a half-hour offset (such as +05:30), hours would otherwise be cut at half past | None |
| 48 | Decimal tolerance 1e-9 (relative) when comparing old and dbt tables | dbt adds the same numbers in a different order, which changes the last binary digit (largest difference 3.6e-15); counts, p95 and error rates are bit-identical | Not a byte-for-byte match |
| 49 | Unknown features and unpriced local models are kept, with flags (`is_known`, `is_priced`, `is_local`) | Apps add features, and Ollama models are free; rejecting them would hide real traffic | Typos in feature names are not caught by dbt |
| 50 | dbt builds and tests in a `staging` schema; one DuckDB transaction copies the tables into `main` | A failing test or a crash must leave every live table unchanged. DuckDB DDL is transactional (checked: rollback and a killed process both undo it), but it has no `ALTER TABLE ... SET SCHEMA`, so tables are copied, not moved | About 1 s extra per run on 1 million rows; the database briefly holds two copies |
| 51 | Publishing drops `anomalies` and `judged_hours` in the same transaction | Flags computed from old metrics must never be shown next to new metrics; the dashboard says "run detect" | After `transform` the dashboard shows no charts until `detect` runs |
| 52 | Staging query runs with DuckDB's `statistics_propagation` optimizer off; the previous setting is restored afterwards, even on failure | Bug found in phase 6 by comparing with Spark: DuckDB 2.0.1 uses Parquet min/max statistics, which pyarrow writes without NaN, and drops `isnan()` when they are finite. A NaN latency then got no quarantine reason (tested: a NaN quality was still caught). Also considered: copying each file into a table first (slower) or comparing as text (`'nan'`, unclear). No dataset was affected: the generator never writes NaN | One optimizer is off for one query. Ingest time unchanged (3.6 s, median of 3) |
| 53 | Spark 4.1.4 + Scala 2.13 + Iceberg 1.12.0 + Java 21 | Newest Spark line with an Iceberg runtime (`iceberg-spark-runtime-4.1_2.13`); Spark 4.2 and 4.3 have none yet. Java 21 is supported by Spark 4 and was already installed | Not the newest Spark |
| 54 | Two engines; DuckDB stays the default, Spark is chosen with `--engine spark` | A fresh clone must work without Java; both engines must give the same clean layer, so the comparison stays testable | Two clean steps to keep in step (tests compare them) |
| 55 | PySpark in the main `.venv`, pinned | It adds only pyspark and py4j and changes no pinned package (checked) | `pip install` downloads about 300 MB more |
| 56 | All new files in one Spark batch; first valid row per `trace_id` by file path then row position; checks of every file before any write | One Spark job instead of 60; the same rule as DuckDB's file-by-file order. A bad file now stops the whole batch with nothing written (DuckDB keeps earlier files) | A bad file blocks the good ones in the same batch |
| 57 | Write order model_prices, MERGE clean, MERGE quarantine, manifest last; counts measured from input and final tables | Iceberg commits one table at a time; a replay must give the same rows and counts as a clean run (tested after each write, at full size) | Several Iceberg commits per run |
| 58 | dbt reads each Iceberg table at a snapshot id fixed when `transform` starts | Every model and test of one run sees the same data, even if Spark commits meanwhile | A run started before new data does not include it |
| 59 | DuckDB extensions only from `.duckdb_extensions/`, automatic installs off; Iceberg jar downloaded once with a fixed SHA-256 | The compatibility check found DuckDB writing to `~/.duckdb`; a pinned hash stops a changed or broken download | Two one-time downloads on first Spark use |
| 60 | Spark, its block manager and its web UI bound to 127.0.0.1; UTC for the session and the JVM | Same reason as the dashboard (DECISIONS 41); hours and day partitions must not depend on the Mac's time zone | The Spark UI is not reachable from another device |
| 61 | Merges name their columns (no `INSERT *`) | After a column is added (schema evolution), `INSERT *` fails; named columns leave the new column NULL | Column lists to keep in step with the schema |
| 62 | Iceberg catalog cache off | A long-running Spark session must see commits made by another process (a crashed or parallel run) | Slightly more metadata reads |
| 63 | No Spark tuning setting kept after the benchmark | 8 GB memory, 16 MB partitions and dropping a join did not beat run-to-run noise in an interleaved comparison; write distribution `none` ran out of memory. Keeping a setting that was not shown to help would be unsupported | Spark stays at defaults (48.0 s vs DuckDB 20.2 s on 10M rows) |
| 64 | Benchmark variants run interleaved, one run each per round | The unchanged baseline drifted from 48.0 s to 59.4 s during one day because of other background processes; interleaving spreads that drift evenly | Longer sessions |
| 65 | Airflow 3.4.1 with the official constraints file, kept in `constraints/` (SHA-256 checked) | The file is published only on GitHub, and the development machine did not use GitHub; the installed packages match it exactly (131 pinned, 0 different) | Updating Airflow needs a new file from another machine |
| 66 | Tasks are `BashOperator`s calling `python -m llmlens ...` with `.venv`; values passed as environment variables | No pipeline logic in the DAG; the two environments never mix; no shell injection through parameters | Airflow sees each step as a shell command only |
| 67 | Backfill = rebuild of `dt=` folders in one transaction, through `ingest --start-date/--end-date` or DAG parameters, not Airflow's own backfill of logical dates | Data dates are raw folders, not schedule dates; one transaction keeps the range all-or-nothing | Two meanings of "backfill" to explain |
| 68 | Reject a backfill when a range copy is kept in a later file outside the range | Only possible after out-of-order arrival; matching a clean run would mean changing files outside the range. The error names the `--end-date` that works | The owner must widen the range |
| 69 | Scheduler with `--skip-serve-logs`, no `airflow standalone`, no triggerer | The worker log server binds every network address with no setting; logs are local files anyway | No remote log serving (not needed with the LocalExecutor) |
| 70 | `@daily`, `catchup=False`, `max_active_runs=1`, 2 retries 30 s apart | New files are found by the manifest, so missed days need no replay; DuckDB has one writer | A retry waits 30 s |

## Template

```
| 12 | What was chosen | Why, and what else was considered | What we give up |
```
