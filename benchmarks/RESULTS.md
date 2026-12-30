# Phase 6 benchmark: Spark ingest of 10 million rows

All numbers below come from `benchmarks/spark_ingest.py` and the commands recorded in PROGRESS.md;
the raw JSON (in the git-ignored `data/bench-runs/`) was deleted after review, with the 10M-row data. Synthetic data.
To repeat: generate `data/bench` as below, run the DuckDB ingest into `data/bench-runs/duckdb`, then the script.

**Data:** `python -m llmlens generate --rows 10000000 --data-dir data/bench` → 10,100,000 raw rows
(10,000,000 base, of which 50,000 are bad, + 100,000 duplicates), 30 days, 60 files, 192 MB. Generation took 24.8 s.
**Machine:** Apple M2, 8 cores, 16 GB RAM, 56 GB disk free before the run. Load average about 11 during
the session (other background processes), so timings are noisy.
**Every Spark run's output was compared with the DuckDB engine's tables:** 0 differing rows in
clean_traces, quarantine and ingest_manifest in all runs listed here (12 of 12 in the interleaved session).

## DuckDB on the same data (default engine)

| Run | Ingest | Whole command | Peak memory |
|---|---|---|---|
| 1 | 20.2 s | 20.6 s | 1.7 GB |
| 2 | 20.3 s | 20.5 s | 1.8 GB |
| 3 | 20.1 s | 20.3 s | 1.7 GB |

Median 20.2 s; check: 22 of 22 (9,950,000 clean, 50,000 quarantined, 100,000 duplicates).

## Spark baseline (local[*], driver 4 GB, defaults)

Median ingest 48.0 s (46.6, 48.2, 48.0); whole process 53.7 s (Spark start about 3.7 s).

Where the time went, from the Spark UI REST API (median of 3, by named step):

| Step | Time |
|---|---|
| 3 MERGE clean_traces | 17.8 s |
| 5 count rows per file | 10.7 s |
| 2 read raw files, apply rules, cache | 8.2 s |
| 7 count duplicate keys | 3.1 s |
| 1 write model_prices | 1.5 s |
| 4 MERGE quarantine | 1.0 s |
| 6 write ingest_manifest | 0.6 s |

**Bottleneck: the clean_traces MERGE.** Its three big stages each move about 600 MB: read the cached
batch (864 MB) and shuffle by trace_id for the first-copy window (580 MB written, 455 MB spilled to
disk), then shuffle again by day for the Iceberg partitioned write (596 MB, 268 MB spilled), then
write. 920 MB spilled to disk per run in total. Only 9 to 11 tasks per stage on 8 cores.

## Changes tried, one at a time

The same unchanged baseline measured later the same day gave a median of 59.4 s (50.5, 59.4, 63.9),
against 48.0 s earlier: the machine's speed drifted by more than any change below. So the final
comparison ran **interleaved** (one run of each variant per round, 3 rounds):

| Variant | Runs (s) | Median | Ratio to base, per round | Effect seen in the UI |
|---|---|---|---|---|
| base | 42.8, 58.3, 59.2 | 58.3 s | 1.00, 1.00, 1.00 | |
| driver memory 8 GB | 52.2, 58.4, 58.7 | 58.4 s | 1.22, 1.00, 0.99 | spill 920 MB → 0 MB, but MERGE not faster |
| advisory partition size 16 MB | 62.1, 55.7, 57.7 | 57.7 s | 1.45, 0.95, 0.98 | window stage 10 → 40 tasks; spill 637 MB |
| drop the left_anti join (MERGE already skips existing keys) | 59.2, 56.1, 52.0 | 56.1 s | 1.39, 0.96, 0.88 | no change in the plan: Spark already removed the join against the empty table |
| Iceberg write distribution mode `none` | — | failed | — | `OutOfMemoryError: Java heap space` at 4 GB (likely cause, not measured: an open file per day per task) |

Earlier, in separate (not interleaved) sessions: 8 GB memory 57.6 s and 16 MB partitions 57.0 s, both
measured after the machine had slowed down, so they are not comparisons with the 48.0 s baseline.

**Result: no change gave a speed-up larger than the run-to-run noise.** Removing disk spill (8 GB)
did not make the MERGE faster, which suggests the cost is in the shuffles and the window sort itself,
not in spilling. None of the changes was kept; the code is unchanged apart from naming each step in
the Spark UI (`setJobDescription`) and an `extra_conf` option used by the benchmark.

**Spark vs DuckDB on one laptop:** DuckDB 20.2 s, Spark 48.0 s at best (58.3 s in the interleaved
session). On a single machine with 10 million rows, DuckDB is faster; Spark's gain would come from
running on several machines, which this project does not do.
