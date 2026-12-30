# Setup (Mac, no Docker)

## Phases 1 to 5

Check what is installed:

```bash
sw_vers
uname -m                    # arm64 = Apple Silicon, x86_64 = Intel
sysctl -n hw.memsize        # RAM in bytes
df -h .                     # free disk space
python3 --version
```

Use Python 3.11 or 3.12. If neither is installed, install one, for example with
`brew install python@3.12` or `uv python install 3.11`. A newer default `python3` (such as 3.14)
is not supported.

```bash
python3.11 -m venv .venv      # or python3.12
source .venv/bin/activate
pip install -r requirements.txt
```

`requirements.txt` is created in phase 1. Add a package only in the phase that needs it.

Check it works:

```bash
pytest                                                        # all tests
python -m llmlens generate --rows 20000 --data-dir data/try   # a small dataset
```

Then follow "Run it" in the README.

### If something goes wrong

- `python3.11: command not found`: try `python3.12`, or check `ls ~/.local/bin` (Python installed by
  `uv` lives there). Do not use Python 3.13 or newer: the pinned packages are tested on 3.11.
- `ModuleNotFoundError: No module named 'llmlens'`: run commands from the project folder (the one
  with `README.md`), with `.venv` active.
- `already holds raw data`: `generate` never mixes two datasets in one folder. Use another
  `--data-dir`, or delete that folder yourself.
- Dashboard says the database is busy: a pipeline command is writing. Wait, then reload.

### Package versions

`pyarrow` is pinned to 26.0.1 because Streamlit requires a version below 27 (phase 4).
`dbt-core` 1.12.8 and `dbt-duckdb` 1.12.0 (phase 5) install next to DuckDB 2.0.1 without changing
any pinned version. They lower two indirect packages (protobuf 7 to 6, python-dateutil 4 to 2.9);
`pip check` reports no conflicts. dbt runs only through `python -m llmlens transform`, which
points it at the chosen data folder and turns off its usage statistics. No `dbt deps` is needed:
the project uses no dbt packages (they download from GitHub).
Changing pyarrow changes the bytes of generated Parquet files (the writer stamps its version)
but not their values; see `tests/test_generate.py`.

## Dataset size by RAM

| RAM | Development | Phase 6 benchmark |
|---|---|---|
| 8 GB | 1 million rows | Start at 5 million |
| 16 GB or more | 1 million rows | Start at 20 million |

These are cautious starting points. Generate one day at a time so memory use stays low, and check
free disk space before making a large dataset.

## Phase 6: Spark and Iceberg (optional engine)

DuckDB stays the default engine, so a fresh clone works **without Java**: `pip install -r
requirements.txt` installs PySpark, but nothing starts Spark unless you pass `--engine spark`.

Working versions (checked against the official docs, 2026-12-30): Spark **4.1.4** (Scala 2.13),
Iceberg **1.12.0** (`iceberg-spark-runtime-4.1_2.13`), Java **21** (17 also works), DuckDB 2.0.1.
Spark 4.2 and 4.3 exist, but Iceberg has no runtime for them yet.

**Java.** Spark looks for Java 17 or 21 in `JAVA_HOME`, then in Homebrew's `openjdk@21`
(`/opt/homebrew/opt/openjdk@21`). It sets `JAVA_HOME` only for its own process: your shell is not
changed. The `java` command on a Mac's PATH is often a placeholder with no Java behind it; that is fine.

**Downloads on first use (both free, both once):**
- the Iceberg runtime jar (46 MB) from Maven Central into `jars/`, checked against a fixed SHA-256
- DuckDB's `iceberg` and `avro` extensions into `.duckdb_extensions/` (automatic installs are off,
  so nothing goes to `~/.duckdb`)

**Run it** (Iceberg tables go to `<data-dir>/warehouse/`):

```bash
python -m llmlens ingest --engine spark --data-dir data/dev-spark
python -m llmlens check --engine spark --data-dir data/dev-spark
python -m llmlens transform --engine spark --data-dir data/dev-spark
python -m llmlens detect --data-dir data/dev-spark
```

Spark runs in local mode, listens on 127.0.0.1 only (its web UI too), and runs in UTC.
Tests: `pytest -m "not spark"` runs the fast tests only; plain `pytest` runs everything, and skips
the Spark tests with a message if Java 17 or 21 is not found.

## Phase 7: Airflow (optional)

Airflow 3.4.1 runs in its own environment, `.venv-airflow`, because it pins many packages
(its pyarrow pin, 25.0.1, differs from the project's 26.0.1). DAG tasks run the project's `.venv`.

**Install** (about 300 MB, from PyPI). Airflow's official constraints file for Airflow 3.4.1 and
Python 3.11 is in the repository at `constraints/airflow-3.4.1-py3.11.txt`
(SHA-256 `522bc0338cf247c97eff7b6bd39fc5b7a2412d3e925efd3b304eef50ee26584b`), so nothing is
downloaded from GitHub:

```bash
shasum -a 256 constraints/airflow-3.4.1-py3.11.txt      # compare with the hash above
python3.11 -m venv .venv-airflow
.venv-airflow/bin/pip install "apache-airflow==3.4.1" --constraint constraints/airflow-3.4.1-py3.11.txt
.venv-airflow/bin/pip install "pytest==9.2.0" --constraint constraints/airflow-3.4.1-py3.11.txt   # for the DAG tests
```

**Run.** Always go through `airflow/airflow.sh`: it sets `AIRFLOW_HOME=airflow_home/` (never
`~/airflow`), turns example DAGs off and binds the web UI to 127.0.0.1.

```bash
airflow/start.sh                       # DAG processor, scheduler, web UI at http://127.0.0.1:8080
airflow/airflow.sh dags unpause llmlens_pipeline
airflow/airflow.sh dags trigger llmlens_pipeline -c '{"data_dir": "data/dev"}'
airflow/airflow.sh dags trigger llmlens_pipeline -c '{"data_dir": "data/dev", "start_date": "2026-11-10", "end_date": "2026-11-12"}'   # backfill
airflow/stop.sh
```

The web UI user is `admin`; Airflow generates its password into
`airflow_home/simple_auth_manager_passwords.json.generated` (ignored by Git, never committed).
`LLMLENS_AIRFLOW_DATA_DIR` changes the default data folder of the DAG, and `LLMLENS_AIRFLOW_PORT`
the port.

- The scheduler runs with `--skip-serve-logs`: Airflow's worker log server always listens on every
  network address. With the LocalExecutor the web UI reads task logs from local files instead.
- `airflow standalone` is not used, for the same reason.
- Airflow 3.4.1 has no usage-data collection to turn off (checked in its code); StatsD and
  OpenTelemetry are off by default.
- The default SQLite database is fine here. It is not suitable for production.

**Tests:** `.venv-airflow/bin/python -m pytest tests/test_dag.py` (10 tests, about 15 seconds, with a
temporary `AIRFLOW_HOME`). In `.venv` they are skipped.

## Phase 8: Ollama (not built)

Not built, because this phase was optional. Nothing to install.

## Common problems

| Problem | Likely cause |
|---|---|
| `database is locked` or a lock conflict from DuckDB | Another process, often the dashboard, has the file open |
| `command not found` for a tool that was installed | The virtual environment is not active |
| Spark fails at startup | No Java 17 or 21: install it or set `JAVA_HOME` (the DuckDB engine does not need Java) |
| Iceberg class not found | Runtime package does not match the Spark or Scala version |
| Airflow import errors | Installed without the constraints file, or in the wrong environment |
| A `~/airflow` folder appears | Airflow was run without `airflow/airflow.sh`, so `AIRFLOW_HOME` was not set |
