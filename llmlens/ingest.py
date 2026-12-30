"""Phase 2: load new raw files into the clean layer.

For each raw file not yet loaded, in path order, inside ONE transaction:
  1. read it and give every row its quarantine reason (sql/stage_file.sql)
  2. put bad rows in `quarantine`
  3. drop duplicates: later copies inside the file, and trace_ids already in `clean_traces`
  4. put the rest in `clean_traces`, with cost_usd from `model_prices`
  5. check rows_raw = clean + quarantined + duplicate, with each count measured on its own
  6. write the manifest row, then COMMIT

A crash before COMMIT leaves the file fully unloaded, so a rerun loads it once.
The design is in docs/ARCHITECTURE.md "Ingestion design (phase 2)".

Backfill (phase 7, `backfill()`): rebuild the files of a range of dt= folders from raw. Their clean,
quarantine and manifest rows are deleted and reloaded in ONE transaction, so a failure leaves the old
state untouched. See docs/ARCHITECTURE.md "Backfill (phase 7)".
"""

import hashlib
import logging
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from llmlens import config

log = logging.getLogger(__name__)

SQL_DIR = Path(__file__).parent / "sql"
DB_FILE_NAME = "llmlens.duckdb"

RAW_COLUMNS = ", ".join(field.name for field in config.RAW_SCHEMA)

INSERT_QUARANTINE = f"""
INSERT INTO quarantine
SELECT {RAW_COLUMNS}, reason, $source_file, row_number, $ingested_at
FROM staged
WHERE reason IS NOT NULL
"""

COUNT_DUPLICATES = """
SELECT
    count(*) FILTER (WHERE copy_in_file > 1) AS in_file,
    count(*) FILTER (WHERE copy_in_file = 1
                     AND trace_id IN (SELECT trace_id FROM clean_traces)) AS already_loaded
FROM staged
WHERE reason IS NULL
"""

# Ollama models run locally and cost nothing. Synthetic models always have a price,
# because rows without one are quarantined as unknown_model.
INSERT_CLEAN = f"""
INSERT INTO clean_traces
SELECT
    {", ".join("s." + field.name for field in config.RAW_SCHEMA)},
    CASE WHEN s.source = 'ollama' THEN 0.0
         ELSE (s.prompt_tokens * p.input_price + s.completion_tokens * p.output_price) / 1000000
    END AS cost_usd,
    $source_file,
    $ingested_at
FROM staged AS s
LEFT JOIN model_prices AS p USING (model)
WHERE s.reason IS NULL
  AND s.copy_in_file = 1
  AND s.trace_id NOT IN (SELECT trace_id FROM clean_traces)
"""

INSERT_MANIFEST = """
INSERT INTO ingest_manifest VALUES
    ($source_file, $file_hash, $rows_raw, $rows_clean, $rows_quarantined, $rows_duplicate, $ingested_at)
"""


class IngestError(Exception):
    """A file that cannot be loaded. The run stops there; earlier files stay loaded."""


@dataclass(frozen=True)
class FileResult:
    source_file: str
    rows_raw: int
    rows_clean: int
    rows_quarantined: int
    rows_duplicate: int


# ---------------------------------------------------------------- helpers


def db_path(data_dir: Path) -> Path:
    return data_dir / DB_FILE_NAME


def connect(data_dir: Path, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(str(db_path(data_dir)), read_only=read_only)
    con.execute("SET TimeZone = 'UTC'")
    return con


def find_raw_files(data_dir: Path) -> list[Path]:
    """Raw files in load order: only raw/dt=*/*.parquet, never _tmp/ or hidden files like .DS_Store."""
    raw_dir = data_dir / config.RAW_DIR_NAME
    if not raw_dir.is_dir():
        raise IngestError(f"No raw folder at {raw_dir}. Run `python -m llmlens generate` first.")
    files = [p for p in raw_dir.glob("dt=*/*.parquet") if p.is_file() and not p.name.startswith(".")]
    return sorted(files, key=lambda p: p.relative_to(raw_dir).as_posix())


def file_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def check_schema(path: Path, source_file: str) -> int:
    """Return the file's row count, or fail if it is unreadable or has the wrong columns."""
    try:
        metadata = pq.read_metadata(path)
    except Exception as exc:  # pyarrow raises several types for broken files
        raise IngestError(f"{source_file} cannot be read as Parquet: {exc}") from exc
    schema = metadata.schema.to_arrow_schema()
    if not schema.equals(config.RAW_SCHEMA, check_metadata=False):
        raise IngestError(f"{source_file} has the wrong schema.\nExpected:\n{config.RAW_SCHEMA}\n"
                          f"Found:\n{schema}")
    return metadata.num_rows


def setup_database(con: duckdb.DuckDBPyConnection) -> None:
    """Create tables if needed, and load today's prices. Rows already loaded keep their cost."""
    con.execute((SQL_DIR / "schema.sql").read_text())
    prices = config.load_prices()
    con.execute("BEGIN")
    con.execute("DELETE FROM model_prices")
    con.executemany("INSERT INTO model_prices VALUES (?, ?, ?)",
                    [(model, inp, out) for model, (inp, out) in prices.items()])
    con.execute("COMMIT")


def stage(con: duckdb.DuckDBPyConnection, path: Path, ingested_at: datetime) -> None:
    """Run sql/stage_file.sql with DuckDB's statistics_propagation optimizer turned off.

    Why: DuckDB 2.0.1 uses the Parquet min/max statistics to decide what a column can contain. pyarrow
    leaves NaN out of those statistics, so for a file whose other values are all finite DuckDB concludes
    that isnan() is always false and drops the check: a NaN latency or quality got no quarantine reason
    (found in phase 6 by comparing with Spark; DECISIONS 52). Only this one query runs without the
    optimizer, and the previous setting is restored afterwards, even if the query fails.
    """
    previous = con.execute("SELECT current_setting('disabled_optimizers')").fetchone()[0]
    con.execute("SET disabled_optimizers = 'statistics_propagation'")
    try:
        con.execute((SQL_DIR / "stage_file.sql").read_text(), {"path": str(path), "ingested_at": ingested_at})
    finally:
        con.execute("SET disabled_optimizers = $previous", {"previous": previous})


def _before_commit(source_file: str) -> None:
    """Does nothing. Tests replace it to simulate a crash just before COMMIT."""


# ---------------------------------------------------------------- loading


def load_rows(con: duckdb.DuckDBPyConnection, path: Path, source_file: str, digest: str,
              ingested_at: datetime, rows_raw: int, before_insert=None) -> FileResult:
    """Load one file. Runs inside the caller's transaction and does not commit."""
    params = {"source_file": source_file, "ingested_at": ingested_at}
    try:
        stage(con, path, ingested_at)
        if before_insert:
            before_insert(con, source_file)
        rows_quarantined = con.execute(INSERT_QUARANTINE, params).fetchone()[0]
        dup_in_file, dup_already_loaded = con.execute(COUNT_DUPLICATES).fetchone()
        rows_duplicate = dup_in_file + dup_already_loaded
        rows_clean = con.execute(INSERT_CLEAN, params).fetchone()[0]

        if rows_raw != rows_clean + rows_quarantined + rows_duplicate:
            raise IngestError(
                f"{source_file} does not reconcile: {rows_raw} raw rows, but {rows_clean} clean + "
                f"{rows_quarantined} quarantined + {rows_duplicate} duplicate = "
                f"{rows_clean + rows_quarantined + rows_duplicate}. Nothing was loaded from this file."
            )

        con.execute(INSERT_MANIFEST, {**params, "file_hash": digest, "rows_raw": rows_raw,
                                      "rows_clean": rows_clean, "rows_quarantined": rows_quarantined,
                                      "rows_duplicate": rows_duplicate})
    finally:
        con.execute("DROP TABLE IF EXISTS staged")
    return FileResult(source_file, rows_raw, rows_clean, rows_quarantined, rows_duplicate)


def load_file(con: duckdb.DuckDBPyConnection, path: Path, source_file: str, digest: str,
              ingested_at: datetime) -> FileResult:
    """Load one new file in its own transaction."""
    rows_raw = check_schema(path, source_file)
    con.execute("BEGIN")
    try:
        result = load_rows(con, path, source_file, digest, ingested_at, rows_raw)
        _before_commit(source_file)
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise
    return result


def ingest(data_dir: Path, ingested_at: datetime) -> list[FileResult]:
    """Load every new raw file. Stops at the first file that fails; files before it stay loaded."""
    if ingested_at.tzinfo is None:
        raise ValueError("ingested_at must be a UTC time with tzinfo")
    raw_dir = data_dir / config.RAW_DIR_NAME
    files = find_raw_files(data_dir)

    con = connect(data_dir)
    try:
        setup_database(con)
        loaded = dict(con.execute("SELECT source_file, file_hash FROM ingest_manifest").fetchall())
        on_disk = {p.relative_to(raw_dir).as_posix() for p in files}
        for missing in sorted(set(loaded) - on_disk):
            log.warning("%s is in the manifest but no longer in %s", missing, raw_dir)

        results = []
        skipped = 0
        for path in files:
            source_file = path.relative_to(raw_dir).as_posix()
            digest = file_hash(path)
            if source_file in loaded:
                if loaded[source_file] != digest:
                    raise IngestError(
                        f"{source_file} changed after it was loaded (hash {loaded[source_file][:12]}... "
                        f"is now {digest[:12]}...). Raw files must never change. Stopping."
                    )
                skipped += 1
                continue
            result = load_file(con, path, source_file, digest, ingested_at)
            log.info("Loaded %s: %d raw = %d clean + %d quarantined + %d duplicate", source_file,
                     result.rows_raw, result.rows_clean, result.rows_quarantined, result.rows_duplicate)
            results.append(result)
    finally:
        con.close()

    log.info("Done: %d new files loaded, %d already loaded and skipped", len(results), skipped)
    if results:
        log.info("This run: %d raw = %d clean + %d quarantined + %d duplicate",
                 sum(r.rows_raw for r in results), sum(r.rows_clean for r in results),
                 sum(r.rows_quarantined for r in results), sum(r.rows_duplicate for r in results))
    return results


# ---------------------------------------------------------------- backfill (phase 7)

IN_RANGE = "split_part(source_file, '/', 1) BETWEEN $first AND $last"

# A valid first copy in a rebuilt file whose trace_id stays in clean_traces from a LATER file outside
# the range. A clean run would keep the copy in the earlier file (path order), so rebuilding only the
# range would have to change rows and counts of a file outside it. Rejected instead (see backfill()).
KEPT_LATER_OUTSIDE = """
SELECT c.source_file, count(*) AS n
FROM staged AS s
JOIN clean_traces AS c USING (trace_id)
WHERE s.reason IS NULL AND s.copy_in_file = 1 AND c.source_file > $source_file
GROUP BY 1 ORDER BY 1
"""


def _before_backfill_commit() -> None:
    """Does nothing. Tests replace it to simulate a crash just before the backfill COMMIT."""


def files_in_range(data_dir: Path, start: date, end: date) -> list[Path]:
    """Raw files whose dt= folder is between start and end (inclusive). Chosen by folder, not by ts."""
    raw_dir = data_dir / config.RAW_DIR_NAME
    first, last = f"dt={start.isoformat()}", f"dt={end.isoformat()}"
    return [p for p in find_raw_files(data_dir) if first <= p.relative_to(raw_dir).parts[0] <= last]


def backfill(data_dir: Path, start: date, end: date, ingested_at: datetime) -> list[FileResult]:
    """Rebuild the dt= folders start..end from raw: delete their clean, quarantine and manifest rows
    and load the files again, in path order, all in ONE transaction.

    Duplicates across the range boundary:
      * a copy in a file BEFORE the range (by path) keeps its clean row; copies in the range count as
        duplicates, exactly as in a clean run
      * a copy in a file AFTER the range that was counted as a duplicate stays a duplicate, because
        the copy in the range is loaded again
      * a trace_id kept in clean_traces from a file AFTER the range that also has a valid copy in the
        range can only happen if files arrived out of path order. Rebuilding only the range cannot
        match a clean run then, so the backfill stops, changes nothing and names the later files.
    """
    if ingested_at.tzinfo is None:
        raise ValueError("ingested_at must be a UTC time with tzinfo")
    if start > end:
        raise IngestError(f"--start-date {start} is after --end-date {end}")
    raw_dir = data_dir / config.RAW_DIR_NAME
    files = files_in_range(data_dir, start, end)
    if not files:
        raise IngestError(f"No raw files in dt={start} to dt={end} under {raw_dir}")
    rows_raw = {p: check_schema(p, p.relative_to(raw_dir).as_posix()) for p in files}  # all checked before any write
    bounds = {"first": f"dt={start.isoformat()}", "last": f"dt={end.isoformat()}"}

    con = connect(data_dir)
    try:
        setup_database(con)
        on_disk = {p.relative_to(raw_dir).as_posix() for p in files}
        listed = {r[0] for r in con.execute(f"SELECT source_file FROM ingest_manifest WHERE {IN_RANGE}", bounds).fetchall()}
        if listed - on_disk:
            raise IngestError(f"In the manifest but missing from raw, so they cannot be rebuilt: {sorted(listed - on_disk)}")

        def reject_kept_later(con: duckdb.DuckDBPyConnection, source_file: str) -> None:
            later = con.execute(KEPT_LATER_OUTSIDE, {"source_file": source_file}).fetchall()
            if later:
                files_list = ", ".join(f"{f} ({n} trace_ids)" for f, n in later)
                newest = max(f for f, _ in later).split("/")[0].removeprefix("dt=")
                raise IngestError(
                    f"Backfill stopped, nothing changed: trace_ids with a valid copy in {source_file} are kept in "
                    f"clean_traces from later files outside the range: {files_list}. Those files were loaded "
                    f"before {source_file}, so a range rebuild cannot match a clean run. Use --end-date {newest} "
                    f"or later to rebuild them too.")

        con.execute("BEGIN")
        try:
            deleted = {t: con.execute(f"DELETE FROM {t} WHERE {IN_RANGE}", bounds).fetchone()[0]
                       for t in ("clean_traces", "quarantine", "ingest_manifest")}
            log.info("Backfill dt=%s to dt=%s: removed %s", start, end, deleted)
            results = []
            for path in files:
                source_file = path.relative_to(raw_dir).as_posix()
                results.append(load_rows(con, path, source_file, file_hash(path), ingested_at, rows_raw[path],
                                         before_insert=reject_kept_later))
            _before_backfill_commit()
            con.execute("COMMIT")
        except BaseException:
            con.execute("ROLLBACK")
            raise
    finally:
        con.close()

    log.info("Backfill rebuilt %d files in one transaction: %d raw = %d clean + %d quarantined + %d duplicate",
             len(results), sum(r.rows_raw for r in results), sum(r.rows_clean for r in results),
             sum(r.rows_quarantined for r in results), sum(r.rows_duplicate for r in results))
    return results
