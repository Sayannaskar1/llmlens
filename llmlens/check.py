"""Check the clean layer against the raw files after an ingest.

Every line compares two numbers that were measured separately, and the command fails if any
line does not match. Expected totals can be passed in, for example for data/dev:

    python -m llmlens check --expect-clean 995000 --expect-quarantined 5000 \
        --expect-duplicates 10000 --expect-each-reason 500
"""

import logging
from dataclasses import dataclass
from pathlib import Path

import duckdb

from llmlens import config
from llmlens.clean_layer import CleanLayerError, connect_clean
from llmlens.ingest import db_path, find_raw_files

log = logging.getLogger(__name__)

ALL_REASONS = config.BAD_ROW_REASONS + ("inconsistent_error",)


@dataclass(frozen=True)
class Check:
    name: str
    expected: object
    actual: object

    @property
    def ok(self) -> bool:
        return self.expected == self.actual


def run_checks(data_dir: Path, expect_clean: int | None = None, expect_quarantined: int | None = None,
               expect_duplicates: int | None = None, expect_each_reason: int | None = None,
               engine: str = "duckdb") -> list[Check]:
    """The same checks for both engines: for Spark, the names below are views over the Iceberg tables."""
    if engine == "duckdb" and not db_path(data_dir).exists():
        return [Check("database exists", True, False)]
    raw_dir = data_dir / config.RAW_DIR_NAME
    files = find_raw_files(data_dir)
    try:
        con = connect_clean(data_dir, engine, read_only=True)
    except CleanLayerError:
        return [Check("Iceberg clean layer exists", True, False)]
    try:
        return _checks(con, raw_dir, files, expect_clean, expect_quarantined, expect_duplicates,
                       expect_each_reason)
    finally:
        con.close()


def _checks(con: duckdb.DuckDBPyConnection, raw_dir: Path, files: list[Path], expect_clean, expect_quarantined,
            expect_duplicates, expect_each_reason) -> list[Check]:
    one = lambda sql, params=None: con.execute(sql, params).fetchone()[0]
    checks = []

    raw_rows = one("SELECT count(*) FROM read_parquet($files)", {"files": [str(p) for p in files]}) if files else 0
    manifest_files = {row[0] for row in con.execute("SELECT source_file FROM ingest_manifest").fetchall()}
    disk_files = {p.relative_to(raw_dir).as_posix() for p in files}
    raw_m, clean_m, quar_m, dup_m = con.execute(
        "SELECT sum(rows_raw), sum(rows_clean), sum(rows_quarantined), sum(rows_duplicate) FROM ingest_manifest"
    ).fetchone()
    clean_rows = one("SELECT count(*) FROM clean_traces")
    quarantine_rows = one("SELECT count(*) FROM quarantine")

    checks.append(Check("files in manifest = raw files on disk", sorted(disk_files), sorted(manifest_files)))
    checks.append(Check("raw rows counted from Parquet files = manifest rows_raw", raw_rows, raw_m))
    checks.append(Check("clean_traces rows = manifest rows_clean", clean_m, clean_rows))
    checks.append(Check("quarantine rows = manifest rows_quarantined", quar_m, quarantine_rows))
    checks.append(Check("clean + quarantined + duplicate = raw rows", raw_rows,
                        (clean_rows or 0) + (quarantine_rows or 0) + (dup_m or 0)))
    checks.append(Check("files that reconcile (raw = clean + quarantined + duplicate)", len(manifest_files),
                        one("SELECT count(*) FROM ingest_manifest "
                            "WHERE rows_raw = rows_clean + rows_quarantined + rows_duplicate")))
    checks.append(Check("trace_ids that appear more than once in clean_traces", 0,
                        one("SELECT count(*) FROM (SELECT trace_id FROM clean_traces "
                            "GROUP BY trace_id HAVING count(*) > 1)")))
    checks.append(Check("quarantine rows with a known reason", quarantine_rows,
                        one("SELECT count(*) FROM quarantine WHERE reason IN "
                            f"({', '.join(repr(r) for r in ALL_REASONS)})")))

    if expect_clean is not None:
        checks.append(Check("clean rows (expected)", expect_clean, clean_rows))
    if expect_quarantined is not None:
        checks.append(Check("quarantined rows (expected)", expect_quarantined, quarantine_rows))
    if expect_duplicates is not None:
        checks.append(Check("duplicate rows (expected)", expect_duplicates, dup_m))
    if expect_each_reason is not None:
        counts = dict(con.execute("SELECT reason, count(*) FROM quarantine GROUP BY reason").fetchall())
        for reason in config.BAD_ROW_REASONS:
            checks.append(Check(f"quarantined as {reason}", expect_each_reason, counts.get(reason, 0)))
        # The generator never writes inconsistent rows (DATA_SPEC section 3).
        checks.append(Check("quarantined as inconsistent_error", 0, counts.get("inconsistent_error", 0)))
    return checks


def format_value(value: object) -> str:
    if isinstance(value, list):
        return f"{len(value)} files"
    if isinstance(value, int):
        return f"{value:,}"
    return str(value)
