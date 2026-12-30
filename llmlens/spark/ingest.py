"""Phase 6: the clean step in PySpark, writing Iceberg tables (docs/ARCHITECTURE.md, "Ingestion design
(phase 6)"). Same rules, deduplication and cost as the DuckDB version (llmlens/ingest.py).

All new raw files are read as ONE Spark batch:
  1. check every new file (unchanged hash rule, schema) before writing anything
  2. give each row its quarantine reason (the same 11 rules, in the same order)
  3. valid rows: keep the first row per trace_id by (source_file, row position), drop trace_ids that
     are already in clean_traces
  4. write, in this order, each as one Iceberg commit:
       model_prices (today's prices)  ->  MERGE clean_traces on trace_id
       ->  MERGE quarantine on (source_file, row_number)  ->  append ingest_manifest LAST
  5. count each file's clean, quarantined and duplicate rows directly from the input and the final
     tables (never as a subtraction), check they add up to the raw rows, then write the manifest

An Iceberg commit covers one table, so a crash can stop between writes. The files are then not in the
manifest, the rerun processes them again, and both MERGEs skip rows that are already there.
Iceberg does not enforce unique keys, so every run ends by counting duplicate keys.
"""

import logging
from datetime import datetime
from pathlib import Path

from llmlens import config
from llmlens.clean_layer import NAMESPACE, warehouse_dir
from llmlens.ingest import FileResult, IngestError, check_schema, file_hash, find_raw_files

log = logging.getLogger(__name__)

RAW_COLUMNS = [field.name for field in config.RAW_SCHEMA]
RAW_DDL = ("trace_id STRING, ts TIMESTAMP, source STRING, feature STRING, model STRING, prompt_tokens BIGINT, "
           "completion_tokens BIGINT, latency_ms DOUBLE, status STRING, error_type STRING, quality_score DOUBLE")

TABLE_DDL = {
    "clean_traces": """trace_id STRING, ts TIMESTAMP, source STRING, feature STRING, model STRING,
        prompt_tokens BIGINT, completion_tokens BIGINT, latency_ms DOUBLE, status STRING, error_type STRING,
        quality_score DOUBLE, cost_usd DOUBLE, source_file STRING, ingested_at TIMESTAMP""",
    "quarantine": """trace_id STRING, ts TIMESTAMP, source STRING, feature STRING, model STRING,
        prompt_tokens BIGINT, completion_tokens BIGINT, latency_ms DOUBLE, status STRING, error_type STRING,
        quality_score DOUBLE, reason STRING, source_file STRING, row_number BIGINT, ingested_at TIMESTAMP""",
    "ingest_manifest": """source_file STRING, file_hash STRING, rows_raw BIGINT, rows_clean BIGINT,
        rows_quarantined BIGINT, rows_duplicate BIGINT, ingested_at TIMESTAMP""",
    "model_prices": "model STRING, input_price DOUBLE, output_price DOUBLE",
}
PARTITIONING = {"clean_traces": "PARTITIONED BY (days(ts))"}

# The same rules, in the same order, as llmlens/sql/stage_file.sql. NULL first in every rule.
# Spark has no isinf(), so infinity is compared directly. Spark, like DuckDB, sorts NaN above every
# number, so `latency_ms <= 0` is false for NaN: isnan() catches it.
REASON_SQL = """
CASE
    WHEN trace_id IS NULL OR trace_id = ''
        THEN 'missing_trace_id'
    WHEN ts IS NULL
        THEN 'missing_ts'
    WHEN ts > _ingested_at + INTERVAL 1 DAY
        THEN 'future_ts'
    WHEN source IS NULL OR source NOT IN ('synthetic', 'ollama')
        THEN 'invalid_source'
    WHEN feature IS NULL OR feature = ''
        THEN 'missing_feature'
    WHEN model IS NULL OR (source = 'synthetic' AND model NOT IN ({priced}))
        THEN 'unknown_model'
    WHEN prompt_tokens IS NULL OR completion_tokens IS NULL OR prompt_tokens < 0 OR completion_tokens < 0
        THEN 'invalid_tokens'
    WHEN latency_ms IS NULL OR isnan(latency_ms) OR latency_ms = double('inf') OR latency_ms = double('-inf')
         OR latency_ms <= 0
        THEN 'invalid_latency'
    WHEN status IS NULL OR status NOT IN ('ok', 'error')
        THEN 'invalid_status'
    WHEN quality_score IS NOT NULL AND (isnan(quality_score) OR quality_score < 0 OR quality_score > 1)
        THEN 'invalid_quality'
    WHEN (status = 'ok' AND error_type IS NOT NULL) OR (status = 'error' AND error_type IS NULL)
        THEN 'inconsistent_error'
END
"""

COST_SQL = """CASE WHEN source = 'ollama' THEN 0.0
                   ELSE (prompt_tokens * input_price + completion_tokens * output_price) / 1000000 END"""


CLEAN_COLUMNS = RAW_COLUMNS + ["cost_usd", "source_file", "ingested_at"]
QUARANTINE_COLUMNS = RAW_COLUMNS + ["reason", "source_file", "row_number", "ingested_at"]


def insert_columns(columns: list[str]) -> str:
    """INSERT with named columns, not INSERT *: a column added to the table later (schema evolution)
    is simply left NULL for new rows instead of breaking the merge."""
    return f"INSERT ({', '.join(columns)}) VALUES ({', '.join('s.' + c for c in columns)})"


def write_step(table: str) -> None:
    """Called after each table write. Does nothing; tests replace it to simulate a crash between writes."""


def table_name(catalog: str, table: str) -> str:
    return f"{catalog}.{NAMESPACE}.{table}"


def create_tables(spark, catalog: str) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{NAMESPACE}")
    for table, columns in TABLE_DDL.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name(catalog, table)} ({columns}) USING iceberg "
                  f"{PARTITIONING.get(table, '')} TBLPROPERTIES ('format-version' = '2')")


def read_batch(spark, paths: list[Path], ingested_at: datetime, prices: dict):
    """All new files in one DataFrame, with source_file, the row's original position and its reason."""
    from pyspark.sql import functions as F

    df = spark.read.schema(RAW_DDL).parquet(*[str(p) for p in paths])
    priced = ", ".join("'" + m.replace("'", "''") + "'" for m in prices)
    return (df
            .withColumn("source_file", F.regexp_extract(F.col("_metadata.file_path"), r"/raw/(dt=[^/]+/[^/]+)$", 1))
            # The position Spark reads from the Parquet file itself, never a number made after a shuffle.
            .withColumn("row_number", F.col("_metadata.row_index"))
            .withColumn("_ingested_at", F.lit(ingested_at))
            .withColumn("reason", F.expr(REASON_SQL.format(priced=priced))))


def new_files(spark, catalog: str, data_dir: Path) -> tuple[list[tuple[Path, str, str]], int]:
    """(path, source_file, hash) of files not yet in the manifest. Fails loudly if a loaded file changed."""
    raw_dir = data_dir / config.RAW_DIR_NAME
    files = find_raw_files(data_dir)
    loaded = {r.source_file: r.file_hash for r in
              spark.table(table_name(catalog, "ingest_manifest")).select("source_file", "file_hash").collect()}
    on_disk = {p.relative_to(raw_dir).as_posix() for p in files}
    for missing in sorted(set(loaded) - on_disk):
        log.warning("%s is in the manifest but no longer in %s", missing, raw_dir)
    todo, skipped = [], 0
    for path in files:
        source_file = path.relative_to(raw_dir).as_posix()
        digest = file_hash(path)
        if source_file in loaded:
            if loaded[source_file] != digest:
                raise IngestError(f"{source_file} changed after it was loaded (hash {loaded[source_file][:12]}... "
                                  f"is now {digest[:12]}...). Raw files must never change. Stopping.")
            skipped += 1
            continue
        todo.append((path, source_file, digest))
    return todo, skipped


def count_per_file(spark, catalog: str, staged, batch_files: list[str]) -> dict[str, dict[str, int]]:
    """Clean, quarantined and duplicate rows per file, each measured directly."""
    from pyspark.sql import Window, functions as F

    clean = spark.table(table_name(catalog, "clean_traces"))
    quarantine = spark.table(table_name(catalog, "quarantine"))
    in_batch = F.col("source_file").isin(batch_files)
    counts = {f: {"clean": 0, "quarantined": 0, "duplicate": 0} for f in batch_files}
    for r in clean.where(in_batch).groupBy("source_file").count().collect():
        counts[r.source_file]["clean"] = r["count"]
    for r in quarantine.where(in_batch).groupBy("source_file").count().collect():
        counts[r.source_file]["quarantined"] = r["count"]
    # A valid row is a duplicate unless it is the row kept in clean_traces: the first valid copy of its
    # trace_id in its file, in the file that clean_traces names for that trace_id.
    in_file = Window.partitionBy("source_file", "trace_id").orderBy("row_number")
    valid = (staged.where(F.col("reason").isNull())
             .select("trace_id", "source_file", F.row_number().over(in_file).alias("copy_in_file")))
    kept = clean.select("trace_id", F.col("source_file").alias("kept_file"))
    dups = (valid.join(kept, "trace_id", "left")
            .where((F.col("copy_in_file") > 1) | F.col("kept_file").isNull()
                   | (F.col("kept_file") != F.col("source_file")))
            .groupBy("source_file").count().collect())
    for r in dups:
        counts[r.source_file]["duplicate"] = r["count"]
    return counts


def duplicate_keys(spark, catalog: str) -> dict[str, int]:
    """Iceberg does not enforce unique keys: count them after every run."""
    def dup(table: str, keys: str) -> int:
        return spark.sql(f"SELECT count(*) AS n FROM (SELECT {keys} FROM {table_name(catalog, table)} "
                         f"GROUP BY {keys} HAVING count(*) > 1)").first().n
    return {"clean_traces.trace_id": dup("clean_traces", "trace_id"),
            "quarantine.(source_file, row_number)": dup("quarantine", "source_file, row_number"),
            "ingest_manifest.source_file": dup("ingest_manifest", "source_file")}


def ingest(data_dir: Path, ingested_at: datetime) -> list[FileResult]:
    from pyspark.sql import Window, functions as F

    from llmlens.spark.session import catalog_for, get_spark

    if ingested_at.tzinfo is None:
        raise ValueError("ingested_at must be a UTC time with tzinfo")
    spark = get_spark()
    catalog = catalog_for(warehouse_dir(data_dir))
    find_raw_files(data_dir)  # fails early with a clear message if there is no raw folder
    create_tables(spark, catalog)
    todo, skipped = new_files(spark, catalog, data_dir)
    rows_raw = {source_file: check_schema(path, source_file) for path, source_file, _ in todo}
    prices = config.load_prices()

    # 1. today's prices (rows already loaded keep their cost)
    prices_df = spark.createDataFrame([(m, i, o) for m, (i, o) in prices.items()],
                                      "model STRING, input_price DOUBLE, output_price DOUBLE")
    spark.sparkContext.setJobDescription("1 write model_prices")  # names the step in the Spark UI
    prices_df.writeTo(table_name(catalog, "model_prices")).overwrite(F.lit(True))
    write_step("model_prices")

    results: list[FileResult] = []
    if todo:
        staged = read_batch(spark, [p for p, _, _ in todo], ingested_at, prices).persist()
        batch_files = [s for _, s, _ in todo]
        spark.sparkContext.setJobDescription("2 read raw files, apply rules, cache")  # names the step in the Spark UI
        found = {r.source_file: r["count"] for r in staged.groupBy("source_file").count().collect()}
        if found != rows_raw:
            raise IngestError(f"Spark read different files or row counts than expected: {found} vs {rows_raw}")

        # 2. valid rows: first copy per trace_id by file path then row position, minus trace_ids already loaded
        first = Window.partitionBy("trace_id").orderBy("source_file", "row_number")
        new_clean = (staged.where(F.col("reason").isNull())
                     .withColumn("_copy", F.row_number().over(first)).where(F.col("_copy") == 1)
                     .join(spark.table(table_name(catalog, "clean_traces")).select("trace_id"), "trace_id", "left_anti")
                     .join(F.broadcast(prices_df), "model", "left")
                     .select(*RAW_COLUMNS, F.expr(COST_SQL).alias("cost_usd"), "source_file",
                             F.col("_ingested_at").alias("ingested_at")))
        new_clean.createOrReplaceTempView("llmlens_new_clean")
        spark.sparkContext.setJobDescription("3 MERGE clean_traces")  # names the step in the Spark UI
        spark.sql(f"MERGE INTO {table_name(catalog, 'clean_traces')} t USING llmlens_new_clean s "
                  f"ON t.trace_id = s.trace_id WHEN NOT MATCHED THEN {insert_columns(CLEAN_COLUMNS)}")
        write_step("clean_traces")

        # 3. quarantined rows, exactly as they arrived
        (staged.where(F.col("reason").isNotNull())
         .select(*RAW_COLUMNS, "reason", "source_file", "row_number", F.col("_ingested_at").alias("ingested_at"))
         .createOrReplaceTempView("llmlens_new_quarantine"))
        spark.sparkContext.setJobDescription("4 MERGE quarantine")  # names the step in the Spark UI
        spark.sql(f"MERGE INTO {table_name(catalog, 'quarantine')} t USING llmlens_new_quarantine s "
                  "ON t.source_file = s.source_file AND t.row_number = s.row_number "
                  f"WHEN NOT MATCHED THEN {insert_columns(QUARANTINE_COLUMNS)}")
        write_step("quarantine")

        # 4. counts measured directly, checked, then the manifest LAST
        spark.sparkContext.setJobDescription("5 count rows per file")  # names the step in the Spark UI
        counts = count_per_file(spark, catalog, staged, batch_files)
        for path, source_file, digest in todo:
            c = counts[source_file]
            result = FileResult(source_file, rows_raw[source_file], c["clean"], c["quarantined"], c["duplicate"])
            if result.rows_raw != result.rows_clean + result.rows_quarantined + result.rows_duplicate:
                raise IngestError(f"{source_file} does not reconcile: {result}. The manifest was not written, "
                                  "so a rerun processes the file again.")
            results.append(result)
        manifest = spark.createDataFrame(
            [(r.source_file, d, r.rows_raw, r.rows_clean, r.rows_quarantined, r.rows_duplicate, ingested_at)
             for r, (_, _, d) in zip(results, todo)],
            "source_file STRING, file_hash STRING, rows_raw BIGINT, rows_clean BIGINT, rows_quarantined BIGINT, "
            "rows_duplicate BIGINT, ingested_at TIMESTAMP")
        spark.sparkContext.setJobDescription("6 write ingest_manifest")  # names the step in the Spark UI
        manifest.createOrReplaceTempView("llmlens_new_manifest")
        spark.sql(f"INSERT INTO {table_name(catalog, 'ingest_manifest')} ({', '.join(manifest.columns)}) "
                  f"SELECT * FROM llmlens_new_manifest")
        write_step("ingest_manifest")
        staged.unpersist()
        for r in results:
            log.info("Loaded %s: %d raw = %d clean + %d quarantined + %d duplicate", r.source_file,
                     r.rows_raw, r.rows_clean, r.rows_quarantined, r.rows_duplicate)

    spark.sparkContext.setJobDescription("7 count duplicate keys")  # names the step in the Spark UI
    dups = duplicate_keys(spark, catalog)
    if any(dups.values()):
        raise IngestError(f"Duplicate keys in the Iceberg tables: {dups}")
    log.info("Done (Spark): %d new files loaded in one batch, %d already loaded and skipped; duplicate keys: 0",
             len(results), skipped)
    if results:
        log.info("This run: %d raw = %d clean + %d quarantined + %d duplicate",
                 sum(r.rows_raw for r in results), sum(r.rows_clean for r in results),
                 sum(r.rows_quarantined for r in results), sum(r.rows_duplicate for r in results))
    return results
