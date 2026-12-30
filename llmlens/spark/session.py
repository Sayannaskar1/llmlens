"""Phase 6: one local Spark session with Iceberg, shared by every Spark step in a Python process.

- Java: $JAVA_HOME if it holds Java 17 or 21, else Homebrew's openjdk@21. Set for the Spark process
  only; the shell is never changed.
- Iceberg runtime jar: downloaded once from Maven Central into jars/, checked against a fixed SHA-256.
- Network: the driver, the block manager and the web UI listen on 127.0.0.1 only.
- Time: the session and the JVM run in UTC.
"""

import hashlib
import logging
import os
import re
import subprocess
import urllib.request
from pathlib import Path

from llmlens import config

log = logging.getLogger(__name__)

ICEBERG_VERSION = "1.12.0"
ICEBERG_JAR = f"iceberg-spark-runtime-4.1_2.13-{ICEBERG_VERSION}.jar"
ICEBERG_JAR_URL = ("https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/"
                   f"{ICEBERG_VERSION}/{ICEBERG_JAR}")
ICEBERG_JAR_SHA256 = "3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82"
JARS_DIR = config.PROJECT_ROOT / "jars"
SPARK_TMP_DIR = config.PROJECT_ROOT / ".spark"
HOMEBREW_JAVA_21 = Path("/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home")
SUPPORTED_JAVA = (17, 21)
LOCALHOST = "127.0.0.1"

_session = None
_catalogs: dict[str, str] = {}


class SparkUnavailable(Exception):
    """Spark cannot start here, for example because Java 17 or 21 is not installed."""


def java_major(java_home: Path) -> int | None:
    java = java_home / "bin" / "java"
    if not java.is_file():
        return None
    out = subprocess.run([str(java), "-version"], capture_output=True, text=True).stderr
    match = re.search(r'version "(\d+)', out)
    return int(match.group(1)) if match else None


def find_java_home() -> Path:
    candidates = [Path(os.environ["JAVA_HOME"])] if os.environ.get("JAVA_HOME") else []
    candidates.append(HOMEBREW_JAVA_21)
    for home in candidates:
        if java_major(home) in SUPPORTED_JAVA:
            return home
    raise SparkUnavailable("Spark needs Java 17 or 21. Set JAVA_HOME to it (see docs/SETUP.md, phase 6). "
                           "The default DuckDB engine does not need Java.")


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def iceberg_jar() -> Path:
    jar = JARS_DIR / ICEBERG_JAR
    if not jar.is_file():
        JARS_DIR.mkdir(exist_ok=True)
        log.info("Downloading %s once from Maven Central", ICEBERG_JAR)
        partial = jar.with_suffix(".part")
        urllib.request.urlretrieve(ICEBERG_JAR_URL, partial)
        partial.rename(jar)
    if sha256(jar) != ICEBERG_JAR_SHA256:
        raise SparkUnavailable(f"{jar} does not have the expected SHA-256. Delete it and run again.")
    return jar


def get_spark(ui: bool = False, shuffle_partitions: int | None = None, driver_memory: str = "4g",
              extra_conf: dict[str, str] | None = None):
    """The process's Spark session, started on first use. Later calls reuse it (their settings are ignored)."""
    global _session
    if _session is not None:
        return _session
    java_home = find_java_home()
    os.environ["JAVA_HOME"] = str(java_home)  # this Python process and its Spark child only
    os.environ["SPARK_LOCAL_IP"] = LOCALHOST  # the web UI binds to this address
    os.environ.setdefault("PYSPARK_PYTHON", os.sys.executable)
    from pyspark.sql import SparkSession

    SPARK_TMP_DIR.mkdir(exist_ok=True)
    java_options = f"-Duser.timezone=UTC -Dderby.system.home={SPARK_TMP_DIR}"
    builder = (SparkSession.builder.master("local[*]").appName("llmlens")
               .config("spark.jars", str(iceberg_jar()))
               .config("spark.sql.extensions",
                       "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
               .config("spark.driver.memory", driver_memory)
               .config("spark.driver.host", LOCALHOST)
               .config("spark.driver.bindAddress", LOCALHOST)
               .config("spark.ui.enabled", str(ui).lower())
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.driver.extraJavaOptions", java_options)
               .config("spark.local.dir", str(SPARK_TMP_DIR))
               .config("spark.sql.warehouse.dir", str(SPARK_TMP_DIR / "spark-warehouse")))
    if shuffle_partitions:
        builder = builder.config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    for key, value in (extra_conf or {}).items():  # used by the benchmark to change one setting at a time
        builder = builder.config(key, value)
    _session = builder.getOrCreate()
    _session.sparkContext.setLogLevel("ERROR")
    log.info("Spark %s started (Java %s, UI %s)", _session.version, java_major(java_home),
             _session.sparkContext.uiWebUrl if ui else "off")
    return _session


def catalog_for(warehouse: Path) -> str:
    """A Spark catalog name for this warehouse folder (one session serves many data folders)."""
    warehouse = warehouse.resolve()
    name = "wh_" + hashlib.sha1(str(warehouse).encode()).hexdigest()[:10]
    if name not in _catalogs:
        spark = get_spark()
        spark.conf.set(f"spark.sql.catalog.{name}", "org.apache.iceberg.spark.SparkCatalog")
        spark.conf.set(f"spark.sql.catalog.{name}.type", "hadoop")
        spark.conf.set(f"spark.sql.catalog.{name}.warehouse", str(warehouse))
        # Always read the newest metadata: another process (a crashed or parallel run) may have committed.
        spark.conf.set(f"spark.sql.catalog.{name}.cache-enabled", "false")
        _catalogs[name] = str(warehouse)
    return name


def stop_spark() -> None:
    global _session
    if _session is not None:
        _session.stop()
        _session = None
        _catalogs.clear()
