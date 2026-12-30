"""Phase 6 benchmark: time the Spark ingest of data/bench (10 million rows), one setting at a time.

    python benchmarks/spark_ingest.py baseline mem8@8g adv16:spark.sql.adaptive.advisoryPartitionSizeInBytes=16m

Variants run interleaved (one run of each per round, 3 rounds), so a machine that slows down during
the session affects every variant alike; each round also gives a paired ratio against the first.

Each run is a fresh Python process (and JVM) with an empty warehouse, so runs do not share caches.
Before Spark stops, the run saves what its web UI shows, through the UI's REST API: time per step
(job description), and per stage the tasks, run time, input, shuffle and spill. After every run the
output is compared with the DuckDB engine's tables for the same data (data/bench-runs/duckdb).
Results: data/bench-runs/results/<label>.json
"""

import argparse
import json
import os
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
BENCH = ROOT / "data" / "bench"
RUNS = ROOT / "data" / "bench-runs"
RESULTS = RUNS / "results"

CHILD = r"""
import json, sys, time, urllib.request
from datetime import datetime, timezone
from pathlib import Path
from llmlens.spark.session import get_spark
from llmlens.spark import ingest as si

data_dir, conf, driver_memory, out = Path(sys.argv[1]), json.loads(sys.argv[2]), sys.argv[3], sys.argv[4]
t0 = time.perf_counter()
spark = get_spark(ui=True, driver_memory=driver_memory, extra_conf=conf)
started = time.perf_counter()
si.ingest(data_dir, datetime(2026, 12, 1, tzinfo=timezone.utc))
ingest_s = time.perf_counter() - started

ui = spark.sparkContext.uiWebUrl
app = spark.sparkContext.applicationId
get = lambda path: json.load(urllib.request.urlopen(f"{ui}/api/v1/applications/{app}/{path}", timeout=30))
jobs = get("jobs")
stages = get("stages?status=complete")
def ms(a, b):
    f = lambda t: datetime.strptime(t.replace("GMT", "+0000"), "%Y-%m-%dT%H:%M:%S.%f%z")
    return (f(b) - f(a)).total_seconds() * 1000
steps = {}
for j in jobs:
    d = j.get("description", "?")
    if "completionTime" in j:
        steps.setdefault(d, 0.0)
        steps[d] += ms(j["submissionTime"], j["completionTime"])
stage_rows = [{"stage": s["stageId"], "name": s["name"][:60], "description": s.get("description", "")[:40],
               "tasks": s["numTasks"], "wall_ms": ms(s["firstTaskLaunchedTime"], s["completionTime"]) if s.get("firstTaskLaunchedTime") else 0,
               "executor_run_ms": s["executorRunTime"], "gc_ms": s.get("jvmGcTime", 0),
               "input_mb": round(s["inputBytes"] / 1e6, 1), "shuffle_read_mb": round(s["shuffleReadBytes"] / 1e6, 1),
               "shuffle_write_mb": round(s["shuffleWriteBytes"] / 1e6, 1),
               "spill_mem_mb": round(s["memoryBytesSpilled"] / 1e6, 1), "spill_disk_mb": round(s["diskBytesSpilled"] / 1e6, 1)}
              for s in stages]
json.dump({"ingest_s": ingest_s, "spark_start_s": started - t0, "steps_ms": steps, "stages": stage_rows,
           "conf": conf, "driver_memory": driver_memory}, open(out, "w"), indent=1)
spark.stop()
"""


def run_dir(name: str) -> Path:
    d = RUNS / name
    shutil.rmtree(d, ignore_errors=True)
    d.mkdir(parents=True)
    os.symlink(BENCH / "raw", d / "raw")  # read only; the raw layer is never written
    return d


def compare_with_duckdb(d: Path) -> dict:
    """Rows that differ from the DuckDB engine's output (ingested_at excluded), per table."""
    from llmlens import clean_layer

    con = clean_layer.connect_clean(d, "spark")
    con.execute(f"ATTACH '{RUNS / 'duckdb' / 'llmlens.duckdb'}' AS duck (READ_ONLY)")
    out = {}
    for t in ("clean_traces", "quarantine", "ingest_manifest"):
        x = "* EXCLUDE (ingested_at)"
        out[t] = con.execute(f"SELECT count(*) FROM ((SELECT {x} FROM {t} EXCEPT ALL SELECT {x} FROM duck.{t}) "
                             f"UNION ALL (SELECT {x} FROM duck.{t} EXCEPT ALL SELECT {x} FROM {t}))").fetchone()[0]
    con.close()
    return out


def run_once(label: str, i: int, conf: dict, driver_memory: str, env: dict) -> dict:
    d = run_dir(f"{label}-{i}")
    out = RUNS / f"{label}-{i}.json"
    t0 = time.perf_counter()
    subprocess.run([sys.executable, "-c", CHILD, str(d), json.dumps(conf), driver_memory, str(out)],
                   cwd=ROOT, check=True, stderr=subprocess.DEVNULL, env={**os.environ, **env})
    result = json.load(open(out))
    result["process_s"] = time.perf_counter() - t0
    result["differs_from_duckdb"] = compare_with_duckdb(d)  # checked after EVERY run
    files = list((d / "warehouse" / "llmlens" / "clean_traces" / "data").rglob("*.parquet"))
    result["clean_files"] = len(files)
    result["clean_mb"] = round(sum(f.stat().st_size for f in files) / 1e6, 1)
    print(f"{label} run {i}: ingest {result['ingest_s']:.1f} s, whole process {result['process_s']:.1f} s, "
          f"rows differing from DuckDB {result['differs_from_duckdb']}, clean_traces {result['clean_files']} files", flush=True)
    shutil.rmtree(d)
    out.unlink()
    return result


def summarize(label: str, conf: dict, driver_memory: str, runs: list[dict]) -> dict:
    summary = {"label": label, "conf": conf, "driver_memory": driver_memory,
               "ingest_s": [r["ingest_s"] for r in runs], "median_ingest_s": statistics.median(r["ingest_s"] for r in runs),
               "median_process_s": statistics.median(r["process_s"] for r in runs),
               "output_identical": all(not any(r["differs_from_duckdb"].values()) for r in runs), "runs": runs}
    json.dump(summary, open(RESULTS / f"{label}.json", "w"), indent=1)
    return summary


def parse_variant(text: str) -> tuple[str, dict, str, dict]:
    """label[:key=value,...][@driver_memory][+ENV=value], e.g. baseline, adv16:spark.x=16m, mem8@8g, noanti+LLMLENS_X=1"""
    memory, env = "4g", {}
    if "+" in text:
        text, _, e = text.partition("+")
        env = dict([e.split("=", 1)])
    if "@" in text:
        text, memory = text.split("@", 1)
    label, _, confs = text.partition(":")
    return label, dict(c.split("=", 1) for c in confs.split(",") if c), memory, env


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("variants", nargs="+", help="run interleaved: one run of each variant per round")
    ap.add_argument("--rounds", type=int, default=3)
    args = ap.parse_args()
    RESULTS.mkdir(parents=True, exist_ok=True)
    variants = [parse_variant(v) for v in args.variants]
    runs = {label: [] for label, *_ in variants}
    for i in range(1, args.rounds + 1):  # interleaved, so drift of the machine hits every variant alike
        for label, conf, memory, env in variants:
            runs[label].append(run_once(label, i, conf, memory, env))
    base = variants[0][0]
    for label, conf, memory, _ in variants:
        s = summarize(label, conf, memory, runs[label])
        paired = [r["ingest_s"] / b["ingest_s"] for r, b in zip(runs[label], runs[base])]
        print(f"{label}: median ingest {s['median_ingest_s']:.1f} s (runs {', '.join(f'{x:.1f}' for x in s['ingest_s'])}), "
              f"paired ratio vs {base} per round {', '.join(f'{x:.2f}' for x in paired)}, output identical to DuckDB: {s['output_identical']}")


if __name__ == "__main__":
    main()
