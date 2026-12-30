"""Command line entry point: python -m llmlens <command>."""

import argparse
import logging
import sys
import time
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path

from llmlens import config

log = logging.getLogger("llmlens")


def add_engine(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--engine", choices=("duckdb", "spark"), default="duckdb",
                        help="clean layer: DuckDB tables (default) or Iceberg tables written by Spark (phase 6)")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m llmlens")
    commands = parser.add_subparsers(dest="command", required=True)

    gen = commands.add_parser("generate", help="write synthetic raw traces (phase 1)")
    gen.add_argument("--data-dir", type=Path, default=config.DEFAULT_DATA_DIR)
    gen.add_argument("--rows", type=int, default=config.DEFAULT_ROWS, help="base rows")
    gen.add_argument("--days", type=int, default=config.DEFAULT_DAYS)
    gen.add_argument("--end-date", type=date.fromisoformat, default=date.fromisoformat(config.DEFAULT_END_DATE),
                     help="last day, inclusive (YYYY-MM-DD)")
    gen.add_argument("--seed", type=int, default=config.DEFAULT_SEED)
    gen.add_argument("--incident-strength", type=float, default=1.0,
                     help="1.0 = full incident effect (default), 0.5 = half, 0.0 = no incidents")

    ing = commands.add_parser("ingest", help="load new raw files into the clean layer (phase 2)")
    ing.add_argument("--data-dir", type=Path, default=config.DEFAULT_DATA_DIR)
    add_engine(ing)
    ing.add_argument("--start-date", type=date.fromisoformat,
                     help="backfill (phase 7): rebuild the dt= folders from this day (YYYY-MM-DD) from raw")
    ing.add_argument("--end-date", type=date.fromisoformat, help="backfill: last dt= folder, inclusive")

    chk = commands.add_parser("check", help="check the clean layer against the raw files (phase 2)")
    chk.add_argument("--data-dir", type=Path, default=config.DEFAULT_DATA_DIR)
    chk.add_argument("--expect-clean", type=int)
    chk.add_argument("--expect-quarantined", type=int)
    chk.add_argument("--expect-duplicates", type=int)
    chk.add_argument("--expect-each-reason", type=int,
                     help="rows expected for each generator reason; inconsistent_error must be 0")
    add_engine(chk)
    for name, text in (("transform", "build and test the dbt models, incl. hourly_metrics (phase 5)"),
                       ("detect", "flag unusual hours (phase 3)"),
                       ("score", "compare flags with the injected incidents (phase 3)")):
        cmd = commands.add_parser(name, help=text)
        cmd.add_argument("--data-dir", type=Path, default=config.DEFAULT_DATA_DIR)
        if name == "transform":
            add_engine(cmd)

    ev = commands.add_parser("evaluate", help="generate, run and score the evaluation datasets (phase 3)")
    ev.add_argument("--eval-dir", type=Path, default=config.EVAL_DIR)
    ev.add_argument("--seeds", type=int, nargs="+", default=list(config.EVAL_SEEDS))
    ev.add_argument("--strengths", type=float, nargs="+", default=list(config.EVAL_STRENGTHS))
    return parser


def run_generate(args: argparse.Namespace) -> None:
    from llmlens.generate import Settings, generate
    from llmlens.summary import summarize

    settings = Settings(rows=args.rows, days=args.days, end_date=args.end_date, seed=args.seed,
                        data_dir=args.data_dir, incident_strength=args.incident_strength)
    started = time.perf_counter()
    plan = generate(settings)
    log.info("Generation took %.1f seconds", time.perf_counter() - started)

    log.info("Planned: %d bad rows %s", len(plan.bad_index), dict(Counter(plan.bad_reason.tolist())))
    log.info("Planned: %d duplicates (%d in the same file, %d in late files)",
             len(plan.dup_same_file) + len(plan.dup_late_file), len(plan.dup_same_file),
             len(plan.dup_late_file))
    log.info("Summary measured from the written files:")
    for line in summarize(settings.data_dir):
        log.info("  %s", line)


def run_ingest(args: argparse.Namespace) -> None:
    started = time.perf_counter()
    if (args.start_date is None) != (args.end_date is None):
        raise SystemExit("Give both --start-date and --end-date for a backfill, or neither.")
    if args.start_date is not None:
        if args.engine == "spark":
            raise SystemExit("Backfill is built for the DuckDB engine only (phase 7). Use --engine duckdb.")
        from llmlens.ingest import backfill
        backfill(args.data_dir, args.start_date, args.end_date, ingested_at=datetime.now(timezone.utc))
        log.info("Backfill took %.1f seconds", time.perf_counter() - started)
        return
    if args.engine == "spark":
        from llmlens.spark.ingest import ingest
    else:
        from llmlens.ingest import ingest
    ingest(args.data_dir, ingested_at=datetime.now(timezone.utc))
    log.info("Ingest took %.1f seconds", time.perf_counter() - started)


def run_check(args: argparse.Namespace) -> bool:
    from llmlens.check import format_value, run_checks

    checks = run_checks(args.data_dir, args.expect_clean, args.expect_quarantined, args.expect_duplicates,
                        args.expect_each_reason, engine=args.engine)
    for c in checks:
        log.info("%s  %-62s expected %-14s actual %s", "PASS" if c.ok else "FAIL", c.name,
                 format_value(c.expected), format_value(c.actual))
    failed = sum(not c.ok for c in checks)
    log.info("%d of %d checks passed", len(checks) - failed, len(checks))
    return failed == 0


def run_score(args: argparse.Namespace) -> None:
    from llmlens.score import report_lines, score

    for line in report_lines(score(args.data_dir)):
        log.info("%s", line)


def run_evaluate(args: argparse.Namespace) -> None:
    from llmlens.evaluate import evaluate, report_markdown

    results = evaluate(args.eval_dir, args.seeds, args.strengths)
    report = report_markdown(results)
    (args.eval_dir / "report.md").write_text(report)
    print(report)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = build_parser().parse_args(argv)
    from llmlens.generate import GeneratorError
    from llmlens.detect import DetectError
    from llmlens.ingest import IngestError
    from llmlens.score import ScoreError
    from llmlens.transform import TransformError
    from llmlens.clean_layer import CleanLayerError
    from llmlens.spark.session import SparkUnavailable

    try:
        if args.command == "generate":
            run_generate(args)
        elif args.command == "ingest":
            run_ingest(args)
        elif args.command == "check":
            return 0 if run_check(args) else 1
        elif args.command == "transform":
            from llmlens.transform import transform
            transform(args.data_dir, engine=args.engine)
        elif args.command == "detect":
            from llmlens.detect import detect
            detect(args.data_dir)
        elif args.command == "score":
            run_score(args)
        elif args.command == "evaluate":
            run_evaluate(args)
    except (GeneratorError, IngestError, DetectError, ScoreError, TransformError,
            CleanLayerError, SparkUnavailable) as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
