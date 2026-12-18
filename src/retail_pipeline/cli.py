"""Command line entry point: ``python -m retail_pipeline.cli <command>``.

Commands
  generate   land seeded synthetic batches (one per business date)
  run        transform + validate + publish one or more dates
  backfill   the same thing over a date range, which is what a backfill is
  verify     re-check every published partition and print its checksum
  demo       generate and run in one go, for a fresh clone

Exit codes: 0 success, 2 validation failure (so a scheduler marks the run red).
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date, timedelta
from pathlib import Path

from . import generate_data, pipeline, publish, transform, validations
from .config import PipelinePaths, resolve_root


def parse_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"expected YYYY-MM-DD, got {value!r}") from exc


def date_range(start: date, end: date):
    day = start
    while day <= end:
        yield day.isoformat()
        day += timedelta(days=1)


def add_common(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--root", default=None, help="pipeline home (default: ./data or $RETAIL_PIPELINE_HOME)")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="retail-pipeline", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    gen = sub.add_parser("generate", help="land seeded synthetic batches")
    add_common(gen)
    gen.add_argument("--start", type=parse_date, required=True)
    gen.add_argument("--days", type=int, default=3)
    gen.add_argument("--seed", type=int, default=42)
    gen.add_argument("--orders", type=int, default=300, help="orders per day")

    run = sub.add_parser("run", help="transform, validate and publish")
    add_common(run)
    run.add_argument("--date", type=parse_date, action="append", help="repeatable")
    run.add_argument("--start", type=parse_date)
    run.add_argument("--end", type=parse_date)
    run.add_argument("--min-rows", type=int, default=1)
    run.add_argument("--skip-if-unchanged", action="store_true", help="skip dates whose inputs have not changed since the last publish")

    backfill = sub.add_parser("backfill", help="run a whole date range")
    add_common(backfill)
    backfill.add_argument("--start", type=parse_date, required=True)
    backfill.add_argument("--end", type=parse_date, required=True)
    backfill.add_argument("--min-rows", type=int, default=1)

    verify = sub.add_parser("verify", help="re-check published partitions")
    add_common(verify)

    demo = sub.add_parser("demo", help="generate and run, from an empty directory")
    add_common(demo)
    demo.add_argument("--start", type=parse_date, default=None)
    demo.add_argument("--days", type=int, default=3)
    demo.add_argument("--seed", type=int, default=42)
    demo.add_argument("--orders", type=int, default=300)

    return parser


def dates_for(args) -> list[str]:
    if args.date:
        return [d.isoformat() for d in args.date]
    if args.start and args.end:
        return list(date_range(args.start, args.end))
    raise SystemExit("pass --date or both --start and --end")


def spark_for(paths: PipelinePaths):
    return transform.build_spark(warehouse_dir=paths.spark_warehouse)


def cmd_generate(args) -> int:
    paths = PipelinePaths(resolve_root(args.root)).ensure()
    written = generate_data.generate_days(paths.raw, start=args.start, days=args.days, seed=args.seed, orders=args.orders)
    for path in written:
        print(f"landed {path}")
    return 0


def cmd_run(args) -> int:
    paths = PipelinePaths(resolve_root(args.root)).ensure()
    dates = dates_for(args)
    spark = spark_for(paths)
    failed = 0
    try:
        for dt in dates:
            try:
                result = pipeline.run_date(spark, paths, dt, skip_if_unchanged=args.skip_if_unchanged, min_rows=args.min_rows)
                print(json.dumps(result, sort_keys=True))
            except validations.ValidationError as exc:
                failed += 1
                print(f"FAILED dt={dt}: {exc}", file=sys.stderr)
    finally:
        spark.stop()
    return 2 if failed else 0


def cmd_backfill(args) -> int:
    paths = PipelinePaths(resolve_root(args.root)).ensure()
    spark = spark_for(paths)
    failed = 0
    try:
        for dt in date_range(args.start, args.end):
            try:
                result = pipeline.run_date(spark, paths, dt, min_rows=args.min_rows)
                print(json.dumps(result, sort_keys=True))
            except validations.ValidationError as exc:
                failed += 1
                print(f"FAILED dt={dt}: {exc}", file=sys.stderr)
    finally:
        spark.stop()
    return 2 if failed else 0


def cmd_verify(args) -> int:
    paths = PipelinePaths(resolve_root(args.root)).ensure()
    spark = spark_for(paths)
    partitions = sorted(p for p in paths.warehouse.glob("dt=*") if p.is_dir())
    if not partitions:
        print("no published partitions found")
        spark.stop()
        return 1
    failed = 0
    try:
        print(f"{'partition':<16}{'rows':>8}{'gross (INR)':>14}  checksum")
        for path in partitions:
            dt = path.name.split("=", 1)[1]
            df = spark.read.parquet(str(path))
            checks = validations.run_checks(df, dt=dt, min_rows=1)
            bad = [c for c in checks if not c.passed]
            failed += len(bad)
            summary = publish.partition_checksum(spark, path)
            gross = df.selectExpr("sum(gross_amount_cents)").collect()[0][0] or 0
            print(f"{dt:<16}{summary['rows']:>8}{gross / 100:>14,.2f}  {summary['checksum'][:16]}")
            for check in bad:
                print(f"  FAILED {check.name}: {check.detail}")
    finally:
        spark.stop()
    return 2 if failed else 0


def cmd_demo(args) -> int:
    paths = PipelinePaths(resolve_root(args.root)).ensure()
    start = args.start or date(2026, 12, 1)
    generate_data.generate_days(paths.raw, start=start, days=args.days, seed=args.seed, orders=args.orders)
    spark = spark_for(paths)
    failed = 0
    try:
        for dt in date_range(start, start + timedelta(days=args.days - 1)):
            try:
                result = pipeline.run_date(spark, paths, dt)
                print(json.dumps(result, sort_keys=True))
            except validations.ValidationError as exc:
                failed += 1
                print(f"FAILED dt={dt}: {exc}", file=sys.stderr)
    finally:
        spark.stop()
    return 2 if failed else 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    handlers = {
        "generate": cmd_generate,
        "run": cmd_run,
        "backfill": cmd_backfill,
        "verify": cmd_verify,
        "demo": cmd_demo,
    }
    return handlers[args.command](args)


if __name__ == "__main__":
    raise SystemExit(main())
