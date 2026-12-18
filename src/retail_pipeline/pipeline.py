"""Orchestration: the functions the DAG and the CLI both call.

Keeping the steps as plain functions means the pipeline can be run and tested
without Airflow, and Airflow only has to say when and in what order.
"""
from __future__ import annotations

from datetime import date

from pyspark.sql import SparkSession

from . import generate_data, transform, validations
from .publish import (
    fingerprint_raw,
    new_run_id,
    publish_for_date,
    read_manifest,
    write_failed_manifest,
    write_json_atomic,
)
from .validations import ValidationError


def land_for_date(paths, dt: str, seed: int = 42, orders: int = 300) -> dict:
    """Land one synthetic batch for a business date.

    In production this task is an extract from an upstream system (an API pull,
    a CDC stream, an S3 drop). Here it is a seeded generator so the whole
    pipeline runs locally with no cloud account and no real data.
    """
    day = date.fromisoformat(dt)
    rows = generate_data.generate_batch(seed=seed, event_date=day, orders=orders)
    path = generate_data.land_batch(paths.raw, rows, ingest_date=day, batch_id=f"{dt}-{seed}")
    return {"dt": dt, "file": str(path), "rows": len(rows)}


def transform_for_date(spark: SparkSession, paths, dt: str, run_id: str) -> dict:
    stats = transform.transform_for_date(spark, paths, dt, run_id)
    payload = {
        "dt": dt,
        "run_id": run_id,
        "input_rows": stats.input_rows,
        "quarantined_rows": stats.quarantined_rows,
        "quarantine_by_reason": stats.quarantine_by_reason,
        "events_superseded": stats.events_superseded,
        "partition_rows": stats.partition_rows,
    }
    write_json_atomic(paths.reports / f"dt={dt}" / "transform_stats.json", payload)
    return payload


def validate_for_date(spark: SparkSession, paths, dt: str, min_rows: int = 1) -> list:
    """Validate what was actually written, by reading it back from disk."""
    staged_path = paths.staging / f"dt={dt}"
    if not staged_path.exists():
        raise FileNotFoundError(f"nothing staged for dt={dt}")
    df = spark.read.parquet(str(staged_path))
    return validations.run_checks(df, dt=dt, min_rows=min_rows)


def validate_and_record(spark: SparkSession, paths, dt: str, min_rows: int = 1) -> list:
    """Run the checks, record them for the audit trail, then fail if any failed."""
    checks = validate_for_date(spark, paths, dt, min_rows=min_rows)
    write_json_atomic(
        paths.reports / f"dt={dt}" / "checks.json",
        {"dt": dt, "checks": [c.as_dict() for c in checks]},
    )
    validations.assert_checks(dt, checks)
    return checks


def read_recorded_checks(paths, dt: str) -> list[dict]:
    import json

    path = paths.reports / f"dt={dt}" / "checks.json"
    if not path.exists():
        return []
    return json.loads(path.read_text(encoding="utf-8"))["checks"]


def run_date(
    spark: SparkSession,
    paths,
    dt: str,
    run_id: str | None = None,
    skip_if_unchanged: bool = False,
    min_rows: int = 1,
) -> dict:
    """Transform, validate and publish one business date."""
    paths.ensure()
    run_id = run_id or new_run_id()

    previous = read_manifest(paths, dt)
    if (
        skip_if_unchanged
        and previous
        and previous.get("status") == "published"
        and previous.get("input_fingerprint") == fingerprint_raw(paths.raw)
    ):
        return {
            "dt": dt,
            "status": "skipped",
            "run_id": run_id,
            "row_count": previous.get("row_count"),
            "reason": "input unchanged since last successful publish",
        }

    transform_for_date(spark, paths, dt, run_id)
    try:
        checks = validate_and_record(spark, paths, dt, min_rows=min_rows)
    except ValidationError as exc:
        write_failed_manifest(paths, dt, run_id, exc.failures)
        raise

    manifest = publish_for_date(spark, paths, dt, run_id, checks)
    return {
        "dt": dt,
        "status": "published",
        "run_id": run_id,
        "row_count": manifest["row_count"],
        "gross_revenue_cents": manifest["gross_revenue_cents"],
        "checks_passed": len(checks),
        "transform": manifest["transform"],
    }
