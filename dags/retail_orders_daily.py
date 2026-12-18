"""Airflow DAG: daily batch for one business date of retail order events.

Four tasks, one per stage, in the write-audit-publish order:

    land_events -> transform_orders -> validate_orders -> publish_orders

Design notes worth defending in review:

* ``catchup=True`` plus an event-time filter in the transform means a backfill
  is just ``airflow dags backfill retail_orders_daily -s ... -e ...``: each run
  reprocesses its own business date from the whole landing zone.
* Every task is idempotent, which is what makes retries safe. The transform
  overwrites its staging partition, validation only reads, and the publish
  swaps a partition rather than appending to it.
* ``max_active_runs=1`` keeps two runs from swapping the same partition at once.
  The cost is that a backfill is serial - acceptable here, and the reason a
  table format with real transactions is the next step at higher volume.
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

# Airflow only puts dags/ on sys.path, so make the package importable without
# requiring an editable install on the worker.
SRC = Path(__file__).resolve().parents[1] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from airflow import DAG  # noqa: E402
from airflow.operators.python import PythonOperator  # noqa: E402

from retail_pipeline import pipeline, transform, validations  # noqa: E402
from retail_pipeline.config import PipelinePaths, resolve_root  # noqa: E402

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "depends_on_past": False,
}


def _paths(context) -> PipelinePaths:
    root = context["params"].get("pipeline_root") or None
    return PipelinePaths(resolve_root(root)).ensure()


def land_events(ds: str, **context) -> dict:
    """Land one batch for the business date.

    Stands in for the extract step. Here it writes a seeded synthetic batch so
    the DAG runs end to end on a laptop; in production this task calls the
    upstream source (an API pull, a CDC landing job, an S3 drop) instead.
    """
    paths = _paths(context)
    params = context["params"]
    if not params.get("land_synthetic_data", True):
        return {"dt": ds, "skipped": "synthetic landing disabled"}
    return pipeline.land_for_date(paths, ds, seed=params["seed"], orders=params["orders_per_day"])


def transform_orders(ds: str, **context) -> dict:
    paths = _paths(context)
    run_id = context["run_id"]
    spark = transform.build_spark(app_name=f"retail-orders-transform-{ds}", warehouse_dir=paths.spark_warehouse)
    try:
        return pipeline.transform_for_date(spark, paths, ds, run_id)
    finally:
        spark.stop()


def validate_orders(ds: str, **context) -> list:
    """Fail the task, and so the run, if a single check fails."""
    paths = _paths(context)
    spark = transform.build_spark(app_name=f"retail-orders-validate-{ds}", warehouse_dir=paths.spark_warehouse)
    try:
        checks = pipeline.validate_and_record(
            spark, paths, ds, min_rows=context["params"].get("min_rows", 1)
        )
        return [c.as_dict() for c in checks]
    finally:
        spark.stop()


def publish_orders(ds: str, **context) -> dict:
    paths = _paths(context)
    spark = transform.build_spark(app_name=f"retail-orders-publish-{ds}", warehouse_dir=paths.spark_warehouse)
    try:
        checks = pipeline.read_recorded_checks(paths, ds)
        if not checks or any(not c["passed"] for c in checks):
            raise validations.ValidationError(
                ds,
                [validations.CheckResult(c["name"], c["passed"], c["detail"]) for c in checks if not c["passed"]]
                or [validations.CheckResult("checks_recorded", False, "no passing checks recorded for this date")],
            )
        manifest = pipeline.publish_for_date(spark, paths, ds, context["run_id"], checks)
        return {"dt": ds, "row_count": manifest["row_count"], "manifest": manifest["warehouse_path"]}
    finally:
        spark.stop()


with DAG(
    dag_id="retail_orders_daily",
    description="Clean, dedupe, validate and publish one business date of retail order events",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "pipeline_root": None,
        "seed": 42,
        "orders_per_day": 300,
        "min_rows": 1,
        "land_synthetic_data": True,
    },
    tags=["retail", "batch", "spark"],
    doc_md=__doc__,
) as dag:
    land = PythonOperator(task_id="land_events", python_callable=land_events)
    transform_task = PythonOperator(task_id="transform_orders", python_callable=transform_orders)
    validate_task = PythonOperator(task_id="validate_orders", python_callable=validate_orders)
    publish_task = PythonOperator(task_id="publish_orders", python_callable=publish_orders)

    land >> transform_task >> validate_task >> publish_task
