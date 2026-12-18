"""Data quality gate between the transform and the serving layer.

Two different kinds of bad data, handled two different ways:
  * rows we cannot interpret at all are quarantined (see transform.split_quarantine),
  * rows we can interpret but that break a business rule fail the run loudly.
The second kind is a bug or an upstream change worth a human, not something to
quietly filter out - a silently dropped order is a wrong revenue number.
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .transform import ALLOWED_CURRENCIES, SERVED_COLUMNS


class ValidationError(RuntimeError):
    """Raised when a partition breaks a rule. Carries every failed check."""

    def __init__(self, dt: str, failures: list["CheckResult"]):
        self.dt = dt
        self.failures = failures
        detail = "; ".join(f"{c.name}: {c.detail}" for c in failures)
        super().__init__(f"validation failed for dt={dt} -> {detail}")


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    detail: str

    def as_dict(self) -> dict:
        return {"name": self.name, "passed": self.passed, "detail": self.detail}


def run_checks(df: DataFrame, dt: str, min_rows: int = 1) -> list[CheckResult]:
    """Every rule in one aggregation: one pass over the data, not one job per rule."""
    metrics = df.agg(
        F.count("*").alias("rows"),
        F.countDistinct("order_id").alias("distinct_orders"),
        F.sum(F.when(F.col("order_id").isNull(), 1).otherwise(0)).alias("null_order_id"),
        F.sum(F.when(F.col("customer_id").isNull(), 1).otherwise(0)).alias("null_customer_id"),
        F.sum(F.when(F.col("quantity") <= 0, 1).otherwise(0)).alias("bad_quantity"),
        F.sum(F.when(F.col("unit_price_cents") < 0, 1).otherwise(0)).alias("bad_price"),
        F.sum(F.when(~F.col("currency").isin(*ALLOWED_CURRENCIES), 1).otherwise(0)).alias("bad_currency"),
        F.sum(F.when(F.col("gross_amount_cents") < 0, 1).otherwise(0)).alias("bad_amount"),
        F.min("order_date").cast("string").alias("min_date"),
        F.max("order_date").cast("string").alias("max_date"),
    ).collect()[0]

    missing_columns = [c for c in SERVED_COLUMNS if c not in df.columns]

    def check(name: str, passed: bool, detail: str) -> CheckResult:
        return CheckResult(name=name, passed=bool(passed), detail=detail)

    return [
        check("schema_contract", not missing_columns, f"missing columns: {missing_columns}" if missing_columns else "all served columns present"),
        check("partition_not_empty", metrics["rows"] >= min_rows, f"rows={metrics['rows']} (min {min_rows})"),
        check("unique_order_id", metrics["rows"] == metrics["distinct_orders"], f"rows={metrics['rows']} distinct_order_id={metrics['distinct_orders']}"),
        check("no_null_order_id", metrics["null_order_id"] == 0, f"null order_id rows={metrics['null_order_id']}"),
        check("no_null_customer_id", metrics["null_customer_id"] == 0, f"null customer_id rows={metrics['null_customer_id']}"),
        check("positive_quantity", metrics["bad_quantity"] == 0, f"rows with quantity<=0: {metrics['bad_quantity']}"),
        check("non_negative_price", metrics["bad_price"] == 0, f"rows with unit_price_cents<0: {metrics['bad_price']}"),
        check("allowed_currency", metrics["bad_currency"] == 0, f"rows outside {ALLOWED_CURRENCIES}: {metrics['bad_currency']}"),
        check("non_negative_amount", metrics["bad_amount"] == 0, f"rows with gross_amount_cents<0: {metrics['bad_amount']}"),
        check(
            "partition_date_matches",
            metrics["rows"] == 0 or (metrics["min_date"] == dt and metrics["max_date"] == dt),
            f"order_date range={metrics['min_date']}..{metrics['max_date']} expected {dt}",
        ),
    ]


def assert_checks(dt: str, checks: list[CheckResult]) -> None:
    failures = [c for c in checks if not c.passed]
    if failures:
        raise ValidationError(dt, failures)
