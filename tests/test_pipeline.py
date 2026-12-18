"""End-to-end behaviour of one business date: idempotency, late data, the gate."""
from __future__ import annotations

import shutil
from datetime import date

import pytest

from retail_pipeline import generate_data, pipeline, publish, validations


def _seed(paths, start=date(2026, 12, 1), days=2, orders=40, seed=5):
    return generate_data.generate_days(paths.raw, start=start, days=days, seed=seed, orders=orders)


def _event(**overrides):
    row = {
        "event_id": "late-e1",
        "order_id": "ORD-LATE-0001",
        "event_type": "created",
        "event_time": "2026-12-01T09:15:00Z",
        "ingested_at": "2026-12-03T08:00:00Z",
        "status": "placed",
        "customer_id": "CUST-9",
        "store_id": "STORE-3",
        "sku": "SKU-1234",
        "quantity": 1,
        "unit_price_cents": 2499,
        "currency": "INR",
        "payment_method": "upi",
        "channel": "web",
    }
    row.update(overrides)
    return row


def test_publish_produces_one_row_per_order(spark, paths):
    _seed(paths, days=1)
    result = pipeline.run_date(spark, paths, "2026-12-01")

    table = spark.read.parquet(str(paths.warehouse / "dt=2026-12-01"))
    assert table.count() == result["row_count"]
    assert table.select("order_id").distinct().count() == table.count()
    assert result["transform"]["events_superseded"] > 0, "the seed data has redeliveries to collapse"


def test_rerun_does_not_double_count(spark, paths):
    _seed(paths, days=1)
    first = pipeline.run_date(spark, paths, "2026-12-01")
    before = publish.partition_checksum(spark, paths.warehouse / "dt=2026-12-01")

    second = pipeline.run_date(spark, paths, "2026-12-01")
    after = publish.partition_checksum(spark, paths.warehouse / "dt=2026-12-01")

    assert second["row_count"] == first["row_count"]
    assert after == before, "a rerun must produce byte-identical content, not a second copy"


def test_redelivered_batch_does_not_change_the_table(spark, paths):
    _seed(paths, days=1)
    pipeline.run_date(spark, paths, "2026-12-01")
    before = publish.partition_checksum(spark, paths.warehouse / "dt=2026-12-01")

    batch = next((paths.raw / "ingest_date=2026-12-01").glob("*.jsonl"))
    retry_dir = paths.raw / "ingest_date=2026-12-03"
    retry_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy(batch, retry_dir / batch.name.replace(".jsonl", "-retry.jsonl"))

    pipeline.run_date(spark, paths, "2026-12-01")
    after = publish.partition_checksum(spark, paths.warehouse / "dt=2026-12-01")
    assert after == before


def test_late_event_lands_in_its_business_date_partition(spark, paths):
    _seed(paths, days=1)
    first = pipeline.run_date(spark, paths, "2026-12-01")

    generate_data.land_batch(paths.raw, [_event()], ingest_date=date(2026, 12, 3), batch_id="late-1")
    second = pipeline.run_date(spark, paths, "2026-12-01")

    assert second["row_count"] == first["row_count"] + 1
    table = spark.read.parquet(str(paths.warehouse / "dt=2026-12-01"))
    assert table.where("order_id = 'ORD-LATE-0001'").count() == 1
    assert not (paths.warehouse / "dt=2026-12-03").exists(), "an event must not leak into its ingest date"


def test_validation_failure_fails_loudly_and_keeps_the_last_good_partition(spark, paths):
    _seed(paths, days=1)
    pipeline.run_date(spark, paths, "2026-12-01")
    good = publish.partition_checksum(spark, paths.warehouse / "dt=2026-12-01")

    generate_data.land_batch(
        paths.raw,
        [_event(event_id="bad-1", order_id="ORD-BAD-0001", quantity=-3, ingested_at="2026-12-02T08:00:00Z")],
        ingest_date=date(2026, 12, 2),
        batch_id="bad-1",
    )

    with pytest.raises(validations.ValidationError) as raised:
        pipeline.run_date(spark, paths, "2026-12-01")

    failed_names = {check.name for check in raised.value.failures}
    assert "positive_quantity" in failed_names
    assert publish.partition_checksum(spark, paths.warehouse / "dt=2026-12-01") == good
    assert publish.read_manifest(paths, "2026-12-01")["status"] == "failed"


def test_unparseable_rows_are_kept_in_quarantine_not_dropped(spark, paths):
    _seed(paths, days=1)
    pipeline.run_date(spark, paths, "2026-12-01")

    quarantine = spark.read.parquet(str(paths.quarantine / "dt=2026-12-01"))
    assert quarantine.count() > 0
    assert set(quarantine.columns) >= {"event_id", "order_id", "_quarantine_reason", "source_file"}


def test_skip_if_unchanged_only_skips_when_nothing_new_arrived(spark, paths):
    _seed(paths, days=1)
    pipeline.run_date(spark, paths, "2026-12-01")

    assert pipeline.run_date(spark, paths, "2026-12-01", skip_if_unchanged=True)["status"] == "skipped"

    generate_data.land_batch(
        paths.raw,
        [_event(event_id="fresh-1", order_id="ORD-FRESH-0001")],
        ingest_date=date(2026, 12, 2),
        batch_id="fresh-1",
    )
    assert pipeline.run_date(spark, paths, "2026-12-01", skip_if_unchanged=True)["status"] == "published"


def test_backfill_covers_a_range_and_matches_the_landing_zone(spark, paths):
    _seed(paths, days=3, orders=25)
    results = [pipeline.run_date(spark, paths, dt) for dt in ("2026-12-01", "2026-12-02", "2026-12-03")]

    assert [r["status"] for r in results] == ["published"] * 3
    total = spark.read.parquet(str(paths.warehouse)).count()
    assert total == sum(r["row_count"] for r in results)
