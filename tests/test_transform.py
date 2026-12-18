"""Unit-level checks on the two rules that decide what a row becomes."""
from __future__ import annotations

from retail_pipeline.transform import (
    EVENT_SCHEMA,
    dedupe_latest_per_order,
    parse_timestamps,
    split_quarantine,
)


def _row(**overrides):
    base = {
        "event_id": "e1",
        "order_id": "ORD-1",
        "event_type": "created",
        "event_time": "2026-12-01T10:00:00Z",
        "ingested_at": "2026-12-01T10:05:00Z",
        "status": "placed",
        "customer_id": "CUST-1",
        "store_id": "STORE-1",
        "sku": "SKU-1",
        "quantity": 2,
        "unit_price_cents": 1500,
        "currency": "INR",
        "payment_method": "upi",
        "channel": "app",
    }
    base.update(overrides)
    return base


def test_dedupe_keeps_the_newest_event_per_order(spark):
    rows = [
        _row(event_id="e1", event_time="2026-12-01T10:00:00Z", status="placed"),
        _row(event_id="e2", event_time="2026-12-01T12:00:00Z", event_type="cancelled", status="cancelled"),
        _row(event_id="e2", event_time="2026-12-01T12:00:00Z", event_type="cancelled", status="cancelled"),
    ]
    good, bad = split_quarantine(parse_timestamps(spark.createDataFrame(rows, schema=EVENT_SCHEMA)))
    assert bad.count() == 0

    deduped = dedupe_latest_per_order(good).collect()
    assert len(deduped) == 1
    assert deduped[0]["status"] == "cancelled"
    assert deduped[0]["event_id"] == "e2"


def test_redelivered_event_does_not_create_a_second_order(spark):
    rows = [_row(event_id="e9"), _row(event_id="e9")]
    good, _ = split_quarantine(parse_timestamps(spark.createDataFrame(rows, schema=EVENT_SCHEMA)))
    assert good.count() == 2
    assert dedupe_latest_per_order(good).count() == 1


def test_rows_that_cannot_be_interpreted_are_quarantined_with_a_reason(spark):
    rows = [
        _row(event_id="ok-1"),
        _row(event_id="bad-1", order_id=None),
        _row(event_id="bad-2", event_time="01/12/2026 10:00"),
        _row(event_id="bad-3", event_type="refunded"),
    ]
    good, bad = split_quarantine(parse_timestamps(spark.createDataFrame(rows, schema=EVENT_SCHEMA)))

    assert good.count() == 1
    reasons = {row["event_id"]: row["_quarantine_reason"] for row in bad.collect()}
    assert reasons == {
        "bad-1": "missing_order_id",
        "bad-2": "unparseable_event_time",
        "bad-3": "unknown_event_type",
    }
