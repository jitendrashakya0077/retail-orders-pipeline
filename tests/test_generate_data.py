"""The generator has to be reproducible, and has to produce messy data on purpose."""
from __future__ import annotations

from datetime import date

from retail_pipeline import generate_data


def test_same_seed_produces_identical_files(tmp_path):
    first, second = tmp_path / "first", tmp_path / "second"
    generate_data.generate_days(first, start=date(2026, 12, 1), days=2, seed=7, orders=30)
    generate_data.generate_days(second, start=date(2026, 12, 1), days=2, seed=7, orders=30)

    left = sorted(p.read_text() for p in first.rglob("*.jsonl"))
    right = sorted(p.read_text() for p in second.rglob("*.jsonl"))
    assert left == right
    assert len(left) == 2


def test_different_seeds_produce_different_data(tmp_path):
    a = generate_data.generate_batch(seed=1, event_date=date(2026, 12, 1), orders=50)
    b = generate_data.generate_batch(seed=2, event_date=date(2026, 12, 1), orders=50)
    assert a != b


def test_batches_contain_redeliveries_and_late_events():
    rows = generate_data.generate_batch(seed=11, event_date=date(2026, 12, 2), orders=200)
    event_ids = [row["event_id"] for row in rows]

    assert len(event_ids) > len(set(event_ids)), "expected at-least-once redelivery"
    late = [row for row in rows if row["ingested_at"][:10] > row["event_time"][:10]]
    assert late, "expected events that arrive after their business date"
    assert any(row["order_id"] is None for row in rows), "expected unparseable-key rows"


def test_semantic_dirt_is_off_by_default_and_can_be_switched_on():
    clean = generate_data.generate_batch(seed=3, event_date=date(2026, 12, 3), orders=200)
    assert all(row["quantity"] > 0 for row in clean)

    dirty = generate_data.generate_batch(
        seed=3, event_date=date(2026, 12, 3), orders=200, bad_quantity_rate=0.05
    )
    assert any(row["quantity"] < 0 for row in dirty)
