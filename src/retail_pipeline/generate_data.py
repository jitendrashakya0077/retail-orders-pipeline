"""Seeded generator for synthetic retail order events.

Everything produced here is fabricated. There are no real customers, orders or
company names in it, which is the point: the repository is safe to publish and
the numbers in it are reproducible from the seed alone.

The generator deliberately injects the kinds of mess a real feed has:
  * the same event delivered twice (an at-least-once upstream retry),
  * an event that arrives days after the business date it belongs to (late data),
  * rows with a missing key or an unparseable timestamp (quarantined),
  * rows that parse fine but break a business rule (negative quantity) - off by
    default, so the demo data passes validation; tests turn it on deliberately.
"""
from __future__ import annotations

import json
import random
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

EVENT_TYPES = ("created", "updated", "cancelled")
STATUS_BY_EVENT = {"created": "placed", "updated": "confirmed", "cancelled": "cancelled"}
CURRENCIES = ("INR",)
PAYMENT_METHODS = ("card", "upi", "netbanking", "cod")
CHANNELS = ("web", "app", "partner_api")


def _rng(seed: int, day: date) -> random.Random:
    # One stream per (seed, business date) so a day can be regenerated alone.
    return random.Random(f"{seed}:{day.isoformat()}")


def _event_id(seed: int, day: date, n: int) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"retail-orders/{seed}/{day.isoformat()}/{n}"))


def _iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_batch(
    seed: int,
    event_date: date,
    orders: int = 300,
    duplicate_rate: float = 0.02,
    late_rate: float = 0.03,
    bad_key_rate: float = 0.004,
    bad_quantity_rate: float = 0.0,
) -> list[dict]:
    """Build one ingest batch of events that belong to ``event_date``.

    Returns rows in the shape the landing zone stores: flat JSON objects.
    """
    rng = _rng(seed, event_date)
    rows: list[dict] = []
    counter = 0

    for order_n in range(orders):
        order_id = f"ORD-{event_date.strftime('%Y%m%d')}-{order_n:05d}"
        customer_id = f"CUST-{rng.randint(1, 5000):05d}"
        store_id = f"STORE-{rng.randint(1, 40):02d}"
        sku = f"SKU-{rng.randint(1000, 1400):04d}"
        quantity = rng.choice([1, 1, 1, 2, 2, 3, 4])
        unit_price = rng.randrange(199, 24999)
        payment = rng.choice(PAYMENT_METHODS)
        channel = rng.choice(CHANNELS)
        placed_at = datetime.combine(event_date, datetime.min.time(), tzinfo=timezone.utc) + timedelta(
            seconds=rng.randrange(0, 24 * 3600)
        )

        # Lifecycle: every order is created, some are updated, some are cancelled.
        lifecycle = ["created"]
        if rng.random() < 0.25:
            lifecycle.append("updated")
        if rng.random() < 0.10:
            lifecycle.append("cancelled")

        event_time = placed_at
        for step, event_type in enumerate(lifecycle):
            if step:
                event_time = event_time + timedelta(minutes=rng.randrange(3, 600))
            counter += 1
            # Most events land within an hour; a few arrive days late.
            ingest_lag = timedelta(minutes=rng.randrange(0, 55))
            if rng.random() < late_rate:
                ingest_lag += timedelta(days=rng.randrange(1, 4))
            ingested_at = event_time + ingest_lag

            row = {
                "event_id": _event_id(seed, event_date, counter),
                "order_id": order_id,
                "event_type": event_type,
                "event_time": _iso(event_time),
                "ingested_at": _iso(ingested_at),
                "status": STATUS_BY_EVENT[event_type],
                "customer_id": customer_id,
                "store_id": store_id,
                "sku": sku,
                "quantity": quantity,
                "unit_price_cents": unit_price,
                "currency": rng.choice(CURRENCIES),
                "payment_method": payment,
                "channel": channel,
            }
            rows.append(row)

            if rng.random() < duplicate_rate:
                rows.append(dict(row))  # exact redelivery of the same event

    # Structural dirt: no usable key, or a timestamp that will not parse.
    for _ in range(max(1, int(orders * bad_key_rate))):
        counter += 1
        broken = dict(rows[rng.randrange(len(rows))])
        broken["event_id"] = _event_id(seed, event_date, counter)
        broken["order_id"] = None
        rows.append(broken)

    # Semantic dirt: parses fine, breaks a business rule, so validation must fail.
    # Off unless a caller asks for it, because the demo data should be clean
    # enough to publish and the failure path is covered by tests instead.
    for _ in range(int(orders * bad_quantity_rate)):
        counter += 1
        bad = dict(rows[rng.randrange(len(rows))])
        bad["event_id"] = _event_id(seed, event_date, counter)
        bad["quantity"] = -abs(bad["quantity"])
        rows.append(bad)

    rng.shuffle(rows)
    return rows


def land_batch(raw_root: Path, rows: list[dict], ingest_date: date, batch_id: str) -> Path:
    """Write a batch to the immutable landing zone, one file per batch."""
    target_dir = Path(raw_root) / f"ingest_date={ingest_date.isoformat()}"
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / f"batch-{batch_id}.jsonl"
    with target.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, sort_keys=True) + "\n")
    return target


def generate_days(raw_root: Path, start: date, days: int, seed: int = 42, orders: int = 300) -> list[Path]:
    """Generate and land one batch per business date. Same seed -> same bytes."""
    written = []
    for offset in range(days):
        day = start + timedelta(days=offset)
        rows = generate_batch(seed=seed, event_date=day, orders=orders)
        written.append(land_batch(raw_root, rows, ingest_date=day, batch_id=f"{day.isoformat()}-{seed}"))
    return written
