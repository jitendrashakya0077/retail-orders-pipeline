"""Promoting a validated partition into the serving layer, and the manifest.

The write path is write-audit-publish: the transform writes to a staging zone,
the validation gate reads it back from disk, and only a partition that passed
is swapped into the warehouse. A failed run therefore never leaves half-written
data in the table a dashboard reads.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .transform import raw_files


def new_run_id() -> str:
    return f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def fingerprint_raw(raw_root: Path) -> str:
    """Cheap identity of the landing zone: file names and sizes, not contents.

    Used only to skip a rerun that provably has nothing new to read. It is a
    coarse signal on purpose - hashing every file on every run would cost more
    than the transform it is trying to avoid.
    """
    digest = hashlib.sha256()
    for path in raw_files(raw_root):
        stat = os.stat(path)
        digest.update(f"{Path(path).name}:{stat.st_size}\n".encode("utf-8"))
    return digest.hexdigest()


def write_json_atomic(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def read_manifest(paths, dt: str) -> dict | None:
    path = paths.reports / f"dt={dt}" / "manifest.json"
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def read_transform_stats(paths, dt: str) -> dict:
    path = paths.reports / f"dt={dt}" / "transform_stats.json"
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def partition_checksum(spark: SparkSession, path: Path) -> dict:
    """Row count plus a content hash of a partition, used to prove idempotency.

    The hash is built by hashing every row and then hashing the sorted list of
    row hashes, so it does not depend on file layout or row order. Collecting
    the row hashes into one task is fine at this scale and is deliberately not
    how you would do it at ten times the data - see README.
    """
    df = spark.read.parquet(str(path))
    columns = [c for c in df.columns]
    row_hash = F.sha2(
        F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("~null~")) for c in columns]), 256
    )
    row = df.select(row_hash.alias("h")).agg(
        F.count("*").alias("rows"),
        F.sha2(F.concat_ws("", F.array_sort(F.collect_list("h"))), 256).alias("checksum"),
    ).collect()[0]
    return {"rows": int(row["rows"]), "checksum": row["checksum"]}


def publish_partition(paths, dt: str) -> Path:
    """Swap a validated staging partition into the warehouse.

    Not a single atomic operation on a plain filesystem: the old partition is
    removed and the new one renamed into place. That is why the swap happens
    last, after validation, and why readers tolerate a partition being briefly
    absent. A table format with a commit log (Delta, Iceberg, Hudi) makes this
    genuinely atomic - the tradeoff is written up in the README.
    """
    source = paths.staging / f"dt={dt}"
    if not source.exists():
        raise FileNotFoundError(f"no staged partition for dt={dt} at {source}")
    destination = paths.warehouse / f"dt={dt}"
    swap = paths.root / "staging" / "_swap" / f"dt={dt}"
    if swap.exists():
        shutil.rmtree(swap)
    swap.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(source, swap)
    if destination.exists():
        shutil.rmtree(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    os.replace(swap, destination)
    return destination


def orders_by_status(df: DataFrame) -> dict:
    return {row["status"]: row["count"] for row in df.groupBy("status").count().collect()}


def publish_for_date(spark: SparkSession, paths, dt: str, run_id: str, checks) -> dict:
    """Promote the partition, then record what was promoted in the manifest."""
    staged = spark.read.parquet(str(paths.staging / f"dt={dt}"))
    row_count = staged.count()
    gross = staged.agg(F.coalesce(F.sum("gross_amount_cents"), F.lit(0)).alias("gross")).collect()[0]["gross"]
    status_counts = orders_by_status(staged)

    published_path = publish_partition(paths, dt)
    after = partition_checksum(spark, published_path)

    manifest = {
        "dt": dt,
        "run_id": run_id,
        "status": "published",
        "published_at": utc_now(),
        "row_count": int(row_count),
        "gross_revenue_cents": int(gross or 0),
        "orders_by_status": status_counts,
        "partition_checksum": after["checksum"],
        "transform": read_transform_stats(paths, dt),
        "checks": [c.as_dict() if hasattr(c, "as_dict") else c for c in checks],
        "input_fingerprint": fingerprint_raw(paths.raw),
        "warehouse_path": str(published_path),
    }
    write_json_atomic(paths.reports / f"dt={dt}" / "manifest.json", manifest)
    return manifest


def write_failed_manifest(paths, dt: str, run_id: str, checks) -> dict:
    manifest = {
        "dt": dt,
        "run_id": run_id,
        "status": "failed",
        "failed_at": utc_now(),
        "transform": read_transform_stats(paths, dt),
        "checks": [c.as_dict() if hasattr(c, "as_dict") else c for c in checks],
        "input_fingerprint": fingerprint_raw(paths.raw),
    }
    write_json_atomic(paths.reports / f"dt={dt}" / "manifest.json", manifest)
    return manifest
