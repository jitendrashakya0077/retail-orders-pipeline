"""Filesystem layout for every zone the pipeline touches.

All zones live under one root so the whole pipeline can be pointed at a temp
directory in tests or at a mounted volume in production.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

DEFAULT_ROOT = Path(__file__).resolve().parents[2] / "data"


@dataclass(frozen=True)
class PipelinePaths:
    root: Path

    @property
    def raw(self) -> Path:
        """Immutable landing zone: one directory per ingest date, append-only."""
        return self.root / "raw" / "events"

    @property
    def staging(self) -> Path:
        """Per-date output of the transform, before it is validated."""
        return self.root / "staging" / "orders"

    @property
    def warehouse(self) -> Path:
        """Serving layer: Parquet partitioned by dt=YYYY-MM-DD."""
        return self.root / "warehouse" / "orders"

    @property
    def quarantine(self) -> Path:
        """Rows that cannot be parsed at all, kept with a reason instead of dropped."""
        return self.root / "quarantine" / "orders"

    @property
    def reports(self) -> Path:
        """Per-date manifests: row counts, checks, input fingerprint."""
        return self.root / "reports" / "orders"

    @property
    def spark_warehouse(self) -> Path:
        return self.root / "_spark-warehouse"

    def ensure(self) -> "PipelinePaths":
        for path in (self.raw, self.staging, self.warehouse, self.quarantine, self.reports):
            path.mkdir(parents=True, exist_ok=True)
        return self

    def partition(self, zone: str, dt: str) -> Path:
        base = {"staging": self.staging, "warehouse": self.warehouse, "reports": self.reports}[zone]
        return base / f"dt={dt}"


def resolve_root(explicit: str | None = None) -> Path:
    if explicit:
        return Path(explicit).expanduser().resolve()
    return Path(os.environ.get("RETAIL_PIPELINE_HOME", DEFAULT_ROOT)).expanduser().resolve()
