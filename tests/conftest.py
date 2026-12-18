"""Shared fixtures: one Spark session for the whole suite, one temp root per test."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC = REPO_ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from retail_pipeline.config import PipelinePaths  # noqa: E402


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    # Imported here, not at module level: the DAG-parsing job has Airflow but
    # not PySpark, and it should not need a 300 MB dependency to read a DAG.
    from retail_pipeline.transform import build_spark

    warehouse = tmp_path_factory.mktemp("spark-warehouse")
    session = build_spark(app_name="retail-orders-tests", shuffle_partitions=4, warehouse_dir=warehouse)
    yield session
    session.stop()


@pytest.fixture
def paths(tmp_path) -> PipelinePaths:
    return PipelinePaths(tmp_path / "data").ensure()
