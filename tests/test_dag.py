"""The DAG must parse and keep the properties the retries depend on.

Skipped when Airflow is not installed: the pipeline itself does not need it,
and CI runs this file in a separate job that does install it.
"""
from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("airflow", reason="airflow is optional; see requirements-airflow.txt")

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_dag_parses_without_import_errors(tmp_path, monkeypatch):
    from airflow.models import DagBag

    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path / "airflow"))
    bag = DagBag(dag_folder=str(REPO_ROOT / "dags"), include_examples=False)

    assert bag.import_errors == {}
    # Read from the parsed bag rather than get_dag(): that would hit the Airflow
    # metadata database, and parsing a DAG must not need one.
    assert "retail_orders_daily" in bag.dags


def test_dag_has_retries_catchup_and_the_four_stages(tmp_path, monkeypatch):
    from airflow.models import DagBag

    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path / "airflow"))
    bag = DagBag(dag_folder=str(REPO_ROOT / "dags"), include_examples=False)
    dag = bag.dags["retail_orders_daily"]

    assert dag.catchup is True
    assert dag.max_active_runs == 1
    assert dag.default_args["retries"] >= 1
    assert {task.task_id for task in dag.tasks} == {
        "land_events",
        "transform_orders",
        "validate_orders",
        "publish_orders",
    }
    order = [task.task_id for task in dag.topological_sort()]
    assert order.index("transform_orders") < order.index("validate_orders") < order.index("publish_orders")
