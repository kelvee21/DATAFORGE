from itertools import pairwise

import pytest

from include.config import PROJECT_ROOT

pytest.importorskip("airflow")
# Airflow's DAG parsing needs fcntl, which only exists on Linux/macOS (run this in Docker).
pytest.importorskip("fcntl")

from airflow.models import DagBag  # only import once we know Airflow can run


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(PROJECT_ROOT / "dags"))
    assert bag.import_errors == {}
    # bag.dags, not bag.get_dag(): in Airflow 3 get_dag() queries the
    # metadata DB (DagModel), which a fresh CI runner has not migrated.
    # These are pure structure tests -- the parsed DAG is enough.
    return bag.dags["mini_data_platform"]


def test_dag_has_expected_tasks(dag):
    assert set(dag.task_ids) == {
        "ensure_analytics_schema",
        "detect_new_files",
        "clean_and_load",
        "archive_files",
    }


def test_tasks_run_in_order(dag):
    order = ["ensure_analytics_schema", "detect_new_files", "clean_and_load", "archive_files"]
    for upstream, downstream in pairwise(order):
        assert dag.get_task(downstream).upstream_task_ids == {upstream}


def test_tasks_retry(dag):
    for task in dag.tasks:
        assert task.retries >= 2
        assert task.retry_exponential_backoff


def test_dag_is_scheduled_not_manual_only(dag):
    # Airflow 3 renamed schedule_interval to timetable; the cron expression
    # is what proves the DAG runs every 10 minutes without a manual trigger.
    assert getattr(dag.timetable, "expression", None) == "*/10 * * * *"
