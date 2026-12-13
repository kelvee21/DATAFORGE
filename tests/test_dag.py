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


def test_ddl_splits_into_whole_statements(tmp_path):
    from dags.mini_data_platform import read_sql_statements

    statements = read_sql_statements(PROJECT_ROOT / "include" / "sql" / "create_analytics_postgres.sql")
    assert statements[0] == "CREATE SCHEMA IF NOT EXISTS analytics"
    assert sum(s.startswith("CREATE OR REPLACE VIEW") for s in statements) == 5
    sql = tmp_path / "x.sql"
    sql.write_text("-- a comment; with a semicolon\nSELECT ';' AS x;\nSELECT 2;\n")
    assert read_sql_statements(sql) == ["SELECT ';' AS x", "SELECT 2"]
