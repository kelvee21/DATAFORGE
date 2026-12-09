"""End-to-end run against real MinIO and PostgreSQL inside the compose stack.

Skipped by default. Run it inside the airflow container with the stack up
(pytest is a dev dependency, so install it in the container first, and
pause the DAG so the 10-minute schedule cannot race this test):
    docker compose exec --user airflow airflow-scheduler python -m pip install pytest==8.4.2
    docker compose exec airflow-scheduler airflow dags pause mini_data_platform
    docker compose exec airflow-scheduler bash -c "cd /opt/airflow && RUN_INTEGRATION=1 python -m pytest tests/test_pipeline_integration.py -q"
    docker compose exec airflow-scheduler airflow dags unpause mini_data_platform

The test uploads one seeded file, runs the DAG twice, and asserts the
warehouse is identical after the second run (idempotency).
"""

import os

import pytest

from include.config import PROJECT_ROOT

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION") != "1",
    reason="set RUN_INTEGRATION=1 to run against MinIO and PostgreSQL",
)


def run_dag_and_read_warehouse():
    from airflow.models import DagBag
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    from include.config import PG_CONN_ID

    dag = DagBag(dag_folder=str(PROJECT_ROOT / "dags")).get_dag("mini_data_platform")
    assert dag.test().state == "success"

    hook = PostgresHook(postgres_conn_id=PG_CONN_ID)
    counts = hook.get_first(
        "SELECT (SELECT COUNT(*) FROM analytics.fact_sales), "
        "(SELECT COALESCE(SUM(loaded_rows), 0) FROM analytics.etl_run_log)"
    )
    return tuple(counts)


def test_full_run_loads_warehouse_and_is_idempotent():
    from dags.mini_data_platform import minio_client
    from data_generator.generate_sales import (
        generate_rows,
        object_key,
        rows_to_csv,
        upload_csv,
    )
    from include.config import MINIO_BUCKET_PROCESSED, MINIO_BUCKET_RAW

    # One seeded file with a known bad-row share (2% of 500 = about 10 rows).
    upload_csv(rows_to_csv(generate_rows(rows=500, seed=42, bad_rate=0.02)), object_key(42))

    first_counts = run_dag_and_read_warehouse()
    assert first_counts[0] > 0
    assert first_counts[0] == first_counts[1]

    # The file was archived out of raw/ into processed/ (listed after the run).
    client = minio_client()
    processed = [
        obj["Key"]
        for obj in client.list_objects_v2(Bucket=MINIO_BUCKET_PROCESSED).get("Contents", [])
    ]
    raw = [
        obj["Key"] for obj in client.list_objects_v2(Bucket=MINIO_BUCKET_RAW).get("Contents", [])
    ]
    assert any(key.startswith("sales_seed42_") for key in processed)
    assert not any(key.startswith("sales_seed42_") for key in raw)

    # A second run must give the same warehouse, not doubled rows.
    second_counts = run_dag_and_read_warehouse()
    assert second_counts == first_counts
