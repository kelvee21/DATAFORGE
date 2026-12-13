"""End-to-end run against real MinIO and PostgreSQL inside the compose stack.

Skipped by default. Run it inside the airflow container with the stack up
(pytest is a dev dependency, so install it in the container first, and
pause the DAG so the 10-minute schedule cannot race this test):
    docker compose exec --user airflow airflow-scheduler python -m pip install pytest==8.4.2
    docker compose exec airflow-scheduler airflow dags pause mini_data_platform
    docker compose exec airflow-scheduler bash -c "cd /opt/airflow && RUN_INTEGRATION=1 python -m pytest tests/test_pipeline_integration.py -q"
    docker compose exec airflow-scheduler airflow dags unpause mini_data_platform

The test uploads one seeded file, runs the DAG twice, and asserts the
warehouse is identical after the second run (idempotency) and that the
KPI views reconcile with fact_sales.
"""

import os

import pytest

from include.config import PROJECT_ROOT

pytestmark = [
    pytest.mark.skipif(
        os.getenv("RUN_INTEGRATION") != "1",
        reason="set RUN_INTEGRATION=1 to run against MinIO and PostgreSQL",
    ),
    pytest.mark.integration,
]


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

    # The KPI views must reconcile with the fact table, to the cent.
    fact_revenue = float(
        hook.get_first("SELECT COALESCE(SUM(revenue), 0) FROM analytics.fact_sales")[0]
    )
    daily_revenue = float(
        hook.get_first("SELECT COALESCE(SUM(daily_revenue), 0) FROM analytics.vw_daily_revenue")[0]
    )
    view_total = hook.get_first("SELECT total_revenue, orders FROM analytics.vw_avg_order_value")
    assert abs(fact_revenue - daily_revenue) < 0.01
    assert abs(fact_revenue - float(view_total[0])) < 0.01
    assert int(view_total[1]) == int(counts[0])

    return tuple(counts)


def test_full_run_loads_warehouse_and_is_idempotent():
    from data_generator.generate_sales import (
        generate_rows,
        object_key,
        rows_to_csv,
        upload_csv,
    )
    from include.config import MINIO_BUCKET_PROCESSED, MINIO_BUCKET_RAW
    from include.minio_client import get_minio_client as minio_client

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


def test_reject_gate_fails_above_the_limit_and_leaves_file_in_raw():
    """The lecture's Break 3, mapped: good code + bad file must fail the
    load, write no run-log row, and leave the file in raw/ for inspection.
    Calls the task directly (no scheduler, no retry sleeps)."""
    from airflow.models import DagBag
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    from data_generator.generate_sales import generate_rows, object_key, rows_to_csv, upload_csv
    from include.config import MINIO_BUCKET_RAW, PG_CONN_ID
    from include.minio_client import get_minio_client as minio_client

    # 20% bad rows is far above the 5% gate.
    key = object_key(123)
    upload_csv(rows_to_csv(generate_rows(rows=500, seed=123, bad_rate=0.20)), key)
    client = minio_client()
    try:
        dag = DagBag(dag_folder=str(PROJECT_ROOT / "dags")).get_dag("mini_data_platform")
        clean_and_load = dag.get_task("clean_and_load").python_callable

        hook = PostgresHook(postgres_conn_id=PG_CONN_ID)
        facts_before = hook.get_first("SELECT COUNT(*) FROM analytics.fact_sales")[0]

        with pytest.raises(ValueError, match="rows rejected"):
            clean_and_load([key])

        # Nothing loaded, nothing logged, file untouched in raw/.
        assert hook.get_first("SELECT COUNT(*) FROM analytics.fact_sales")[0] == facts_before
        logged = hook.get_first(
            "SELECT COUNT(*) FROM analytics.etl_run_log WHERE source_file = %s", (key,)
        )
        assert logged[0] == 0
        raw_keys = [
            obj["Key"]
            for obj in client.list_objects_v2(Bucket=MINIO_BUCKET_RAW).get("Contents", [])
        ]
        assert key in raw_keys
    finally:
        client.delete_object(Bucket=MINIO_BUCKET_RAW, Key=key)
