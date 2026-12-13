"""End-to-end run against real MinIO and PostgreSQL inside the compose stack.

Skipped by default. Run it inside the airflow container with the stack up
(pytest is a dev dependency, so install it in the container first, and
pause the DAG so the 10-minute schedule cannot race this test):
    docker compose exec --user airflow airflow-scheduler python -m pip install pytest==8.4.2
    docker compose exec airflow-scheduler airflow dags pause mini_data_platform
    docker compose exec airflow-scheduler bash -c "cd /opt/airflow && RUN_INTEGRATION=1 python -m pytest tests/test_pipeline_integration.py -q"
    docker compose exec airflow-scheduler airflow dags unpause mini_data_platform

The tests upload seeded files to raw/, run the DAG, and read the
warehouse back. The happy-path test asserts exact seeded counts
(500 in / 496 loaded / 4 rejected for seed 44 -- seeds are partitioned
per test, because loaded_rows for a source_file is 0 when its order_ids
already landed under another key), idempotency across a second run,
archive into processed/, and KPI views reconciling with fact_sales.
Later tests cover multiple files in one run, a bad file failing the DAG
without blocking the good files around it (and the committed leftovers
being archived by the next green run), and a re-uploaded key being
skipped by detect (etl_run_log subtraction) and handled by ETag. They expect a fresh warehouse for
their seeds (CI provides one); rerunning locally against a dirty
warehouse breaks the exact-count assertions first.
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


def _dag():
    from airflow.models import DagBag

    from include.config import PROJECT_ROOT

    return DagBag(dag_folder=str(PROJECT_ROOT / "dags")).get_dag("mini_data_platform")


def _hook():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    from include.config import PG_CONN_ID

    return PostgresHook(postgres_conn_id=PG_CONN_ID)


def _bucket_keys(bucket: str) -> list[str]:
    from include.minio_client import get_minio_client as minio_client

    client = minio_client()
    return [obj["Key"] for obj in client.list_objects_v2(Bucket=bucket).get("Contents", [])]


def _delete(bucket: str, key: str) -> None:
    from include.minio_client import get_minio_client as minio_client

    minio_client().delete_object(Bucket=bucket, Key=key)


def _run_log_row(key: str):
    row = _hook().get_first(
        "SELECT input_rows, loaded_rows, rejected_rows FROM analytics.etl_run_log "
        "WHERE source_file = %s",
        (key,),
    )
    return None if row is None else tuple(int(v) for v in row)


def test_full_run_loads_warehouse_and_is_idempotent():
    from data_generator.generate_sales import (
        generate_rows,
        object_key,
        rows_to_csv,
        upload_csv,
    )
    from include.config import MINIO_BUCKET_PROCESSED, MINIO_BUCKET_RAW
    from include.minio_client import get_minio_client as minio_client

    # One seeded file. Seed 44 is this test's alone (the CI smoke step
    # uses seed 43): fresh key, fresh order_ids, so the run-log row must
    # carry the exact seeded counts.
    key = upload_csv(
        rows_to_csv(generate_rows(rows=500, seed=44, bad_rate=0.02)), object_key(44)
    )

    first_counts = run_dag_and_read_warehouse()
    assert first_counts[0] > 0
    assert first_counts[0] == first_counts[1]
    assert _run_log_row(key) == (500, 496, 4)

    # The file was archived out of raw/ into processed/ (listed after the run).
    client = minio_client()
    processed = [
        obj["Key"]
        for obj in client.list_objects_v2(Bucket=MINIO_BUCKET_PROCESSED).get("Contents", [])
    ]
    raw = [
        obj["Key"] for obj in client.list_objects_v2(Bucket=MINIO_BUCKET_RAW).get("Contents", [])
    ]
    assert any(key.startswith("sales_seed44_") for key in processed)
    assert not any(key.startswith("sales_seed44_") for key in raw)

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


def test_multiple_new_files_load_in_one_run():
    from data_generator.generate_sales import generate_rows, object_key, rows_to_csv, upload_csv
    from include.config import MINIO_BUCKET_PROCESSED, MINIO_BUCKET_RAW

    keys = [
        upload_csv(
            rows_to_csv(generate_rows(rows=200, seed=seed, bad_rate=0.02)), object_key(seed)
        )
        for seed in (7, 8)
    ]

    assert _dag().test().state == "success"

    hook = _hook()
    for key in keys:
        row = _run_log_row(key)
        assert row is not None
        facts = hook.get_first(
            "SELECT COUNT(*) FROM analytics.fact_sales WHERE source_file = %s", (key,)
        )[0]
        assert facts == row[1] > 0
        assert key in _bucket_keys(MINIO_BUCKET_PROCESSED)
        assert key not in _bucket_keys(MINIO_BUCKET_RAW)


def test_bad_file_does_not_block_others_and_leftovers_archive_later():
    """Reject gate through the whole DAG. detect returns keys sorted, so
    the bad file (mmm) sits between two good ones (aaa, zzz). Every file is
    attempted: both good files commit, the bad one fails, and the task
    fails at the end, so archive_files does not run in that DAG run. Once
    the bad file is removed, the next run archives the two committed
    leftovers (archive reads etl_run_log, not just that run's list)."""
    from data_generator.generate_sales import generate_rows, rows_to_csv, upload_csv
    from include.config import MINIO_BUCKET_PROCESSED, MINIO_BUCKET_RAW

    good_keys = ["sales_aaa_good_seed21.csv", "sales_zzz_good_seed23.csv"]
    bad_key = "sales_mmm_bad_seed22.csv"
    upload_csv(rows_to_csv(generate_rows(rows=100, seed=21, bad_rate=0.0)), good_keys[0])
    upload_csv(rows_to_csv(generate_rows(rows=500, seed=22, bad_rate=0.20)), bad_key)
    upload_csv(rows_to_csv(generate_rows(rows=100, seed=23, bad_rate=0.0)), good_keys[1])
    try:
        dag = _dag()
        # Retry timing is asserted structurally in test_dag.py; here the
        # point is failure propagation, without 2+4 minute backoff sleeps.
        dag.get_task("clean_and_load").retries = 0

        assert dag.test().state == "failed"

        hook = _hook()
        for key in good_keys:  # loaded on both sides of the bad file
            facts = hook.get_first(
                "SELECT COUNT(*) FROM analytics.fact_sales WHERE source_file = %s", (key,)
            )[0]
            assert facts == 100
            assert _run_log_row(key) == (100, 100, 0)
        assert _run_log_row(bad_key) is None
        raw = _bucket_keys(MINIO_BUCKET_RAW)
        assert all(key in raw for key in [*good_keys, bad_key])  # nothing archived yet

        # Operator removes the bad file; the next run is green and sweeps
        # the two committed files into processed/.
        _delete(MINIO_BUCKET_RAW, bad_key)
        assert _dag().test().state == "success"
        raw = _bucket_keys(MINIO_BUCKET_RAW)
        processed = _bucket_keys(MINIO_BUCKET_PROCESSED)
        for key in good_keys:
            assert key not in raw and key in processed
            assert _run_log_row(key) == (100, 100, 0)  # not reloaded
    finally:
        for key in [*good_keys, bad_key]:
            _delete(MINIO_BUCKET_RAW, key)
            _delete(MINIO_BUCKET_PROCESSED, key)


def test_reuploaded_key_is_skipped_by_detect():
    """Layer-1 idempotency: once a key is in etl_run_log, detect filters
    it out even if the object reappears in raw/ (the PK layer is covered
    by the happy-path second run). archive_files compares ETags: an
    identical re-upload is archived again (same bytes, nothing lost); a
    re-upload with different content stays in raw/ so the archived
    original is never overwritten by data that was never loaded."""
    from data_generator.generate_sales import generate_rows, object_key, rows_to_csv, upload_csv
    from include.config import MINIO_BUCKET_PROCESSED, MINIO_BUCKET_RAW

    key = object_key(33)
    text = rows_to_csv(generate_rows(rows=150, seed=33, bad_rate=0.02))
    upload_csv(text, key)
    try:
        assert _dag().test().state == "success"
        assert key in _bucket_keys(MINIO_BUCKET_PROCESSED)

        hook = _hook()

        def facts_for_key() -> int:
            return hook.get_first(
                "SELECT COUNT(*) FROM analytics.fact_sales WHERE source_file = %s", (key,)
            )[0]

        facts_before = facts_for_key()
        assert facts_before > 0
        log_before = _run_log_row(key)

        # Identical bytes under the same key: skipped by detect, archived.
        upload_csv(text, key)
        assert _dag().test().state == "success"
        assert facts_for_key() == facts_before
        assert _run_log_row(key) == log_before
        assert key not in _bucket_keys(MINIO_BUCKET_RAW)

        # Different bytes under the same key: skipped by detect, left in raw/.
        upload_csv(rows_to_csv(generate_rows(rows=150, seed=34, bad_rate=0.0)), key)
        assert _dag().test().state == "success"
        assert facts_for_key() == facts_before
        assert _run_log_row(key) == log_before
        assert key in _bucket_keys(MINIO_BUCKET_RAW)
    finally:
        _delete(MINIO_BUCKET_RAW, key)
        _delete(MINIO_BUCKET_PROCESSED, key)
