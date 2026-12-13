"""Mini data platform: MinIO raw/ -> clean -> PostgreSQL analytics -> archive.

Runs every 10 minutes (and on manual trigger). Each run:
  1. ensure_analytics_schema  create the analytics tables if missing
  2. detect_new_files         list raw/ keys not recorded in etl_run_log
  3. clean_and_load           per file: read from MinIO, clean with pandas,
                              load in one transaction, write the run-log row
  4. archive_files            copy raw/ -> processed/, delete from raw/
                              (only for files whose load committed)

A file is only ever archived after its load commits, and the load itself is
idempotent (order_id primary key + ON CONFLICT DO NOTHING, plus the
etl_run_log unique source_file), so a retry after a partial failure is safe.
"""

from __future__ import annotations

import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path

# Airflow only puts dags/ on the path; the project root is needed for `include`.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import chain, dag, task
from sqlalchemy import text

from include.config import (
    ANALYTICS_SCHEMA,
    ANALYTICS_SQL,
    MAX_REJECTED_RATIO,
    MINIO_BUCKET_PROCESSED,
    MINIO_BUCKET_RAW,
    PG_CONN_ID,
    TASK_RETRIES,
    TASK_RETRY_DELAY_MINUTES,
)
from include.minio_client import get_minio_client
from include.transform import clean_sales, exceeds_reject_ratio, read_sales_csv

log = logging.getLogger(__name__)

INSERT_FACT_SQL = f"""
INSERT INTO {ANALYTICS_SCHEMA}.fact_sales
    (order_id, order_date, customer_id, product, category,
     quantity, unit_price, revenue, source_file)
VALUES (:order_id, :order_date, :customer_id, :product, :category,
        :quantity, :unit_price, :revenue, :source_file)
ON CONFLICT (order_id) DO NOTHING
"""

INSERT_LOG_SQL = f"""
INSERT INTO {ANALYTICS_SCHEMA}.etl_run_log
    (source_file, input_rows, loaded_rows, rejected_rows)
VALUES (:source_file, :input_rows, :loaded_rows, :rejected_rows)
"""


def read_sql_statements(path: Path) -> list[str]:
    return [part.strip() for part in path.read_text(encoding="utf-8").split(";") if part.strip()]


def list_raw_keys(client) -> list[str]:
    keys: list[str] = []
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=MINIO_BUCKET_RAW):
        keys.extend(obj["Key"] for obj in page.get("Contents", []) if obj["Key"].endswith(".csv"))
    return sorted(keys)


DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": TASK_RETRIES,
    "retry_delay": timedelta(minutes=TASK_RETRY_DELAY_MINUTES),
    # Waits 2, 4, ... minutes between tries, capped so a broken run does not hang around.
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
}


@dag(
    dag_id="mini_data_platform",
    description="Detect sales CSVs in MinIO, clean them, and load the analytics schema",
    start_date=datetime(2026, 1, 1),
    schedule="*/10 * * * *",  # every 10 minutes
    catchup=False,
    max_active_runs=1,
    tags=["mini-data-platform", "etl", "minio", "postgres"],
    default_args=DEFAULT_ARGS,
)
def mini_data_platform():
    # 1. Schema first, so detect can read etl_run_log.
    @task
    def ensure_analytics_schema() -> None:
        """Create the analytics schema/tables/views if they do not exist yet."""
        engine = PostgresHook(postgres_conn_id=PG_CONN_ID).get_sqlalchemy_engine()
        with engine.begin() as conn:
            for statement in read_sql_statements(ANALYTICS_SQL):
                conn.exec_driver_sql(statement)

    # 2. New files only: in raw/ but not yet in etl_run_log.
    @task
    def detect_new_files() -> list[str]:
        """Raw CSV keys that etl_run_log has not recorded yet."""
        hook = PostgresHook(postgres_conn_id=PG_CONN_ID)
        already = {
            row[0] for row in hook.get_records(f"SELECT source_file FROM {ANALYTICS_SCHEMA}.etl_run_log")
        }
        keys = [key for key in list_raw_keys(get_minio_client()) if key not in already]
        log.info("Detected %s new file(s) in s3://%s", len(keys), MINIO_BUCKET_RAW)
        return keys

    # 3. Clean and load each file. Returns only the keys that loaded.
    @task
    def clean_and_load(keys: list[str]) -> list[str]:
        """Per file: download, clean, load in one transaction (+ run-log row).

        Returns the keys that loaded, so archive_files only archives files
        whose load committed. If a file fails the reject gate the task
        raises; files already loaded in this run are in etl_run_log, so the
        retry skips them and only the failed file is retried.
        """
        if not keys:
            return []
        client = get_minio_client()
        engine = PostgresHook(postgres_conn_id=PG_CONN_ID).get_sqlalchemy_engine()
        loaded_keys: list[str] = []

        for key in keys:
            body = client.get_object(Bucket=MINIO_BUCKET_RAW, Key=key)["Body"].read()
            result = clean_sales(read_sales_csv(body))
            # Reject gate: too much junk in one file fails the load.
            if exceeds_reject_ratio(result, MAX_REJECTED_RATIO):
                raise ValueError(
                    f"{key}: {result.rejected_rows} of {result.input_rows} rows rejected, "
                    f"above the {MAX_REJECTED_RATIO:.0%} limit"
                )

            records = result.valid.to_dict("records")
            for record in records:
                record["order_date"] = record["order_date"].isoformat()
                record["source_file"] = key

            # One transaction per file: facts + run-log row together.
            with engine.begin() as conn:
                if records:
                    conn.execute(text(INSERT_FACT_SQL), records)
                loaded = conn.execute(
                    text(f"SELECT COUNT(*) FROM {ANALYTICS_SCHEMA}.fact_sales WHERE source_file = :key"),
                    {"key": key},
                ).scalar_one()
                conn.execute(
                    text(INSERT_LOG_SQL),
                    {
                        "source_file": key,
                        "input_rows": result.input_rows,
                        "loaded_rows": int(loaded),
                        "rejected_rows": result.rejected_rows,
                    },
                )
            reasons = (
                result.rejects["reason"].value_counts().to_dict() if not result.rejects.empty else {}
            )
            log.info(
                "%s: input=%s loaded=%s rejected=%s reasons=%s",
                key,
                result.input_rows,
                loaded,
                result.rejected_rows,
                reasons,
            )
            loaded_keys.append(key)
        return loaded_keys

    # 4. Archive loaded files in processed/. Failed loads never reach here.
    @task
    def archive_files(keys: list[str]) -> None:
        """Move loaded files raw/ -> processed/. Runs only on committed loads."""
        if not keys:
            return
        client = get_minio_client()
        for key in keys:
            client.copy_object(
                Bucket=MINIO_BUCKET_PROCESSED,
                Key=key,
                CopySource={"Bucket": MINIO_BUCKET_RAW, "Key": key},
            )
            client.delete_object(Bucket=MINIO_BUCKET_RAW, Key=key)
            log.info("Archived s3://%s/%s -> s3://%s/", MINIO_BUCKET_RAW, key, MINIO_BUCKET_PROCESSED)

    # Build the tasks. Arguments pass values through XCom:
    # detected keys -> clean_and_load -> loaded keys -> archive_files.
    ensure = ensure_analytics_schema()
    detected = detect_new_files()
    loaded = clean_and_load(detected)
    archived = archive_files(loaded)

    # Run order, top to bottom. chain() also sets the first link
    # (ensure -> detect), which passes no value.
    chain(ensure, detected, loaded, archived)


mini_data_platform()
