"""Mini data platform: MinIO raw/ -> clean -> PostgreSQL analytics -> archive.

Runs every 10 minutes (and on manual trigger). Each run:
  1. ensure_analytics_schema  create the analytics tables/views if missing
  2. detect_new_files         list raw/ keys not recorded in etl_run_log
  3. clean_and_load           per file: read from MinIO, clean with pandas,
                              load in one transaction, write the run-log row
  4. archive_files            copy raw/ -> processed/, delete from raw/,
                              for every raw/ object whose load committed

Failure handling, file by file:
  * A bad file (reject gate, missing columns, database error) never blocks
    the others: every file is attempted, good ones commit, and the task
    fails at the end naming each bad file, which stays in raw/ for
    inspection.
  * A retry skips files an earlier attempt already committed (they are in
    etl_run_log), so only the failed files are tried again.
  * Archiving reads committed state, not just this run's list, so a file
    whose load committed in a run that then failed is archived by the next
    successful run instead of sitting in raw/ forever.
  * The load itself is idempotent (order_id primary key + ON CONFLICT DO
    NOTHING, plus the etl_run_log unique source_file).
"""

from __future__ import annotations

import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path

# Airflow only puts dags/ on the path; the project root is needed for `include`.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import sqlparse
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.sdk import chain, dag, task
from sqlalchemy import text

from include.config import (
    ALERT_EMAILS,
    ALERT_FROM_EMAIL,
    ANALYTICS_SCHEMA,
    ANALYTICS_SQL,
    MAX_REJECTED_RATIO,
    MINIO_BUCKET_PROCESSED,
    MINIO_BUCKET_RAW,
    PG_CONN_ID,
    SMTP_CONN_ID,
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
    (source_file, source_etag, input_rows, loaded_rows, rejected_rows)
VALUES (:source_file, :source_etag, :input_rows, :loaded_rows, :rejected_rows)
"""


def read_sql_statements(path: Path) -> list[str]:
    """The DDL file's statements. sqlparse lexes SQL, so a ';' inside a
    comment or string literal does not split a statement."""
    sql = sqlparse.format(path.read_text(encoding="utf-8"), strip_comments=True)
    return [s.strip() for s in sqlparse.split(sql, strip_semicolon=True) if s.strip()]


def list_raw_objects(client) -> dict[str, str]:
    """Every CSV in raw/ as {key: ETag}, the ETag without its quotes."""
    objects: dict[str, str] = {}
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=MINIO_BUCKET_RAW):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".csv"):
                objects[obj["Key"]] = obj["ETag"].strip('"')
    return objects


def committed_files(hook: PostgresHook) -> dict[str, str | None]:
    """{source_file: source_etag} for every file whose load committed."""
    rows = hook.get_records(f"SELECT source_file, source_etag FROM {ANALYTICS_SCHEMA}.etl_run_log")
    return {row[0]: row[1] for row in rows}


def load_file(client, engine, key: str) -> None:
    """Download, clean and load one file in a single transaction.

    Raises (and commits nothing) when the file fails the reject gate, lacks
    a required column, or the database refuses the insert.
    """
    obj = client.get_object(Bucket=MINIO_BUCKET_RAW, Key=key)
    etag = obj["ETag"].strip('"')
    result = clean_sales(read_sales_csv(obj["Body"].read()))
    # Reject gate: too much junk in one file fails that file's load.
    if exceeds_reject_ratio(result, MAX_REJECTED_RATIO):
        raise ValueError(
            f"{result.rejected_rows} of {result.input_rows} rows rejected, "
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
                "source_etag": etag,
                "input_rows": result.input_rows,
                "loaded_rows": int(loaded),
                "rejected_rows": result.rejected_rows,
            },
        )
    reasons = result.rejects["reason"].value_counts().to_dict() if not result.rejects.empty else {}
    log.info(
        "%s: input=%s loaded=%s rejected=%s reasons=%s",
        key,
        result.input_rows,
        loaded,
        result.rejected_rows,
        reasons,
    )


DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": TASK_RETRIES,
    "retry_delay": timedelta(minutes=TASK_RETRY_DELAY_MINUTES),
    # Waits 2, 4, ... minutes between tries, capped so a broken run does not hang around.
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
}


def failure_alert() -> SmtpNotifier | None:
    """Email sent when a task fails for good (Airflow only calls it after the last retry)."""
    if not ALERT_EMAILS:
        return None
    return SmtpNotifier(
        smtp_conn_id=SMTP_CONN_ID,
        from_email=ALERT_FROM_EMAIL or None,
        to=ALERT_EMAILS,
        subject="[Airflow] {{ dag.dag_id }}.{{ ti.task_id }} failed",
        html_content=(
            "<p>Task <b>{{ ti.task_id }}</b> in DAG <b>{{ dag.dag_id }}</b> failed "
            "after {{ ti.try_number }} attempt(s).</p>"
            "<ul>"
            "<li>Run: {{ run_id }}</li>"
            "<li>Error: {{ exception }}</li>"
            "<li>Logs: <a href=\"{{ ti.log_url }}\">{{ ti.log_url }}</a></li>"
            "</ul>"
        ),
    )


if (alert := failure_alert()) is not None:
    DEFAULT_ARGS["on_failure_callback"] = alert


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
        """Raw CSV keys that etl_run_log has not recorded yet, sorted."""
        already = committed_files(PostgresHook(postgres_conn_id=PG_CONN_ID))
        keys = sorted(key for key in list_raw_objects(get_minio_client()) if key not in already)
        log.info("Detected %s new file(s) in s3://%s", len(keys), MINIO_BUCKET_RAW)
        return keys

    # 3. Clean and load each file.
    @task
    def clean_and_load(keys: list[str]) -> None:
        """Per file: download, clean, load in one transaction (+ run-log row).

        Every file is attempted even if an earlier one fails, so one bad
        file cannot hold back the good ones. If any file failed, the task
        raises at the end with one line per failed file. Files committed
        by an earlier attempt of this task are skipped, so a retry only
        repeats the files that failed.
        """
        if not keys:
            return
        hook = PostgresHook(postgres_conn_id=PG_CONN_ID)
        already = committed_files(hook)
        client = get_minio_client()
        engine = hook.get_sqlalchemy_engine()
        loaded = 0
        failures: dict[str, str] = {}

        for key in keys:
            if key in already:
                log.info("%s: already loaded by an earlier attempt, skipped", key)
                continue
            try:
                load_file(client, engine, key)
            except Exception as error:  # isolate the file; reported below
                log.exception("%s: load failed, left in s3://%s", key, MINIO_BUCKET_RAW)
                failures[key] = str(error)
                continue
            loaded += 1

        if failures:
            details = "; ".join(f"{key}: {reason}" for key, reason in failures.items())
            raise ValueError(
                f"{len(failures)} of {len(keys)} file(s) failed to load "
                f"({loaded} loaded): {details}"
            )
        log.info("Loaded %s file(s)", loaded)

    # 4. Archive every raw/ object whose load committed. Never touches a
    #    file that has not loaded (new since detect, or failed).
    @task
    def archive_files() -> None:
        """Move committed files raw/ -> processed/.

        Driven by etl_run_log, not by this run's file list, so files that
        committed in an earlier, failed run are archived now too. An object
        whose ETag differs from the one loaded is a re-upload with new
        content under an old key: it is left in raw/ with a warning, and
        the archived original in processed/ is not overwritten.
        """
        client = get_minio_client()
        committed = committed_files(PostgresHook(postgres_conn_id=PG_CONN_ID))
        archived = 0
        for key, etag in sorted(list_raw_objects(client).items()):
            if key not in committed:
                continue
            loaded_etag = committed[key]
            if loaded_etag is not None and loaded_etag != etag:
                log.warning(
                    "%s was re-uploaded with different content after it was loaded; "
                    "left in s3://%s (use a new key to load it)",
                    key,
                    MINIO_BUCKET_RAW,
                )
                continue
            client.copy_object(
                Bucket=MINIO_BUCKET_PROCESSED,
                Key=key,
                CopySource={"Bucket": MINIO_BUCKET_RAW, "Key": key},
            )
            client.delete_object(Bucket=MINIO_BUCKET_RAW, Key=key)
            archived += 1
            log.info("Archived CSV files into s3://%s/%s -> s3://%s/", MINIO_BUCKET_RAW, key, MINIO_BUCKET_PROCESSED)
        log.info("Archived %s file(s)", archived)

    # Run order, top to bottom. Only detect -> clean_and_load passes a
    # value (the new keys, via XCom); every other task reads its state.
    detected = detect_new_files()
    chain(ensure_analytics_schema(), detected, clean_and_load(detected), archive_files())


mini_data_platform()
