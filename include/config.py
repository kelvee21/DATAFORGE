"""Shared settings for the mini data platform.

The generator, the DAG and the MinIO init script all import from here so
they never disagree on a bucket, a table or a connection. Inside compose
the env vars point at service names (minio:9000, postgres:5432); on the
host the defaults point at the published ports (localhost:9000).
"""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

ANALYTICS_SCHEMA = "analytics"
ANALYTICS_SQL = PROJECT_ROOT / "include" / "sql" / "create_analytics_postgres.sql"

PG_CONN_ID = os.getenv("PG_CONN_ID", "postgres_analytics")

# --- MinIO -------------------------------------------------------------------
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_BUCKET_RAW = os.getenv("MINIO_BUCKET_RAW", "raw")
MINIO_BUCKET_PROCESSED = os.getenv("MINIO_BUCKET_PROCESSED", "processed")

# Columns that must exist in the source CSV.
REQUIRED_COLUMNS = [
    "order_id",
    "order_date",
    "customer_id",
    "product",
    "category",
    "quantity",
    "unit_price",
]

# The run fails if more than this share of rows is rejected.
MAX_REJECTED_RATIO = float(os.getenv("MAX_REJECTED_RATIO", "0.05"))

# Retry settings shared by every task.
TASK_RETRIES = int(os.getenv("TASK_RETRIES", "2"))
TASK_RETRY_DELAY_MINUTES = int(os.getenv("TASK_RETRY_DELAY_MINUTES", "2"))

# Failure alerts: a task that fails after all its retries sends an email through Gmail.
SMTP_CONN_ID = os.getenv("SMTP_CONN_ID", "smtp_gmail")
ALERT_FROM_EMAIL = os.getenv("GMAIL_USER", "")
# Comma-separated list. Empty means no alert emails are sent.
ALERT_EMAILS = [email.strip() for email in os.getenv("ALERT_EMAIL", "").split(",") if email.strip()]
