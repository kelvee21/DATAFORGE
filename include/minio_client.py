"""The one place a MinIO/S3 client is built.

The DAG, the generator's upload and the bucket init script all need the
same endpoint and credentials (from include/config.py) — building the
client in three places is how endpoint config drifts. Importing this
module imports boto3; pure-code paths (transform, generator rows) avoid
importing it so their tests stay boto3-free.
"""

from __future__ import annotations

import boto3

from include.config import MINIO_ACCESS_KEY, MINIO_ENDPOINT, MINIO_SECRET_KEY


def get_minio_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )
