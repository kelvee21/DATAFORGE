"""Create the MinIO buckets the platform needs. Run once by the
minio-init compose service (in the Airflow image, so no extra mc image
is pulled); safe to re-run -- existing buckets are left alone.

    python -m scripts.init_minio
"""

from __future__ import annotations

from botocore.exceptions import ClientError

from include.config import MINIO_BUCKET_PROCESSED, MINIO_BUCKET_RAW
from include.minio_client import get_minio_client


def ensure_bucket(client, name: str) -> None:
    try:
        client.head_bucket(Bucket=name)
        print(f"bucket exists: {name}")
    except ClientError:
        client.create_bucket(Bucket=name)
        print(f"bucket created: {name}")


def main() -> None:
    client = get_minio_client()
    ensure_bucket(client, MINIO_BUCKET_RAW)
    ensure_bucket(client, MINIO_BUCKET_PROCESSED)


if __name__ == "__main__":
    main()
