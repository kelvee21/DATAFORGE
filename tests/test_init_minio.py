import pytest

pytest.importorskip("boto3")
pytest.importorskip("botocore")

from botocore.exceptions import ClientError

from scripts.init_minio import ensure_bucket


class FakeS3:
    """Minimal stand-in: head_bucket raises 404 until create_bucket runs."""

    def __init__(self, existing=()):
        self.buckets = set(existing)
        self.created = []

    def head_bucket(self, Bucket):
        if Bucket not in self.buckets:
            raise ClientError({"Error": {"Code": "404"}}, "HeadBucket")
        return {}

    def create_bucket(self, Bucket):
        self.buckets.add(Bucket)
        self.created.append(Bucket)
        return {}


def test_ensure_bucket_creates_missing_bucket():
    client = FakeS3()
    ensure_bucket(client, "raw")
    assert client.created == ["raw"]


def test_ensure_bucket_leaves_existing_bucket_alone():
    client = FakeS3(existing={"raw"})
    ensure_bucket(client, "raw")
    assert client.created == []
