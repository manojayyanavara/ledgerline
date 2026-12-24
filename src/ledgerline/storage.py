"""Files in S3-compatible storage (MinIO locally). Postgres stores only their URIs."""

from uuid import UUID

import boto3
from botocore.config import Config


class ObjectStore:
    def __init__(self, endpoint_url: str, access_key: str, secret_key: str, bucket: str):
        self._bucket = bucket
        self._s3 = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name="us-east-1",
            config=Config(
                s3={"addressing_style": "path"},  # MinIO has no per-bucket hostnames
                connect_timeout=5,
                read_timeout=30,
                retries={"mode": "standard", "total_max_attempts": 3},
            ),
        )

    def create_bucket(self) -> None:
        """Create the bucket if it does not exist yet."""
        try:
            self._s3.create_bucket(Bucket=self._bucket)
        except self._s3.exceptions.BucketAlreadyOwnedByYou:
            pass

    def save_raw_output(self, attempt_id: UUID, content: bytes) -> str:
        """Store a job's results and return their URI.

        The name depends only on the attempt, so saving again after a crash
        replaces the file instead of leaving a second copy.
        """
        return self.put(f"raw/{attempt_id}.json", content, "application/json")

    def put(self, key: str, content: bytes, content_type: str) -> str:
        self._s3.put_object(Bucket=self._bucket, Key=key, Body=content, ContentType=content_type)
        return f"s3://{self._bucket}/{key}"

    def find(self, key: str) -> bytes | None:
        """The file's content, or None if there is no such file."""
        try:
            return self.get(f"s3://{self._bucket}/{key}")
        except self._s3.exceptions.NoSuchKey:
            return None

    def get(self, uri: str) -> bytes:
        bucket, _, key = uri.removeprefix("s3://").partition("/")
        return self._s3.get_object(Bucket=bucket, Key=key)["Body"].read()
