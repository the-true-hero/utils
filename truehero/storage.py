"""S3-compatible image storage with an instance-owned connection pool."""

from __future__ import annotations

import re
import threading
from typing import Any, Optional

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from truehero.settings import StorageSettings


class S3Client:
    ID = re.compile(r"^[0-9a-f]{64}$")

    def __init__(self, settings: Optional[StorageSettings] = None) -> None:
        # Resolve environment settings on first use, keeping imports free of I/O.
        self._settings = settings
        self._client: Any = None
        self._lock = threading.Lock()
        self._closed = False

    def _connection(self) -> tuple[Any, str]:
        with self._lock:
            if self._closed:
                raise RuntimeError("S3 store is closed")
            if self._settings is None:
                self._settings = StorageSettings.from_env()
            if self._client is None:
                self._client = boto3.client(
                    "s3",
                    endpoint_url=self._settings.endpoint,
                    region_name=self._settings.region,
                    config=Config(
                        s3={"addressing_style": "path"},
                        retries={"max_attempts": 3},
                        max_pool_connections=128,
                    ),
                )
            return self._client, self._settings.bucket

    def connect(self) -> None:
        """Initialize the SDK client once; operations share its connection pool."""
        self._connection()

    def close(self) -> None:
        """Release the pool after callers have finished their operations."""
        with self._lock:
            self._closed = True
            client, self._client = self._client, None
        if client is not None:
            client.close()

    @staticmethod
    def key(image_id: str) -> str:
        if not S3Client.ID.fullmatch(image_id):
            raise ValueError("invalid image id")
        return "originals/" + image_id

    def put(self, object_key: str, data: bytes, content_type: str) -> None:
        client, bucket = self._connection()
        client.put_object(
            Bucket=bucket, Key=object_key, Body=data, ContentType=content_type
        )

    def get(self, object_key: str) -> dict[str, Any]:
        client, bucket = self._connection()
        return client.get_object(Bucket=bucket, Key=object_key)

    def exists(self, object_key: str) -> bool:
        client, bucket = self._connection()
        try:
            client.head_object(Bucket=bucket, Key=object_key)
            return True
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
                return False
            raise

    def delete(self, object_key: str) -> None:
        client, bucket = self._connection()
        client.delete_object(Bucket=bucket, Key=object_key)

    def delete_many(self, image_ids: list[str]) -> int:
        keys = [self.key(image_id) for image_id in image_ids]
        if not keys:
            return 0
        client, bucket = self._connection()
        deleted = 0
        for start in range(0, len(keys), 1000):
            objects = [{"Key": key} for key in keys[start : start + 1000]]
            response = client.delete_objects(
                Bucket=bucket, Delete={"Objects": objects, "Quiet": True}
            )
            errors = response.get("Errors", [])
            if errors:
                raise RuntimeError("S3 batch delete failed: " + repr(errors[:3]))
            deleted += len(objects)
        return deleted
