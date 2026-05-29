"""
Thin boto3 wrapper for MinIO operations.
All path-handling lives here; the rest of the codebase never touches boto3 directly.
"""
import hashlib
import io
from pathlib import Path
from typing import Optional
import boto3
from botocore.client import Config
from botocore.exceptions import ClientError
from src.utils.config import get_settings
from src.utils.logger import get_logger

logger = get_logger(__name__)


def _get_client():
    settings = get_settings()
    return boto3.client(
        "s3",
        endpoint_url=settings.aws_endpoint_url,
        aws_access_key_id=settings.aws_access_key_id,
        aws_secret_access_key=settings.aws_secret_access_key,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def upload_file(local_path: str, bucket: str, key: str, metadata: dict[str, str] | None = None,) -> bool:
    """Upload a local file to MinIO. Returns True on success."""
    client = _get_client()
    try:
        extra_args = {}
        if metadata:
            extra_args["Metadata"] = metadata
            
        client.upload_file(local_path, bucket, key, ExtraArgs=extra_args,)
        logger.info("file_uploaded", bucket=bucket, key=key, metadata=metadata,)
        return True
    except ClientError as e:
        logger.error("upload_failed", bucket=bucket, key=key, metadata=metadata, error=str(e))
        return False


def download_file(bucket: str, key: str, local_path: str) -> bool:
    """Download a file from MinIO to a local path. Returns True on success."""
    client = _get_client()
    try:
        Path(local_path).parent.mkdir(parents=True, exist_ok=True)
        client.download_file(bucket, key, local_path)
        return True
    except ClientError as e:
        logger.error("download_failed", bucket=bucket, key=key, error=str(e))
        return False


def object_exists(bucket: str, key: str) -> bool:
    """Check whether an object exists in MinIO without downloading it."""
    client = _get_client()
    try:
        client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError:
        return False


def list_objects(bucket: str, prefix: str = "") -> list[str]:
    """Return a list of all object keys under a prefix."""
    client = _get_client()
    paginator = client.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])
    return keys


def sha256_of_file(local_path: str) -> str:
    """Compute SHA-256 hex digest of a local file."""
    h = hashlib.sha256()
    with open(local_path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def ensure_bucket(bucket: str) -> None:
    """Create bucket if it does not already exist."""
    client = _get_client()
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError:
        client.create_bucket(Bucket=bucket)
        logger.info("bucket_created", bucket=bucket)

# Need improvement
def get_object_metadata(bucket: str, key: str) -> dict:
    """
    Return object metadata from MinIO/S3 using HEAD request only.
    """
    client = _get_client()
    try:
        response = client.head_object(
            Bucket=bucket,
            Key=key,
        )
        return response.get("Metadata", {})
    except ClientError:
        return {}