from __future__ import annotations

import io
import logging
import os
import tempfile
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


def is_s3_path(path: str) -> bool:
    """Return True if path is an S3 URI (s3:// or s3a://)."""
    return str(path).startswith("s3://") or str(path).startswith("s3a://")


def parse_s3_path(path: str) -> tuple[str, str]:
    """
    Split 's3://bucket/key/path.parquet' → ('bucket', 'key/path.parquet').
    Works for s3:// and s3a://.
    """
    stripped = path.replace("s3a://", "").replace("s3://", "")
    parts = stripped.split("/", 1)
    bucket = parts[0]
    key = parts[1] if len(parts) > 1 else ""
    return bucket, key


def s3_storage_options() -> dict[str, Any]:
    """
    Return a storage_options dict compatible with Polars, pandas, and fsspec.
    Polars passes this directly to read_parquet / write_parquet / read_csv.

    If AWS_ENDPOINT_URL is set, routes to MinIO / LocalStack automatically.
    """
    opts: dict[str, Any] = {}

    key = os.environ.get("AWS_ACCESS_KEY_ID")
    secret = os.environ.get("AWS_SECRET_ACCESS_KEY")
    token = os.environ.get("AWS_SESSION_TOKEN")
    region = os.environ.get("AWS_DEFAULT_REGION", "ap-southeast-1")
    endpoint = os.environ.get("AWS_ENDPOINT_URL")  # MinIO / LocalStack

    if key:
        opts["aws_access_key_id"] = key
    if secret:
        opts["aws_secret_access_key"] = secret
    if token:
        opts["aws_session_token"] = token
    if region:
        opts["region_name"] = region
    if endpoint:
        opts["endpoint_url"] = endpoint
        opts["use_ssl"] = endpoint.startswith("https")

    return opts


def _boto3_client():
    """Return a configured boto3 S3 client."""
    try:
        import boto3
    except ImportError as e:
        raise ImportError(
            "boto3 is required for explicit S3 upload/download. "
            "Install with: pip install boto3"
        ) from e

    opts = s3_storage_options()
    kwargs: dict[str, Any] = {}
    if "aws_access_key_id" in opts:
        kwargs["aws_access_key_id"] = opts["aws_access_key_id"]
    if "aws_secret_access_key" in opts:
        kwargs["aws_secret_access_key"] = opts["aws_secret_access_key"]
    if "aws_session_token" in opts:
        kwargs["aws_session_token"] = opts["aws_session_token"]
    if "region_name" in opts:
        kwargs["region_name"] = opts["region_name"]
    if "endpoint_url" in opts:
        kwargs["endpoint_url"] = opts["endpoint_url"]

    import boto3
    return boto3.client("s3", **kwargs)


def upload_bytes(data: bytes, s3_path: str, content_type: str = "application/octet-stream") -> None:
    """Upload raw bytes to S3."""
    bucket, key = parse_s3_path(s3_path)
    client = _boto3_client()
    client.put_object(Bucket=bucket, Key=key, Body=data,
                      ContentType=content_type)
    logger.info(f"[S3] Uploaded {len(data):,} bytes → {s3_path}")


def download_bytes(s3_path: str) -> bytes:
    """Download an S3 object as raw bytes."""
    bucket, key = parse_s3_path(s3_path)
    client = _boto3_client()
    resp = client.get_object(Bucket=bucket, Key=key)
    data = resp["Body"].read()
    logger.info(f"[S3] Downloaded {len(data):,} bytes ← {s3_path}")
    return data


def download_to_tmp(s3_path: str, suffix: str = "") -> str:
    """
    Download an S3 object to a local temp file.
    Returns the local file path. Caller is responsible for cleanup.
    """
    data = download_bytes(s3_path)
    fd, tmp_path = tempfile.mkstemp(suffix=suffix)
    with os.fdopen(fd, "wb") as f:
        f.write(data)
    logger.debug(f"[S3] Saved to tmp: {tmp_path}")
    return tmp_path


def upload_from_tmp(local_path: str, s3_path: str) -> None:
    """Upload a local file to S3."""
    with open(local_path, "rb") as f:
        data = f.read()
    upload_bytes(data, s3_path)


def list_objects(s3_prefix: str) -> list[str]:
    """List all object keys under an S3 prefix. Returns full s3:// URIs."""
    bucket, prefix = parse_s3_path(s3_prefix)
    client = _boto3_client()
    paginator = client.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            keys.append(f"s3://{bucket}/{obj['Key']}")
    return keys


def object_exists(s3_path: str) -> bool:
    """Return True if an S3 object exists."""
    bucket, key = parse_s3_path(s3_path)
    client = _boto3_client()
    try:
        client.head_object(Bucket=bucket, Key=key)
        return True
    except Exception:
        return False
