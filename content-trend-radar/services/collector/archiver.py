"""
Archives raw event payloads to Cloudflare R2 (S3-compatible).
R2 free tier: 10 GB storage, 1M Class-A operations/month.
At ~500 items/day with ~2KB avg payload = ~365 MB/year. Well within free tier.

Path format: raw/{source}/{YYYY}/{MM}/{DD}/{source_id}.json
"""
from __future__ import annotations
import json
import os
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

from shared.logger import get_logger

log = get_logger("collector.archiver")


def get_r2_client():
    """Build boto3 S3 client pointed at Cloudflare R2 or custom endpoint."""
    endpoint = os.getenv("R2_ENDPOINT_URL")
    if not endpoint:
        account_id = os.environ["R2_ACCOUNT_ID"]
        endpoint = f"https://{account_id}.r2.cloudflarestorage.com"
        
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
    )


def ensure_bucket_exists(client, bucket_name):
    """Create bucket if it doesn't exist (useful for local MinIO)."""
    try:
        client.head_bucket(Bucket=bucket_name)
    except ClientError as e:
        error_code = e.response.get('Error', {}).get('Code')
        if error_code in ('404', 'NoSuchBucket'):
            try:
                client.create_bucket(Bucket=bucket_name)
                log.info(f"S3 bucket '{bucket_name}' created automatically.")
            except Exception as create_err:
                log.error(f"Failed to auto-create S3 bucket '{bucket_name}': {create_err}")
        else:
            log.error(f"Failed S3 head_bucket check for '{bucket_name}': {e}")

_r2 = None  # module-level singleton

def get_client():
    global _r2
    if _r2 is None:
        _r2 = get_r2_client()
        bucket = os.environ.get("R2_BUCKET_NAME", "trend-radar-raw")
        ensure_bucket_exists(_r2, bucket)
    return _r2


def archive_event(source: str, source_id: str, payload: dict) -> str | None:
    """
    Upload raw payload to R2. Returns the R2 path, or None on failure.
    Never raises — archiving failure must not stop the pipeline.
    """
    if os.getenv("SKIP_ARCHIVER") == "1":
        return None
    bucket = os.environ["R2_BUCKET_NAME"]
    now = datetime.now(timezone.utc)
    safe_id = source_id.replace("/", "_").replace(":", "_")[:80]
    path = f"raw/{source}/{now.year}/{now.month:02d}/{now.day:02d}/{safe_id}.json"

    try:
        get_client().put_object(
            Bucket=bucket,
            Key=path,
            Body=json.dumps(payload, default=str).encode("utf-8"),
            ContentType="application/json",
        )
        return path
    except ClientError as e:
        log.error(f"R2 upload failed for {source}/{source_id}: {e}")
        return None
    except Exception as e:
        log.error(f"R2 unexpected error for {source}/{source_id}: {e}")
        return None
