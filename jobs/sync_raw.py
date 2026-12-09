"""Continuously copy closed collector files to Garage; unchanged keys are skipped."""
import hashlib
import os
import time
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_ENDPOINT", "http://s3:9000"),
        region_name=os.environ.get("S3_REGION", "stand"),
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        config=Config(s3={"addressing_style": "path"}),
    )


def sync(s3, root, bucket, prefix):
    for layer in ("history", "stream"):
        for file in (root / layer).rglob("*.jsonl.gz"):
            relative = file.relative_to(root).as_posix()
            key = "/".join([prefix.strip("/"), relative]).lstrip("/")
            try:
                s3.head_object(Bucket=bucket, Key=key)
            except ClientError as exc:
                if exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") != 404:
                    raise
                s3.upload_file(str(file), bucket, key)
                print(f"uploaded {key}", flush=True)
            # Marker is outside stream/history and does not count towards raw capacity.
            marker = root / "state" / "synced" / hashlib.sha256(relative.encode()).hexdigest()
            marker.parent.mkdir(parents=True, exist_ok=True)
            marker.touch()


def main():
    root = Path(os.environ.get("COLLECTOR_RAW_DIR", "/data/raw"))
    bucket = os.environ.get("COLLECTOR_LAKE_BUCKET", "lake")
    prefix = os.environ.get("COLLECTOR_LAKE_PREFIX", "")
    while True:
        try:
            if prefix:
                sync(client(), root, bucket, prefix)
        except Exception as exc:
            print(f"raw synchronization failed: {exc}", flush=True)
        time.sleep(int(os.environ.get("LAKE_SYNC_SECONDS", "60")))


if __name__ == "__main__":
    main()
