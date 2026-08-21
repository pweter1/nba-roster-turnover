"""Extract stage (part 3): upload local raw data to the S3 data lake.

Mirrors data/raw/ into s3://<bucket>/raw/ with the same partitioned
layout, so Databricks/Spark can read e.g.:

    s3://<bucket>/raw/player_stats/season=2018/stats.jsonl

Idempotent: skips files already in S3 with the same size. Kept separate
from extraction on purpose — in Airflow these become distinct tasks
(extract >> upload), and a failed upload can be retried without
re-hitting the API.

Setup:  pip install boto3
        export NBA_S3_BUCKET=nba-roster-turnover-yourname
Run:    python s3_upload.py
"""

from dotenv import load_dotenv
load_dotenv()

import os
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

RAW_DIR = Path("data/raw")
S3_PREFIX = "raw"


def already_uploaded(s3, bucket: str, key: str, local_size: int) -> bool:
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
        return head["ContentLength"] == local_size
    except ClientError as e:
        if e.response["Error"]["Code"] == "404":
            return False
        raise


def upload_raw(bucket: str) -> None:
    s3 = boto3.client("s3")
    uploaded = skipped = 0
    for path in sorted(RAW_DIR.rglob("*")):
        if not path.is_file() or path.name.startswith("_"):
            continue  # skip checkpoints and other internal files
        key = f"{S3_PREFIX}/{path.relative_to(RAW_DIR).as_posix()}"
        size = path.stat().st_size
        if already_uploaded(s3, bucket, key, size):
            skipped += 1
            continue
        print(f"uploading s3://{bucket}/{key} ({size / 1e6:.1f} MB)")
        s3.upload_file(str(path), bucket, key)
        uploaded += 1
    print(f"Done: {uploaded} uploaded, {skipped} already up to date.")


if __name__ == "__main__":
    bucket = os.environ.get("NBA_S3_BUCKET")
    if not bucket:
        raise RuntimeError("Set the NBA_S3_BUCKET environment variable.")
    upload_raw(bucket)
