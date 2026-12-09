"""ЛР3: retention для локального каталога или S3-совместимого lake.

Примеры:
  python jobs/retention.py --root data/lake/clean/events --days 2 --dry-run
  python jobs/retention.py --bucket lake --prefix clean/events --days 30 --dry-run
"""
from __future__ import annotations

import argparse
import datetime as dt
import pathlib
import re
from typing import Iterable


def local_objects(root: pathlib.Path) -> Iterable[pathlib.Path]:
    return (p for p in root.rglob("*") if p.is_file())


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=pathlib.Path)
    parser.add_argument("--bucket")
    parser.add_argument("--prefix", default="")
    parser.add_argument("--days", type=int, required=True)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    cutoff = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=args.days)
    candidates = []

    if args.root:
        candidates = [(p, dt.datetime.fromtimestamp(p.stat().st_mtime, dt.timezone.utc))
                      for p in local_objects(args.root)]
    elif args.bucket:
        import boto3
        s3 = boto3.client("s3")
        page = s3.get_paginator("list_objects_v2")
        candidates = [(o["Key"], o["LastModified"]) for part in page.paginate(Bucket=args.bucket, Prefix=args.prefix)
                      for o in part.get("Contents", [])]
    else:
        parser.error("укажите --root или --bucket")

    def partition_date(item):
        match = re.search(r"(?:^|/)(?:dt|event_date)=(\d{4}-\d{2}-\d{2})(?:/|$)", str(item))
        return dt.date.fromisoformat(match.group(1)) if match else None

    # Keep the whole partition until its UTC day is older than the retention period.
    expired = [(item, stamp) for item, stamp in candidates
               if (day := partition_date(item)) is not None and day < cutoff.date()]
    for item, stamp in expired:
        print(f"{'WOULD DELETE' if args.dry_run else 'DELETE'}\t{stamp.isoformat()}\t{item}")
        if not args.dry_run:
            if args.root:
                pathlib.Path(item).unlink()
            else:
                s3.delete_object(Bucket=args.bucket, Key=item)
    print(f"examined={len(candidates)} expired={len(expired)} cutoff={cutoff.isoformat()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
