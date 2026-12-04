#!/usr/bin/env python3
"""List segments written with sized posting shards (`KOSHA_POSTING_SHARD_LAYOUT=sized`).

A Kosha release older than the setting cannot read them, so this is the check before rolling
the server back past it: it must print `0 sized segments` for the bucket prefix the cluster uses.
It reads every `footer.json` under the prefix (one GET each) and reports the ones whose footer
carries `posting_blob_shards`. Segments that compaction replaced but garbage collection has not
deleted yet are listed too: they no longer matter to readers, but count until GC removes them.

  sized_posting_segments.py --bucket B [--prefix kosha/] [--endpoint URL] [--profile P]
"""

from __future__ import annotations

import argparse
import json
import sys


def sized_shards(footer: bytes) -> int | None:
    """The footer's sized posting shard count, or None for the fixed 256-shard layout."""
    shards = json.loads(footer).get("posting_blob_shards")
    return int(shards) if shards is not None else None


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--prefix", default="")
    ap.add_argument("--endpoint")
    ap.add_argument("--profile")
    a = ap.parse_args(argv)

    import boto3
    from botocore.config import Config

    s3 = boto3.Session(profile_name=a.profile).client(
        "s3", endpoint_url=a.endpoint,
        config=Config(s3={"addressing_style": "path"}) if a.endpoint else None,
    )
    footers = sized = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=a.bucket, Prefix=a.prefix):
        for obj in page.get("Contents", []):
            if not obj["Key"].endswith("/footer.json"):
                continue
            footers += 1
            shards = sized_shards(s3.get_object(Bucket=a.bucket, Key=obj["Key"])["Body"].read())
            if shards is not None:
                sized += 1
                print(f"{obj['Key'].rsplit('/', 1)[0]}\t{shards}")
    print(f"{sized} sized segments of {footers} footers under s3://{a.bucket}/{a.prefix}", file=sys.stderr)
    return 1 if sized else 0


if __name__ == "__main__":
    sys.exit(main())
