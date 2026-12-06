#!/usr/bin/env python3
"""List segments written with sized posting shards (`KOSHA_POSTING_SHARD_LAYOUT=sized`).

A Kosha release older than the setting cannot read them, so this is the check before rolling
the server back past it: it must print `0 sized segments` for the bucket prefix the cluster uses.
It reads every `footer.json` under the prefix (one GET each) and reports the ones whose footer
carries `posting_blob_shards`. Segments that compaction replaced but garbage collection has not
deleted yet are listed too: they no longer matter to readers, but count until GC removes them.

With `--f16` it lists segments with an f16 vector column (`KOSHA_VECTOR_QUANTIZATION=f16`)
instead, which a release older than that setting cannot read either (it cannot parse their footer).

  sized_posting_segments.py --bucket B [--prefix kosha/] [--endpoint URL] [--profile P] [--f16]
"""

from __future__ import annotations

import argparse
import json
import sys


def sized_shards(footer: bytes) -> int | None:
    """The footer's sized posting shard count, or None for the fixed 256-shard layout."""
    shards = json.loads(footer).get("posting_blob_shards")
    return int(shards) if shards is not None else None


def f16_columns(footer: bytes) -> str | None:
    """Comma-separated names of the footer's f16 vector columns, or None when it has none."""
    cols = [c["name"] for c in json.loads(footer).get("vector_fields") or [] if c.get("quantization") == "f16"]
    return ",".join(cols) if cols else None


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--prefix", default="")
    ap.add_argument("--endpoint")
    ap.add_argument("--profile")
    ap.add_argument("--f16", action="store_true", help="list segments with f16 vector columns instead")
    a = ap.parse_args(argv)
    found, what = (f16_columns, "f16") if a.f16 else (sized_shards, "sized")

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
            detail = found(s3.get_object(Bucket=a.bucket, Key=obj["Key"])["Body"].read())
            if detail is not None:
                sized += 1
                print(f"{obj['Key'].rsplit('/', 1)[0]}\t{detail}")
    print(f"{sized} {what} segments of {footers} footers under s3://{a.bucket}/{a.prefix}", file=sys.stderr)
    return 1 if sized else 0


if __name__ == "__main__":
    sys.exit(main())
