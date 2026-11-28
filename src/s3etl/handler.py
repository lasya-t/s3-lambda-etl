"""Lambda handler: a CSV of SIM activations lands in the raw bucket, the cleaned rows go to the curated bucket
as Parquet, and rows that fail validation go to a quarantine prefix with the reason.

Written to survive the things S3 events actually do: keys arrive URL-encoded, the same event can be delivered
twice, and output written back into a watched prefix triggers the function again.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import re
from urllib.parse import unquote_plus

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

CURATED = os.getenv("CURATED_BUCKET", "curated")
RAW_PREFIX = "incoming/"
REQUIRED = ["activation_id", "msisdn", "iccid", "plan", "activated_at"]
PLANS = {"basic", "plus", "max", "prepaid"}
CHUNK_ROWS = 50_000


def _s3():
    return boto3.client("s3", region_name=os.getenv("AWS_REGION", "us-east-1"))


def validate(row: dict) -> str | None:
    if any(not row.get(c) for c in REQUIRED):
        return "missing field"
    if not re.fullmatch(r"\+?1?\d{10}", row["msisdn"]):
        return "bad msisdn"
    if not re.fullmatch(r"89\d{17,18}", row["iccid"]):
        return "bad iccid"
    if row["plan"] not in PLANS:
        return "unknown plan"
    return None


def process_object(s3, bucket: str, key: str, etag: str) -> dict:
    """Stream the CSV in chunks so a large file doesn't need to fit in memory."""
    body = s3.get_object(Bucket=bucket, Key=key)["Body"]
    reader = csv.DictReader(io.TextIOWrapper(body, encoding="utf-8"))
    extra_cols = sorted(set(reader.fieldnames or []) - set(REQUIRED))
    # output keys depend on the source key and its ETag only: a repeated event overwrites, never adds
    stem = hashlib.sha1(f"{key}:{etag}".encode()).hexdigest()[:16]
    good, bad, part, n_good, n_bad = [], [], 0, 0, 0

    def flush():
        nonlocal good, part
        if good:
            buf = io.BytesIO()
            pq.write_table(pa.Table.from_pylist(good), buf)
            s3.put_object(Bucket=CURATED, Key=f"activations/{stem}-part{part:04d}.parquet", Body=buf.getvalue())
            part += 1
            good = []

    for row in reader:
        reason = validate(row)
        if reason:
            bad.append({**row, "reason": reason})
            n_bad += 1
        else:
            good.append({c: row[c] for c in REQUIRED})
            n_good += 1
            if len(good) >= CHUNK_ROWS:
                flush()
    flush()
    if bad:
        s3.put_object(Bucket=CURATED, Key=f"quarantine/{stem}.jsonl",
                      Body="\n".join(json.dumps(b) for b in bad).encode())
    return {"key": key, "good": n_good, "quarantined": n_bad, "parts": part, "ignored_columns": extra_cols}


def handler(event, context=None):
    s3 = _s3()
    out = []
    for rec in event["Records"]:
        bucket = rec["s3"]["bucket"]["name"]
        key = unquote_plus(rec["s3"]["object"]["key"])  # keys in S3 events are URL-encoded
        if not key.startswith(RAW_PREFIX):
            out.append({"key": key, "skipped": "outside incoming/"})  # never process our own output
            continue
        out.append(process_object(s3, bucket, key, rec["s3"]["object"].get("eTag", "")))
    return {"results": out}
