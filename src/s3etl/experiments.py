"""Each S3-event problem run against the naive and the fixed handler, on moto's in-memory S3."""
from __future__ import annotations

import csv
import io
import os
import tracemalloc

import boto3
import pandas as pd
import pyarrow.parquet as pq
from moto import mock_aws

from s3etl import fixtures, handler, naive

os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")
os.environ.setdefault("AWS_REGION", "us-east-1")


def _buckets():
    s3 = boto3.client("s3", region_name="us-east-1")
    for b in ("raw", "curated"):
        s3.create_bucket(Bucket=b)
    return s3


def _put(s3, key, body):
    s3.put_object(Bucket="raw", Key=key, Body=body)
    return s3.head_object(Bucket="raw", Key=key)["ETag"]


def _rows_under(s3, bucket, prefix) -> int:
    n = 0
    for o in s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", []):
        data = s3.get_object(Bucket=bucket, Key=o["Key"])["Body"].read()
        n += pq.read_table(io.BytesIO(data)).num_rows if o["Key"].endswith(".parquet") else data.count(b"\n") - 1
    return n


def encoded_keys() -> pd.DataFrame:
    rows = []
    for name, fn in (("naive", naive.handler), ("fixed", handler.handler)):
        with mock_aws():
            s3 = _buckets()
            key = "incoming/march 2025/activations+returns.csv"
            etag = _put(s3, key, fixtures.activations_csv(1000))
            try:
                fn(fixtures.s3_event("raw", key, etag))
                outcome = "processed"
            except Exception as e:  # noqa: BLE001
                outcome = f"{type(e).__name__}: {str(e)[:60]}"
            rows.append({"handler": name, "key": key, "outcome": outcome})
    return pd.DataFrame(rows)


def duplicate_delivery() -> pd.DataFrame:
    """S3 notifications are delivered at least once; the same event arrives twice."""
    rows = []
    for name in ("naive", "fixed"):
        with mock_aws():
            s3 = _buckets()
            key = "incoming/activations.csv"
            body = fixtures.activations_csv(5000)
            etag = _put(s3, key, body)
            ev = fixtures.s3_event("raw", key, etag)
            for _ in range(2):
                if name == "naive":
                    naive.handler(ev, output_bucket="curated")
                else:
                    handler.handler(ev)
            prefix = "incoming/" if name == "naive" else "activations/"
            files = len(s3.list_objects_v2(Bucket="curated", Prefix=prefix).get("Contents", []))
            good = sum(handler.validate(r) is None for r in csv.DictReader(io.StringIO(body.decode())))
            rows.append({"handler": name, "good_rows_in_file": good, "output_files": files,
                         "rows_a_reader_sees": _rows_under(s3, "curated", prefix)})
    return pd.DataFrame(rows)


def recursion(limit: int = 20) -> pd.DataFrame:
    """Writing output back under the watched prefix fires the trigger again. Here each put to raw/incoming/
    is turned into a new event, as the bucket notification would, until a safety limit."""
    rows = []
    for name in ("naive", "fixed"):
        with mock_aws():
            s3 = _buckets()
            etag = _put(s3, "incoming/activations.csv", fixtures.activations_csv(200))
            queue, calls, seen = [fixtures.s3_event("raw", "incoming/activations.csv", etag)], 0, {"incoming/activations.csv"}
            while queue and calls < limit:
                ev = queue.pop()
                calls += 1
                (naive.handler if name == "naive" else handler.handler)(ev)
                for o in s3.list_objects_v2(Bucket="raw", Prefix="incoming/").get("Contents", []):
                    if o["Key"] not in seen:
                        seen.add(o["Key"])
                        queue.append(fixtures.s3_event("raw", o["Key"], o["ETag"]))
            rows.append({"handler": name, "invocations": calls if calls < limit else f"{limit}+ (stopped)",
                         "objects_created_in_raw": len(seen) - 1})
    return pd.DataFrame(rows)


def memory(n: int = 300_000) -> pd.DataFrame:
    body = fixtures.activations_csv(n)
    rows = []
    for name in ("naive", "fixed"):
        with mock_aws():
            s3 = _buckets()
            etag = _put(s3, "incoming/big.csv", body)
            ev = fixtures.s3_event("raw", "incoming/big.csv", etag)
            tracemalloc.start()
            if name == "naive":
                naive.handler(ev, output_bucket="curated")
            else:
                handler.handler(ev)
            peak = tracemalloc.get_traced_memory()[1]
            tracemalloc.stop()
            rows.append({"handler": name, "csv_mb": round(len(body) / 2**20, 1), "peak_python_mb": round(peak / 2**20, 1)})
    return pd.DataFrame(rows)


def bad_rows_and_new_columns() -> dict:
    with mock_aws():
        s3 = _buckets()
        etag = _put(s3, "incoming/with_store.csv", fixtures.activations_csv(5000, extra_column=True))
        res = handler.handler(fixtures.s3_event("raw", "incoming/with_store.csv", etag))["results"][0]
        q = s3.list_objects_v2(Bucket="curated", Prefix="quarantine/")["Contents"][0]["Key"]
        reasons = pd.read_json(io.BytesIO(s3.get_object(Bucket="curated", Key=q)["Body"].read()), lines=True)
        return {**res, "quarantine_reasons": reasons.reason.value_counts().to_dict()}
