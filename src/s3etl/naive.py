"""The first version, kept to show what goes wrong: raw key, timestamped output, a cleaned CSV written back next
to the input with no prefix guard, and the whole file read into memory at once."""
from __future__ import annotations

import csv
import io
import time

from s3etl.handler import REQUIRED, _s3, validate


def handler(event, context=None, output_bucket: str | None = None):
    s3 = _s3()
    out = []
    for rec in event["Records"]:
        bucket, key = rec["s3"]["bucket"]["name"], rec["s3"]["object"]["key"]
        text = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode()
        rows = [r for r in csv.DictReader(io.StringIO(text)) if validate(r) is None]
        buf = io.StringIO()
        w = csv.DictWriter(buf, REQUIRED, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
        dest = output_bucket or bucket
        s3.put_object(Bucket=dest, Key=f"incoming/cleaned-{time.time_ns()}.csv", Body=buf.getvalue().encode())
        out.append({"key": key, "good": len(rows)})
    return {"results": out}
