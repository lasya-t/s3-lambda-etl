"""Test files and S3 event payloads in the shape AWS sends them."""
from __future__ import annotations

import csv
import io
import random
from urllib.parse import quote_plus


def activations_csv(n: int, bad_share: float = 0.03, extra_column: bool = False, seed: int = 0) -> bytes:
    rng = random.Random(seed)
    buf = io.StringIO()
    cols = ["activation_id", "msisdn", "iccid", "plan", "activated_at"] + (["store_code"] if extra_column else [])
    w = csv.DictWriter(buf, cols)
    w.writeheader()
    for i in range(n):
        row = {"activation_id": f"A{i:08d}", "msisdn": f"+1{rng.randint(2_000_000_000, 9_999_999_999)}",
               "iccid": "89" + "".join(rng.choice("0123456789") for _ in range(18)),
               "plan": rng.choice(["basic", "plus", "max", "prepaid"]), "activated_at": f"2025-03-{rng.randint(1, 28):02d}"}
        if rng.random() < bad_share:
            row[rng.choice(["msisdn", "iccid", "plan", "activated_at"])] = rng.choice(["", "12345", "unlimited"])
        if extra_column:
            row["store_code"] = f"S{rng.randint(1, 300)}"
        w.writerow(row)
    return buf.getvalue().encode()


def s3_event(bucket: str, key: str, etag: str = "abc") -> dict:
    """An S3 ObjectCreated notification. The key is URL-encoded as in the real payload: a space becomes +, a
    plus becomes %2B, slashes stay."""
    return {"Records": [{"eventSource": "aws:s3", "eventName": "ObjectCreated:Put",
                         "s3": {"bucket": {"name": bucket},
                                "object": {"key": quote_plus(key, safe="/"), "eTag": etag, "size": 0}}}]}
