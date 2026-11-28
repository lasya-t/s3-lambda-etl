import os

import boto3
import pytest
from moto import mock_aws

from s3etl import experiments as ex
from s3etl import fixtures, handler

os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")


@pytest.fixture
def s3():
    with mock_aws():
        c = boto3.client("s3", region_name="us-east-1")
        c.create_bucket(Bucket="raw")
        c.create_bucket(Bucket="curated")
        yield c


def test_validate():
    ok = {"activation_id": "A1", "msisdn": "+12025550123", "iccid": "89" + "0" * 18, "plan": "basic",
          "activated_at": "2025-03-01"}
    assert handler.validate(ok) is None
    assert handler.validate({**ok, "plan": "unlimited"}) == "unknown plan"
    assert handler.validate({**ok, "msisdn": "12345"}) == "bad msisdn"
    assert handler.validate({**ok, "iccid": ""}) == "missing field"


def test_event_key_is_decoded(s3):
    key = "incoming/a file+b.csv"
    s3.put_object(Bucket="raw", Key=key, Body=fixtures.activations_csv(50))
    ev = fixtures.s3_event("raw", key)
    assert ev["Records"][0]["s3"]["object"]["key"] == "incoming/a+file%2Bb.csv"
    assert handler.handler(ev)["results"][0]["good"] > 0


def test_rows_split_into_curated_and_quarantine(s3):
    s3.put_object(Bucket="raw", Key="incoming/x.csv", Body=fixtures.activations_csv(1000, bad_share=0.1))
    r = handler.handler(fixtures.s3_event("raw", "incoming/x.csv", "e1"))["results"][0]
    assert r["good"] + r["quarantined"] == 1000 and r["quarantined"] > 50
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket="curated")["Contents"]]
    assert any(k.startswith("activations/") for k in keys) and any(k.startswith("quarantine/") for k in keys)


def test_output_outside_incoming_is_skipped(s3):
    r = handler.handler(fixtures.s3_event("raw", "curated/whatever.csv"))
    assert r["results"][0]["skipped"]


def test_experiments_show_the_fixes():
    d = ex.duplicate_delivery().set_index("handler")
    assert d.loc["fixed", "rows_a_reader_sees"] == d.loc["fixed", "good_rows_in_file"]
    assert d.loc["naive", "rows_a_reader_sees"] == 2 * d.loc["naive", "good_rows_in_file"]
    rec = ex.recursion(limit=5).set_index("handler")
    assert rec.loc["fixed", "invocations"] == 1 and rec.loc["naive", "invocations"] == "5+ (stopped)"
