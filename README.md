# s3-lambda-etl

An S3-triggered Lambda that turns uploaded CSV files of SIM activations into Parquet. It's written to survive
the things S3 events really do, each shown against a naive first version. Everything runs on
[moto](https://github.com/getmoto/moto)'s in-memory S3, so no AWS account is needed. `template.yaml` shows
how it would be deployed with AWS SAM.

## The handler

A CSV lands in `raw/incoming/`. The handler:

1. URL-decodes the key from the event.
2. Ignores anything outside `incoming/`.
3. Streams the file and validates each row (phone number, ICCID, plan, required fields).
4. Writes good rows as Parquet to the **separate** curated bucket, in 50,000-row parts.
5. Writes bad rows with their reason to `quarantine/`.
6. Names every output after the source key and its ETag, so a repeated event overwrites rather than adds.

## Results

`python -m s3etl` (with `PYTHONPATH=src`).

| problem | naive version | fixed version |
|---|---|---|
| key `incoming/march 2025/activations+returns.csv` | **`NoSuchKey`**: the event says `march+2025/activations%2Breturns.csv` | processed |
| the same event delivered twice | 2 output files, **9,744 rows for 4,872** | 1 file, 4,872 rows |
| output written back under the watched prefix | **20+ invocations** and 20 new files, stopped by the test's limit | 1 invocation |
| a 300,000-row (17.6 MB) file | 267 MB peak in Python | 61 MB peak |
| bad rows | silently dropped | 107 quarantined with reasons: missing field 47, bad msisdn 21, unknown plan 20, bad iccid 19 |
| an unexpected `store_code` column | ignored silently | ignored, and reported in the result |

- **Keys in S3 events are URL-encoded.** A space arrives as `+` and a real plus as `%2B`. Pass the raw key to
  `GetObject` and any file with a space in its name fails. `unquote_plus` fixes it, and slashes stay as they are.
- **S3 notifications are delivered at least once.** A timestamped output name turns every duplicate event into
  double-counted rows downstream. Deriving the name from key and ETag makes the second run overwrite the first.
- **Writing into the trigger's prefix makes a loop.** The naive version writes its cleaned CSV next to the
  input, which fires the function again, which writes another file… In AWS that can run until someone notices the
  bill. The fix is belt and braces: output goes to
  a different bucket, the trigger filters on `incoming/` and `.csv`, and the handler itself skips other prefixes.
- **Reading the whole file at once costs memory.** The naive version holds the text, every row as a dict, and
  the output at the same time: 15× the file size. Streaming in chunks keeps it to the size of one chunk, which
  is what decides the Lambda memory setting (and so the cost).

## Layout

```
src/s3etl/handler.py       the Lambda handler
src/s3etl/naive.py         the first version, for comparison
src/s3etl/fixtures.py      test CSVs and S3 event payloads in AWS's format
src/s3etl/experiments.py   the comparisons above, on moto
template.yaml              AWS SAM deployment (two buckets, prefix/suffix filter)
tests/                     pytest
```

## Run

```
pip install -r requirements.txt
PYTHONPATH=src python -m s3etl
pytest -q
```

## Limits

Tested on moto, not real AWS, so Lambda limits (timeouts, /tmp size, concurrency, retries on failure) aren't
exercised. Peak memory is measured with `tracemalloc` on the Python side only.
