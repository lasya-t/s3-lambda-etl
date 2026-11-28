"""python -m s3etl   (runs against moto's in-memory S3; no AWS account needed)"""
import pandas as pd

from s3etl import experiments as ex

pd.set_option("display.width", 220)
pd.set_option("display.max_colwidth", 80)


def main() -> None:
    print("== a key with a space and a plus sign\n" + ex.encoded_keys().to_string(index=False))
    print("\n== the same event delivered twice\n" + ex.duplicate_delivery().to_string(index=False))
    print("\n== output written back under the watched prefix\n" + ex.recursion().to_string(index=False))
    print("\n== peak memory on a 300,000-row file\n" + ex.memory().to_string(index=False))
    print("\n== bad rows and an unexpected column\n", ex.bad_rows_and_new_columns())


if __name__ == "__main__":
    main()
