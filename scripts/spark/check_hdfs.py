"""Check that local PySpark can read the expected test record from HDFS."""

import argparse

from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("uri", help="HDFS URI of the test file")
    parser.add_argument("expected", help="Expected contents of the single test row")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("maintenance-hdfs-smoke").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        rows = [row.value for row in spark.read.text(args.uri).take(2)]
        if rows != [args.expected]:
            raise SystemExit(f"Expected one row containing {args.expected!r}, got {rows!r}")
        print(f"Spark read from HDFS: {rows[0]}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
