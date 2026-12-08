"""Verify C-MAPSS row counts and engine IDs through the Hive metastore."""

import argparse
from pathlib import Path
import sys

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "04_exploration"))
from validate_fd001 import DATASETS


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=str.upper, choices=DATASETS, default="FD001")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("validate-fd001-hive").enableHiveSupport().getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        for split, (expected_count, engines) in DATASETS[args.dataset].items():
            table = f"cmapss_raw.{args.dataset.lower()}_{split}"
            engine_counts = spark.table(table).groupBy("engine_id").count().collect()
            observed_count = sum(row["count"] for row in engine_counts)
            observed_engines = {row.engine_id for row in engine_counts}
            if observed_count != expected_count or observed_engines != set(range(1, engines + 1)):
                raise SystemExit(
                    f"{table}: expected {expected_count} rows and engine IDs 1-{engines}, "
                    f"got {observed_count} rows and {len(observed_engines)} distinct IDs"
                )
            print(f"{table}: {observed_count} rows, {len(observed_engines)} engines")
        print(f"{args.dataset} Hive tables validation passed.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
