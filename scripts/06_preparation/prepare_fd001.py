"""Check C-MAPSS quality and optionally publish validated Parquet tables."""

import argparse
from collections import Counter
from pathlib import Path
import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, FloatType

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "04_exploration"))
from validate_fd001 import DATASETS

PREPARED_DATABASE = "cmapss_prepared"
PREPARED_ROOT = "hdfs://namenode:8020/data/prepared/cmapss"


def invalid_value_counts(frame):
    checks = []
    for field in frame.schema.fields:
        column = F.col(field.name)
        invalid = column.isNull()
        if isinstance(field.dataType, (DoubleType, FloatType)):
            invalid = invalid | F.isnan(column) | (F.abs(column) == float("inf"))
        checks.append(F.count(F.when(invalid, 1)).alias(field.name))
    counts = frame.agg(*checks).first().asDict()
    return {name: count for name, count in counts.items() if count}


def duplicate_keys(frame, *columns):
    return frame.groupBy(*columns).count().where(F.col("count") > 1).count()


def non_contiguous_engines(frame):
    cycles = frame.groupBy("engine_id").agg(
        F.min("cycle").alias("first_cycle"),
        F.max("cycle").alias("last_cycle"),
        F.count_distinct("cycle").alias("distinct_cycles"),
    )
    return cycles.where(
        F.col("first_cycle").isNull()
        | (F.col("first_cycle") != 1)
        | (F.col("last_cycle") != F.col("distinct_cycles"))
    ).count()


def diagnose(frames, dataset):
    profile = DATASETS[dataset]
    prefix = dataset.lower()
    anomalies = []
    for split, frame in frames.items():
        name = f"{prefix}_{split}"
        expected_rows, expected_engines = profile[split]
        row_count = frame.count()
        print(f"{name}: {row_count} rows")
        if row_count != expected_rows:
            anomalies.append(f"{name}: expected {expected_rows} rows, found {row_count}")

        engine_ids = {row.engine_id for row in frame.select("engine_id").distinct().collect()}
        if engine_ids != set(range(1, expected_engines + 1)):
            anomalies.append(f"{name}: expected engine IDs 1-{expected_engines}")

        for column, count in invalid_value_counts(frame).items():
            anomalies.append(f"{name}.{column}: {count} null or non-finite values")

    for split in ("train", "test"):
        name = f"{prefix}_{split}"
        frame = frames[split]
        duplicates = duplicate_keys(frame, "engine_id", "cycle")
        gaps = non_contiguous_engines(frame)
        print(f"{name}: {duplicates} duplicate keys, {gaps} engines with non-contiguous cycles")
        if duplicates or gaps:
            anomalies.append(f"{name}: invalid trajectory keys or cycle sequence")

    rul = frames["rul"]
    duplicate_rul = duplicate_keys(rul, "engine_id")
    negative_rul = rul.where(F.col("rul") < 0).count()
    test_ids = frames["test"].select("engine_id").distinct()
    rul_ids = rul.select("engine_id").distinct()
    without_rul = test_ids.subtract(rul_ids).count()
    without_test = rul_ids.subtract(test_ids).count()
    print(
        f"{prefix}_rul: {duplicate_rul} duplicate engine IDs, {negative_rul} negative values, "
        f"{without_rul} test engines without RUL, {without_test} RUL IDs without a test engine"
    )
    if duplicate_rul or negative_rul or without_rul or without_test:
        anomalies.append(f"{prefix}_rul: invalid values or engine mapping")

    for anomaly in anomalies:
        print(f"FAIL: {anomaly}")
    return not anomalies


def write_prepared(spark, frames, dataset):
    profile = DATASETS[dataset]
    prefix = dataset.lower()
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {PREPARED_DATABASE} LOCATION '{PREPARED_ROOT}'")
    for split, frame in frames.items():
        name = f"{prefix}_{split}"
        table = f"{PREPARED_DATABASE}.{name}"
        location = f"{PREPARED_ROOT}/{prefix}/{name}"
        columns = ", ".join(
            f"`{field.name}` {field.dataType.simpleString()}" for field in frame.schema.fields
        )
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({columns}) USING PARQUET LOCATION '{location}'")

        metadata = {
            row.col_name: row.data_type
            for row in spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
        }
        provider = metadata.get("Provider", "")
        actual_location = metadata.get("Location")
        if actual_location != location or provider.lower() != "parquet":
            raise ValueError(
                f"{table}: expected Parquet at {location}, found {provider!r} at {actual_location!r}"
            )
        if spark.table(table).schema.simpleString() != frame.schema.simpleString():
            raise ValueError(f"{table}: prepared and raw schemas differ")

    for split, frame in frames.items():
        name = f"{prefix}_{split}"
        table = f"{PREPARED_DATABASE}.{name}"
        frame.write.mode("overwrite").insertInto(table)
        prepared = spark.table(table)
        expected_count = profile[split][0]
        # Dataset sizes are checked before writing. Bound the readback even if a table has extra rows.
        expected_rows = Counter(map(tuple, frame.collect()))
        written_rows = Counter(map(tuple, prepared.take(expected_count + 1)))
        if written_rows != expected_rows:
            raise ValueError(f"{table}: prepared rows differ from the raw table")
        print(f"{table}: {expected_count} rows verified")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check-only", action="store_true", help="Run the read-only diagnostic (default)")
    mode.add_argument("--write-prepared", action="store_true", help="Write prepared tables after validation")
    parser.add_argument("--dataset", type=str.upper, choices=DATASETS, default="FD001")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("prepare-cmapss")
        .config("spark.sql.shuffle.partitions", "8")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        frames = {
            split: spark.table(f"cmapss_raw.{args.dataset.lower()}_{split}")
            for split in DATASETS[args.dataset]
        }
        if args.write_prepared:
            for frame in frames.values():
                frame.cache()
        if not diagnose(frames, args.dataset):
            return 1
        print(f"{args.dataset} quality diagnostic passed.")
        if args.write_prepared:
            try:
                write_prepared(spark, frames, args.dataset)
            except ValueError as error:
                print(f"FAIL: {error}", file=sys.stderr)
                return 1
            print(f"{args.dataset} prepared tables validation passed.")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
