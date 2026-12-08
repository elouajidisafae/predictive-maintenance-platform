"""Check FD001 quality and optionally publish validated Parquet tables."""

import argparse
from collections import Counter
from pathlib import Path
import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, FloatType

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "05_ingestion"))
from check_fd001_tables import EXPECTED_ROWS

PREPARED_DATABASE = "cmapss_prepared"
PREPARED_ROOT = "hdfs://namenode:8020/data/prepared/cmapss/fd001"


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


def diagnose(frames):
    anomalies = []
    for name, frame in frames.items():
        row_count = frame.count()
        print(f"{name}: {row_count} rows")
        if row_count != EXPECTED_ROWS[name]:
            anomalies.append(f"{name}: expected {EXPECTED_ROWS[name]} rows, found {row_count}")

        for column, count in invalid_value_counts(frame).items():
            anomalies.append(f"{name}.{column}: {count} null or non-finite values")

    for name in ("fd001_train", "fd001_test"):
        frame = frames[name]
        duplicates = duplicate_keys(frame, "engine_id", "cycle")
        gaps = non_contiguous_engines(frame)
        print(f"{name}: {duplicates} duplicate keys, {gaps} engines with non-contiguous cycles")
        if duplicates or gaps:
            anomalies.append(f"{name}: invalid trajectory keys or cycle sequence")

    rul = frames["fd001_rul"]
    duplicate_rul = duplicate_keys(rul, "engine_id")
    negative_rul = rul.where(F.col("rul") < 0).count()
    test_ids = frames["fd001_test"].select("engine_id").distinct()
    rul_ids = rul.select("engine_id").distinct()
    without_rul = test_ids.subtract(rul_ids).count()
    without_test = rul_ids.subtract(test_ids).count()
    print(
        f"fd001_rul: {duplicate_rul} duplicate engine IDs, {negative_rul} negative values, "
        f"{without_rul} test engines without RUL, {without_test} RUL IDs without a test engine"
    )
    if duplicate_rul or negative_rul or without_rul or without_test:
        anomalies.append("fd001_rul: invalid values or engine mapping")

    for anomaly in anomalies:
        print(f"FAIL: {anomaly}")
    return not anomalies


def write_prepared(spark, frames):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {PREPARED_DATABASE} LOCATION '{PREPARED_ROOT}'")
    for name, frame in frames.items():
        table = f"{PREPARED_DATABASE}.{name}"
        location = f"{PREPARED_ROOT}/{name}"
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

    for name, frame in frames.items():
        table = f"{PREPARED_DATABASE}.{name}"
        frame.write.mode("overwrite").insertInto(table)
        prepared = spark.table(table)
        expected_count = EXPECTED_ROWS[name]
        # FD001 sizes are checked before writing. Bound the readback even if a table has extra rows.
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
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("prepare-fd001")
        .config("spark.sql.shuffle.partitions", "8")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        frames = {name: spark.table(f"cmapss_raw.{name}") for name in EXPECTED_ROWS}
        if args.write_prepared:
            for frame in frames.values():
                frame.cache()
        if not diagnose(frames):
            return 1
        print("FD001 quality diagnostic passed.")
        if args.write_prepared:
            try:
                write_prepared(spark, frames)
            except ValueError as error:
                print(f"FAIL: {error}", file=sys.stderr)
                return 1
            print("FD001 prepared tables validation passed.")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
