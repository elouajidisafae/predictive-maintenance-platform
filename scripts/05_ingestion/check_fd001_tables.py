"""Verify FD001 row counts and engine IDs through the Hive metastore."""

from pyspark.sql import SparkSession

EXPECTED_ROWS = {
    "fd001_train": 20_631,
    "fd001_test": 13_096,
    "fd001_rul": 100,
}
EXPECTED_ENGINES = set(range(1, 101))


def main():
    spark = SparkSession.builder.appName("validate-fd001-hive").enableHiveSupport().getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        for name, expected_count in EXPECTED_ROWS.items():
            table = f"cmapss_raw.{name}"
            engine_counts = spark.table(table).groupBy("engine_id").count().collect()
            observed_count = sum(row["count"] for row in engine_counts)
            observed_engines = {row.engine_id for row in engine_counts}
            if observed_count != expected_count or observed_engines != EXPECTED_ENGINES:
                raise SystemExit(
                    f"{table}: expected {expected_count} rows and engine IDs 1-100, "
                    f"got {observed_count} rows and {len(observed_engines)} distinct IDs"
                )
            print(f"{table}: {observed_count} rows, {len(observed_engines)} engines")
        print("FD001 Hive tables validation passed.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
