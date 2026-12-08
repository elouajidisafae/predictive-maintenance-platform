"""Verify that Spark SQL reads the test record through the Hive metastore."""

from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder.appName("maintenance-hive-catalog-smoke")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        result = spark.sql("SELECT message FROM default.maintenance_hive_smoke")
        rows = [row.message for row in result.take(2)]
        if rows != ["maintenance-hive-ok"]:
            raise SystemExit(f"Unexpected rows from default.maintenance_hive_smoke: {rows!r}")
        print(f"Spark SQL read from Hive: {rows[0]}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
