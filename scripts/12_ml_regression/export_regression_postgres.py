"""Export regression results from Hive (cmapss_ml_regression) to PostgreSQL via JDBC."""

import argparse
import os
import sys

from pyspark.sql import SparkSession, functions as F

HIVE_DATABASE = "cmapss_ml_regression"
PG_HOST = "postgres"
PG_PORT = 5432
PG_DATABASE = "predictive_maintenance"
PG_USER = "maintenance_admin"
PG_DRIVER = "org.postgresql.Driver"

TABLE_MAPPING = (
    ("model_metrics", "regression_metrics"),
    ("model_predictions", "regression_predictions"),
    ("model_benchmarks", "regression_benchmarks"),
    ("model_tuning", "regression_tuning"),
)


def build_jdbc_url():
    return f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DATABASE}"


def get_postgres_password():
    password = os.environ.get("POSTGRES_PASSWORD", "").strip()
    if not password:
        raise ValueError("POSTGRES_PASSWORD environment variable is not set.")
    return password


def pg_table_exists(spark, jdbc_url, user, password, pg_table):
    """Check whether a table exists in PostgreSQL public schema."""
    query = (
        f"(SELECT 1 FROM information_schema.tables "
        f"WHERE table_schema = 'public' AND table_name = '{pg_table}') AS t"
    )
    df = (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", query)
        .option("user", user)
        .option("password", password)
        .option("driver", PG_DRIVER)
        .load()
    )
    return df.count() > 0


def delete_pg_run_id(spark, jdbc_url, user, password, pg_table, run_id):
    """Delete rows matching run_id in PostgreSQL to prevent duplicates on re-run."""
    conn = spark._jvm.java.sql.DriverManager.getConnection(jdbc_url, user, password)
    try:
        stmt = conn.prepareStatement(f"DELETE FROM {pg_table} WHERE run_id = ?")
        try:
            stmt.setString(1, run_id)
            deleted = stmt.executeUpdate()
            print(f"{pg_table}: deleted {deleted} existing row(s) for run_id={run_id!r}.")
        finally:
            stmt.close()
    finally:
        conn.close()


def export_table(spark, hive_table, pg_table, jdbc_url, user, password, run_id, if_exists):
    """Export one Hive table to PostgreSQL safely and verify read-back count."""
    full_hive = f"{HIVE_DATABASE}.{hive_table}"
    source_df = spark.table(full_hive)
    if run_id:
        source_df = source_df.where(F.col("run_id") == run_id)

    source_count = source_df.count()
    if source_count == 0:
        raise ValueError(f"{full_hive}: no rows found to export (run_id={run_id!r}).")

    exists = pg_table_exists(spark, jdbc_url, user, password, pg_table)
    if exists and if_exists == "skip":
        existing_run = (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", f"(SELECT COUNT(*) AS cnt FROM {pg_table} WHERE run_id = '{run_id}') AS t")
            .option("user", user)
            .option("password", password)
            .option("driver", PG_DRIVER)
            .load()
            .first()
            .cnt
        )
        if existing_run > 0:
            print(f"{pg_table}: run_id={run_id!r} already exists ({existing_run} rows); skipping.")
            return

    if not exists or if_exists == "overwrite":
        mode = "overwrite"
    else:
        if run_id:
            delete_pg_run_id(spark, jdbc_url, user, password, pg_table, run_id)
        mode = "append"

    (
        source_df.write.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", pg_table)
        .option("user", user)
        .option("password", password)
        .option("driver", PG_DRIVER)
        .mode(mode)
        .save()
    )

    verify_query = (
        f"(SELECT COUNT(*) AS cnt FROM {pg_table} WHERE run_id = '{run_id}') AS t"
        if run_id
        else pg_table
    )
    pg_count = (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", verify_query)
        .option("user", user)
        .option("password", password)
        .option("driver", PG_DRIVER)
        .load()
        .first()[0]
        if run_id
        else spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", pg_table)
        .option("user", user)
        .option("password", password)
        .option("driver", PG_DRIVER)
        .load()
        .count()
    )

    if pg_count != source_count:
        raise ValueError(
            f"{pg_table}: PostgreSQL read-back count mismatch ({pg_count}/{source_count})"
        )
    print(f"{full_hive} -> {pg_table}: {pg_count} rows exported and verified.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--run-id",
        default="lot1_v1",
        help="Run identifier to export cleanly without duplicating rows (default: lot1_v1)",
    )
    parser.add_argument(
        "--if-exists",
        choices=("replace-run", "skip", "overwrite"),
        default="replace-run",
        help="Safe export strategy in PostgreSQL (default: replace-run)",
    )
    parser.add_argument(
        "--check-only",
        action="store_true",
        help="Verify Hive source tables and PostgreSQL JDBC connectivity without writing",
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("export-regression-postgres")
        .config("spark.sql.shuffle.partitions", "8")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        password = get_postgres_password()
        jdbc_url = build_jdbc_url()

        if args.check_only:
            for hive_table, pg_table in TABLE_MAPPING:
                count = spark.table(f"{HIVE_DATABASE}.{hive_table}").count()
                exists = pg_table_exists(spark, jdbc_url, PG_USER, password, pg_table)
                print(
                    f"Check {HIVE_DATABASE}.{hive_table} ({count} rows) -> "
                    f"{pg_table} (pg_exists={exists})"
                )
            print("PostgreSQL JDBC pre-check passed.")
            return 0

        for hive_table, pg_table in TABLE_MAPPING:
            export_table(
                spark,
                hive_table,
                pg_table,
                jdbc_url,
                PG_USER,
                password,
                args.run_id,
                args.if_exists,
            )

        print("Regression PostgreSQL export validation passed.")
        return 0
    except ValueError as error:
        print(f"FAIL: {error}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
