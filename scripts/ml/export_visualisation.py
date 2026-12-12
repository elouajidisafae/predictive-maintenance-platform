"""Copy verified Hive tuning and timing records only. No fitting or prediction."""

import argparse
import json
import os
import sys
from collections import Counter
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / name) for name in ("11_classification", "12_ml_regression")]
from publish_experiments_to_hive import load_archives
from publish_regression_archives import load


def read_hive(spark, data):
    classification = load_archives(data / "classification")
    regression = load(data / "regression/lot1_v1")
    sources = {}
    for task, prefix in (("classification", "model-save:final-20261212:"),
                         ("regression", "regression-save-20261212:")):
        for kind in ("tuning", "benchmarks"):
            name = f"cmapss_ml_{task}.model_{kind}"
            frame = spark.table(name)
            archive = classification[name] if task == "classification" else regression[kind]
            expected = spark.createDataFrame(archive, frame.schema).collect()
            ids = {row.experiment_id for row in expected}
            exp = F.col("experiment_id")
            condition = exp.isin(sorted(ids))
            if kind == "benchmarks":
                condition = condition | exp.startswith(prefix)
            rows = frame.where(condition).collect()
            historical = [r for r in rows if r.experiment_id in ids]
            if Counter(historical) != Counter(expected):
                raise ValueError(f"{name}: Hive differs from historical archives")
            saved = [r for r in rows if r.experiment_id.startswith(prefix)]
            # A fresh installation can restore the archives without saved models.
            if saved and (len(saved) != 5 or {r.dataset for r in saved} !=
                          {"FD001", "FD002", "FD003", "FD004", "GLOBAL"}):
                raise ValueError(f"{name}: incomplete model-save timings")
            print(f"{name}: {len(historical)} archived, {len(saved)} saved", flush=True)
            sources[f"{task}_{kind}"] = [r.asDict() for r in rows]
    return sources


def transfer(db, name, rows, verify):
    # Fixed table names only. Bind the small batch as typed records via JDBC.
    table = f"public.{name}"
    payload = json.dumps(rows, default=lambda dt: dt.isoformat(), allow_nan=False)
    source = f"WITH src AS (SELECT * FROM json_populate_recordset(NULL::{table}, ?::json)) "
    added = 0
    if not verify:
        insert = db.prepareStatement(source + f"INSERT INTO {table} SELECT * FROM src ON CONFLICT DO NOTHING")
        try:
            insert.setString(1, payload)
            added = insert.executeUpdate()
        finally:
            insert.close()
    # Compare every field, including NULLs, duplicate counts and extra thresholds.
    check = db.prepareStatement(source + f"""
        , dst AS (SELECT * FROM {table} WHERE experiment_id IN (SELECT experiment_id FROM src))
        SELECT NOT EXISTS (
            (SELECT * FROM src EXCEPT ALL SELECT * FROM dst)
            UNION ALL
            (SELECT * FROM dst EXCEPT ALL SELECT * FROM src)
        )""")
    try:
        check.setString(1, payload)
        result = check.executeQuery()
        if not result.next() or not result.getBoolean(1):
            raise ValueError(f"{name}: PostgreSQL differs from Hive")
        print(f"{name}: verified={len(rows)} inserted={added}", flush=True)
    finally:
        check.close()


def export(spark, sources, verify):
    jvm = spark._jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", "maintenance_admin")
    props.setProperty("password", os.environ["POSTGRES_PASSWORD"])
    db = jvm.org.postgresql.Driver().connect("jdbc:postgresql://postgres:5432/predictive_maintenance", props)
    try:
        db.setReadOnly(verify)
        db.setAutoCommit(False)
        stmt = db.createStatement()
        try:
            if not verify:
                columns = stmt.executeQuery("SELECT * FROM public.classification_tuning LIMIT 0")
                if columns.getMetaData().getColumnCount() == 12:
                    stmt.execute((HERE / "migrations/visualisation_postgres.sql").read_text(encoding="utf8"))
            for name, rows in sources.items():
                schema = stmt.executeQuery(f"SELECT * FROM public.{name} LIMIT 0").getMetaData()
                fields = {schema.getColumnName(i + 1) for i in range(schema.getColumnCount())}
                if fields != set(rows[0]):
                    raise ValueError(f"{name}: incompatible PostgreSQL columns")
                transfer(db, name, rows, verify)
        finally:
            stmt.close()
        db.commit()
        print("Read-only verification complete" if verify else "PostgreSQL transaction committed", flush=True)
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    session = (SparkSession.builder.appName("visualisation-hive-postgres")
               .config("spark.sql.session.timeZone", "UTC").enableHiveSupport().getOrCreate())
    try:
        session.sparkContext.setLogLevel("WARN")
        export(session, read_hive(session, Path("/opt/results")), args.verify_only)
    finally:
        session.stop()
