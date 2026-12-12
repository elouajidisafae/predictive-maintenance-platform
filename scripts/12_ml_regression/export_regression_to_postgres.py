"""Publish historical RUL metrics and predictions in one PostgreSQL transaction."""

import argparse
import json
import os
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from publish_regression_archives import RUN, load


def index(rows, kind):
    result = {}
    for row in rows:
        key = (row["experiment_id"],)
        if kind == "predictions":
            key += (row["engine_id"], row["cycle"])
        if key in result:
            raise ValueError(f"Duplicate {kind}: {key}")
        row["experiment_date"] = row["experiment_date"].isoformat()
        result[key] = row
    return result


def historical(spark, folder):
    archive = load(folder)
    source = {}
    for kind in ("metrics", "predictions"):
        frame = spark.table(f"cmapss_ml_regression.model_{kind}")
        selected = frame.where(F.col("run_id") == RUN)
        rows = index((r.asDict() for r in selected.collect()), kind)
        reference = spark.createDataFrame(archive[kind], frame.schema)
        if rows != index((r.asDict() for r in reference.collect()), kind):
            raise ValueError(f"{kind}: Hive differs from the verified transfer")
        source[kind] = rows
    for (exp, _, _), row in source["predictions"].items():
        metric = source["metrics"][(exp,)]
        if any(row[k] != metric[k] for k in row.keys() & metric.keys()):
            raise ValueError(f"Inconsistent experiment: {exp}")
    return source


def read_target(db, kind):
    stmt = db.prepareStatement(f"SELECT row_to_json(t)::text FROM public.regression_{kind} t "
                               "WHERE run_id = ? OR split_part(experiment_id, ':', 1) = ?")
    try:
        stmt.setString(1, RUN)
        stmt.setString(2, RUN)
        result = stmt.executeQuery()
        rows = []
        while result.next():
            row = json.loads(result.getString(1))
            row["experiment_date"] = datetime.fromisoformat(row["experiment_date"])
            rows.append(row)
        return index(rows, kind)
    finally:
        stmt.close()


def export(spark, args):
    source = historical(spark, args.source)
    jvm = spark._jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", "maintenance_admin")
    props.setProperty("password", os.environ["POSTGRES_PASSWORD"])
    db = jvm.org.postgresql.Driver().connect("jdbc:postgresql://postgres:5432/predictive_maintenance", props)
    try:
        db.setReadOnly(args.verify_only)
        db.setAutoCommit(False)
        for kind, expected in source.items():
            existing = read_target(db, kind)
            if any(expected.get(k) != v for k, v in existing.items()):
                raise ValueError(f"{kind}: conflicting PostgreSQL rows")
            missing = [v for k, v in expected.items() if k not in existing]
            if missing and args.verify_only:
                raise ValueError(f"{kind}: {len(missing)} missing rows")
            if missing:
                table = f"public.regression_{kind}"
                stmt = db.prepareStatement(f"INSERT INTO {table} SELECT * FROM "
                                           f"json_populate_recordset(NULL::{table}, ?::json)")
                try:
                    stmt.setString(1, json.dumps(missing, allow_nan=False))
                    if stmt.executeUpdate() != len(missing):
                        raise ValueError(f"{kind}: incorrect insert count")
                finally:
                    stmt.close()
            if read_target(db, kind) != expected:
                raise ValueError(f"{kind}: verification failed")
            print(f"{kind}: verified={len(expected)} inserted={len(missing)}", flush=True)
        db.commit()
        print(f"{RUN}: CSV, Hive and PostgreSQL match", flush=True)
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("export-regression-history")
             .config("spark.sql.session.timeZone", "UTC").enableHiveSupport().getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        export(spark, args)
    finally:
        spark.stop()
