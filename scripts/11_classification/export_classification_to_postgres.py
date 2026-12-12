"""Export the small historical NASA comparison atomically over PostgreSQL JDBC."""

import json
import os
from collections import Counter
from datetime import datetime

from pyspark.sql import SparkSession, functions as F

RUN = "nasa-test-global-gbt-20261212"
SIZES = {"FD001": 100, "FD002": 259, "FD003": 100, "FD004": 248}
EXPECTED = {f"{RUN}:{ds}:{scope}": size for ds, size in SIZES.items()
            for scope in ("specialized", "global")}
KEYS = {"metrics": ("experiment_id",), "predictions": ("experiment_id", "engine_id", "cycle")}


def index(kind, rows):
    result = {}
    for row in rows:
        key = tuple(row[k] for k in KEYS[kind])
        if key in result:
            raise ValueError(f"Duplicate {kind}: {key}")
        result[key] = row
    return result


def historical(spark):
    data = {}
    for kind in KEYS:
        frame = spark.table(f"cmapss_ml_classification.model_{kind}")
        rows = [r.asDict() for r in frame.where(F.col("experiment_id").startswith(RUN + ":")).collect()]
        counts = Counter(r["experiment_id"] for r in rows)
        if counts != {k: n if kind == "predictions" else 1 for k, n in EXPECTED.items()}:
            raise ValueError(f"Unexpected Hive counts: {counts}")
        for row in rows:
            row["experiment_date"] = row["experiment_date"].isoformat()
        data[kind] = index(kind, rows)
    engines = {}
    for row in data["predictions"].values():
        exp = row["experiment_id"]
        metric = data["metrics"][(exp,)]
        if row["dataset"] != exp.split(":")[1] or any(row[k] != metric[k] for k in row.keys() & metric.keys()):
            raise ValueError(f"Inconsistent metadata: {exp}")
        if (row["failure_risk_actual"] not in (0, 1) or row["failure_risk_predicted"] not in (0, 1)
                or not 0 <= row["failure_probability"] <= 1):
            raise ValueError(f"Invalid prediction: {exp}")
        engines.setdefault(exp, {})[row["engine_id"]] = (row["cycle"], row["failure_risk_actual"])
    for ds, size in SIZES.items():
        group = engines[f"{RUN}:{ds}:global"]
        if len(group) != size or group != engines[f"{RUN}:{ds}:specialized"]:
            raise ValueError(f"Different test populations: {ds}")
    return data


def read_target(db, kind):
    query = db.prepareStatement(f"SELECT row_to_json(t)::text FROM public.classification_{kind} t "
                                "WHERE experiment_id LIKE ?")
    try:
        query.setString(1, RUN + ":%")
        result = query.executeQuery()
        rows = []
        while result.next():
            row = json.loads(result.getString(1))
            row["experiment_date"] = datetime.fromisoformat(row["experiment_date"]).isoformat()
            rows.append(row)
        return index(kind, rows)
    finally:
        query.close()


def export(spark):
    source = historical(spark)
    jvm = spark._jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", "maintenance_admin")
    props.setProperty("password", os.environ["POSTGRES_PASSWORD"])
    db = jvm.org.postgresql.Driver().connect("jdbc:postgresql://postgres:5432/predictive_maintenance", props)
    try:
        db.setAutoCommit(False)
        for kind, expected in source.items():
            existing = read_target(db, kind)
            if any(expected.get(k) != v for k, v in existing.items()):
                raise ValueError(f"{kind}: existing PostgreSQL data differs from Hive")
            missing = [v for k, v in expected.items() if k not in existing]
            if missing:
                table = f"public.classification_{kind}"
                statement = db.prepareStatement(f"INSERT INTO {table} SELECT * FROM "
                                                f"json_populate_recordset(NULL::{table}, ?::json)")
                try:
                    statement.setString(1, json.dumps(missing, allow_nan=False))
                    if statement.executeUpdate() != len(missing):
                        raise ValueError(f"{kind}: unexpected insert count")
                finally:
                    statement.close()
            if read_target(db, kind) != expected:
                raise ValueError(f"{kind}: PostgreSQL verification failed")
            print(f"{kind}: {len(expected)} verified, {len(missing)} inserted", flush=True)
        db.commit()
        print(f"Committed {RUN}", flush=True)
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


if __name__ == "__main__":
    spark = (SparkSession.builder.appName("export-historical-classification")
             .config("spark.sql.session.timeZone", "UTC").enableHiveSupport().getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        export(spark)
    finally:
        spark.stop()
