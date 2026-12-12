"""Score the NASA test trajectories with frozen models only, one dataset at a time."""
import json
import math
import os
import sys
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / d) for d in ("10_feature_engineering", "11_classification")]
from build_features import add_temporal_features
from save_final_models import MODELS, read_json

CLASS = "final-20261212"
REG = "regression-save-20261212"
RUN = "test-w5_h30-20261212-v1"
TABLE = "cmapss_ml_classification.trajectory_predictions"
SIZES = {"FD001": (100, 13096), "FD002": (259, 33991), "FD003": (100, 16596), "FD004": (248, 41214)}
FIELDS = """run_id STRING, dataset STRING, approach STRING, engine_id INT, cycle INT,
    rul_actual INT, rul_predicted DOUBLE, probability DOUBLE, threshold DOUBLE,
    classification_run STRING, regression_run STRING"""


def models(spark, key):
    base = "hdfs://namenode:8020/data/models/"
    c = f"{base}classification/w5_h30/{CLASS}/{key.lower()}"
    r = f"{base}regression/w5_h30/{REG}/{key.lower()}"
    meta = read_json(spark, c + "/manifest.json")
    info = read_json(spark, r + "/manifest.json")
    reg = PipelineModel.load(r + "/model")
    features = meta["features"]
    if (len(features) != 171 or features != info["features"] or features != reg.stages[0].getInputCols()
            or meta["window"] != 5 or meta["horizon"] != 30 or info["run_id"] != REG
            or info["configuration"]["train_dataset"] != key or meta["path"] != c + "/model"):
        raise ValueError(f"Incompatible models for {key}")
    classifier = MODELS[meta["model_name"]].load(meta["path"])
    return meta, classifier, reg, read_json(spark, c + "/verification.json")["results"]


def score(frame, ds, approach, pair):
    meta, classifier, reg, _ = pair
    if ds not in meta["datasets"]:
        raise ValueError(ds)
    # Keep only one assembled vector per stage. Regression includes its own preprocessing.
    regression = reg.transform(frame).select("engine_id", "cycle", F.col("prediction").alias("rul_predicted"))
    vectors = VectorAssembler(inputCols=meta["features"], outputCol="features").transform(frame)
    risk = classifier.transform(vectors).select("engine_id", "cycle", vector_to_array("probability")[1].alias("probability"))
    return risk.join(regression, ["engine_id", "cycle"]).select(
        "engine_id", "cycle", "rul_predicted", "probability", F.lit(meta["threshold"]).alias("threshold"),
        F.lit(approach).alias("approach")).collect()


def validate(rows, ds, reference, reports):
    engines, cycles = SIZES[ds]
    index = {(r.approach, r.engine_id, r.cycle): r for r in rows}
    if len(rows) != 2 * cycles or len(index) != len(rows) or len(reference) != 2 * engines:
        raise ValueError(f"{ds}: unexpected size")
    for a in ("A", "B"):
        changed = 0
        for engine in range(1, engines + 1):
            last, actual, old_class, old_rul = reference[a, engine]
            for cycle in range(1, last + 1):
                row = index[a, engine, cycle]
                if (not math.isfinite(row.rul_predicted) or not 0 <= row.probability <= 1
                        or row.rul_actual != actual + last - cycle or row.run_id != RUN
                        or row.classification_run != CLASS or row.regression_run != REG):
                    raise ValueError(f"Invalid trajectory {ds} {engine} {cycle}")
            if abs(row.rul_predicted - old_rul) > 1e-8:
                raise ValueError(f"RUL mismatch {ds} {engine}")
            changed += int(row.probability > row.threshold) != old_class
        if changed != reports[a]["changed_classes"]:
            raise ValueError(f"{ds} {a}: unexpected differences {changed}")
        print(f"Verified {ds}/{a}: {cycles} cycles, {engines} engines, {changed} class differences", flush=True)


def run(spark, db):
    spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} ({FIELDS}) STORED AS PARQUET")
    stmt = db.createStatement()
    stmt.execute("""CREATE TABLE IF NOT EXISTS public.trajectory_predictions (
        run_id text, dataset text, approach text CHECK(approach IN ('A','B')), engine_id int, cycle int,
        rul_actual int NOT NULL, rul_predicted double precision NOT NULL,
        probability double precision NOT NULL CHECK(probability BETWEEN 0 AND 1),
        threshold double precision NOT NULL CHECK(threshold BETWEEN 0 AND 1),
        classification_run text NOT NULL, regression_run text NOT NULL,
        PRIMARY KEY(run_id,dataset,approach,engine_id,cycle))""")
    stmt.execute("CREATE TEMP TABLE incoming (LIKE public.trajectory_predictions INCLUDING ALL) ON COMMIT DROP")
    insert = db.prepareStatement("INSERT INTO incoming SELECT * FROM json_populate_recordset(NULL::incoming,?::json)")
    pooled = models(spark, "GLOBAL")
    for ds in SIZES:
        print("Loading", ds, flush=True)
        pairs = {"A": models(spark, ds), "B": pooled}
        reports = {a: pair[3][ds] for a, pair in pairs.items()}
        result = stmt.executeQuery(f"""
            SELECT r.approach,r.engine_id,r.cycle,r.rul_actual,c.failure_risk_predicted,r.rul_predicted
            FROM regression_predictions r JOIN classification_predictions c USING(dataset,engine_id,cycle)
            WHERE r.run_id='lot1_v1' AND r.dataset='{ds}' AND c.experiment_id =
            'nasa-test-global-gbt-20261212:' || r.dataset || ':' ||
            CASE r.approach WHEN 'A' THEN 'specialized' ELSE 'global' END""")
        ref = {}
        while result.next():
            ref[result.getString(1), result.getInt(2)] = (result.getInt(3), result.getInt(4),
                                                         result.getInt(5), result.getDouble(6))
        def stored():
            return spark.table(TABLE).where((F.col("run_id") == RUN) & (F.col("dataset") == ds)).collect()
        rows = stored()
        if not rows:
            raw = spark.table(f"cmapss_prepared.{ds.lower()}_test")
            frame = add_temporal_features(raw, ["engine_id"], 5).cache()
            if frame.count() != SIZES[ds][1]:
                raise ValueError(ds)
            values = []
            for a, pair in pairs.items():
                for p in score(frame, ds, a, pair):
                    last, actual, _, _ = ref[a, p.engine_id]
                    values.append((RUN, ds, a, p.engine_id, p.cycle, actual + last - p.cycle,
                                   p.rul_predicted, p.probability, p.threshold, CLASS, REG))
            frame.unpersist()
            batch = spark.createDataFrame(values, spark.table(TABLE).schema)
            validate(batch.collect(), ds, ref, reports)
            batch.coalesce(1).write.mode("append").insertInto(TABLE)
            rows = stored()
            if set(rows) != set(values):
                raise ValueError(f"{ds}: Hive write differs")
        validate(rows, ds, ref, reports)
        for offset in range(0, len(rows), 2000):
            insert.setString(1, json.dumps([r.asDict() for r in rows[offset:offset+2000]], allow_nan=False))
            insert.executeUpdate()
    added = stmt.executeUpdate("INSERT INTO public.trajectory_predictions SELECT * FROM incoming ON CONFLICT DO NOTHING")
    check = stmt.executeQuery(f"""WITH dst AS (SELECT * FROM public.trajectory_predictions WHERE run_id='{RUN}')
        SELECT NOT EXISTS ((SELECT * FROM incoming EXCEPT ALL SELECT * FROM dst)
        UNION ALL (SELECT * FROM dst EXCEPT ALL SELECT * FROM incoming))""")
    check.next()
    if not check.getBoolean(1):
        raise ValueError("Hive/PostgreSQL mismatch")
    db.commit()
    print(f"Verified trajectory export: {added} inserted", flush=True)


if __name__ == "__main__":
    spark = (SparkSession.builder.appName("NASA-trajectory-inference").enableHiveSupport()
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    jvm = spark._jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", "maintenance_admin")
    props.setProperty("password", os.environ["POSTGRES_PASSWORD"])
    db = jvm.org.postgresql.Driver().connect("jdbc:postgresql://postgres:5432/predictive_maintenance", props)
    try:
        db.setAutoCommit(False)
        run(spark, db)
    finally:
        db.close()
        spark.stop()
