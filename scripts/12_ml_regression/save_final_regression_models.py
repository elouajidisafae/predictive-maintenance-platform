"""Fit only lot1_v1 winners. Keep new models and benchmark rows separate."""

import argparse
import csv
import json
import math
from datetime import datetime, timezone
from functools import reduce
from hashlib import sha256
from time import perf_counter

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F

from check_regression_inputs import FEATURES, LOT, ROOT, check
from train_regression import prepare_split
from tune_regression import build_tuned_pipeline
from publish_regression_archives import FILES, TRAIN, TEST
from save_final_models import read_json, save_json
from publish_final_to_hive import publish

RUN = "regression-save-20261212"
BASE = f"hdfs://namenode:8020/data/models/regression/w5_h30/{RUN}"
TABLE = "cmapss_ml_regression.model_benchmarks"


def predict(model, tests):
    values = {}
    start = perf_counter()
    for ds, frame in tests.items():
        for row in model.transform(frame).select("engine_id", "cycle", "rul", "prediction").collect():
            key = (ds, row.engine_id, row.cycle)
            if key in values or not math.isfinite(row.prediction):
                raise ValueError(f"Invalid prediction {key}")
            values[key] = (row.rul, row.prediction)
    return values, perf_counter() - start


def signature(values):
    return sha256(json.dumps(sorted(values.items()), allow_nan=False).encode()).hexdigest()


def scores(pairs):
    errors = [p - y for y, p in pairs]
    n = len(errors)
    avg = sum(y for y, _ in pairs) / n
    ss = sum(e * e for e in errors)
    return dict(rmse=math.sqrt(ss / n), mae=sum(map(abs, errors)) / n, mse=ss / n,
                r2=1 - ss / sum((y - avg) ** 2 for y, _ in pairs),
                nasa=sum(math.expm1(-e / 13 if e < 0 else e / 10) for e in errors))


def compare(values, old, datasets):
    if values.keys() != old.keys() or any(values[k][0] != old[k][0] for k in old):
        raise ValueError("Different test keys or labels")
    report = {}
    for ds in datasets:
        keys = sorted(k for k in old if k[0] == ds)
        delta = [abs(old[k][1] - values[k][1]) for k in keys]
        before = scores([old[k] for k in keys])
        after = scores([values[k] for k in keys])
        report[ds] = dict(historical=before, reloaded=after, rows=len(keys),
                          differences_gt_1e_8=sum(d > 1e-8 for d in delta), max_delta=max(delta))
        print(ds, "RMSE", before["rmse"], after["rmse"], "changed", sum(d > 1e-8 for d in delta),
              "max delta", max(delta), flush=True)
    return report


def run(spark, verify):
    config = (LOT / "winning_models_summary.json").read_bytes()
    history = (LOT / "model_predictions.csv").read_bytes()
    if (sha256(config).hexdigest().upper() != "82211F4A9470B9CB1C9E6C9AE9977FD88A0E9D6A37B4E757972ABFDC6B4F6604"
            or sha256(history).hexdigest().upper() != FILES["predictions"][1]):
        raise ValueError("Archive checksum mismatch")
    settings = json.loads(config)
    records = list(csv.DictReader(history.decode("utf-8-sig").splitlines()))
    path = spark._jvm.org.apache.hadoop.fs.Path
    fs = path(BASE).getFileSystem(spark._jsc.hadoopConfiguration())
    if not verify:
        check(spark)
    benchmarks = []
    for winner in settings["winning_models"]:
        key, approach = winner["train_dataset"], winner["approach"]
        datasets = list(TEST) if approach == "B" else [key]
        keys = ("dataset", "engine_id") if approach == "B" else ("engine_id",)
        prefix = {d: f"cmapss_features.{d.lower()}_w5_h30" for d in datasets}
        old = {(r["test_dataset"], int(r["engine_id"]), int(r["cycle"])):
               (float(r["actual_rul"]), float(r["predicted_rul"])) for r in records
               if r["train_dataset"] == key and r["approach"] == approach and r["model"] == winner["model"]}
        base = f"{BASE}/{key.lower()}"
        manifest, model_path, audit = base + "/manifest.json", base + "/model", base + "/verification.json"
        meta = dict(run_id=RUN, source_run=settings["run_id"], configuration=winner,
                    spark_version=spark.version, split=settings["split_strategy"], features=FEATURES,
                    target="rul", feature_tag="w5_h30", train_rows=TRAIN[key], tables=prefix,
                    source_commit="03e9f7466b8a5fb92f018758a8b5a9f00ec823d6",
                    local_fingerprints={d: sha256(next((ROOT / "classification" / "02_hyperparametres").glob(
                        f"{d}-*/input-fingerprint.json")).read_bytes()).hexdigest() for d in datasets})
        tests = {d: spark.table(p + "_test_features").withColumn("rul", F.col("rul").cast("double")).cache()
                 for d, p in prefix.items()}
        for d, frame in tests.items():
            if frame.count() != TEST[d]:
                raise ValueError(f"{d}: unexpected test size")
        if not fs.exists(path(manifest)):
            if verify or fs.exists(path(model_path)):
                raise ValueError(f"Missing manifest for {key}, no overwrite")
            frames = [spark.table(p + "_train_features").withColumn("rul", F.col("rul").cast("double"))
                      .withColumn("dataset", F.lit(d)) for d, p in prefix.items()]
            train, _ = prepare_split(reduce(lambda x, y: x.unionByName(y), frames), keys, key)
            train.cache()
            if train.count() != TRAIN[key]:
                raise ValueError(f"{key}: unexpected training size")
            pipeline = build_tuned_pipeline(winner["model"], FEATURES, winner["best_params"])
            print("Fitting", key, flush=True)
            started = datetime.now(timezone.utc).isoformat()
            start = perf_counter()
            fitted = pipeline.fit(train)
            elapsed = perf_counter() - start
            train.unpersist()
            fitted.write().save(model_path)
            original, _ = predict(fitted, tests)
            save_json(spark, manifest, dict(**meta, trained_at=started, train_time_sec=elapsed,
                                           stages=[type(s).__name__ for s in fitted.stages],
                                           prediction_sha256=signature(original)))
        saved = read_json(spark, manifest)
        if any(saved[k] != v for k, v in meta.items()):
            raise ValueError(f"{key}: incompatible manifest")
        loaded = PipelineModel.load(model_path)
        if loaded.stages[0].getInputCols() != FEATURES or [type(s).__name__ for s in loaded.stages] != saved["stages"]:
            raise ValueError(f"{key}: preprocessing mismatch")
        values, seconds = predict(loaded, tests)
        for frame in tests.values():
            frame.unpersist()
        if signature(values) != saved["prediction_sha256"]:
            raise ValueError(f"{key}: predictions changed on reload")
        report = compare(values, old, datasets)
        if not verify and not fs.exists(path(audit)):
            save_json(spark, audit, dict(results=report, prediction_time_sec=seconds))
        previous = read_json(spark, audit)
        if previous["results"] != report:
            raise ValueError(f"{key}: inconsistent verification")
        print(key, saved["stages"], saved["train_time_sec"], previous["prediction_time_sec"], flush=True)
        benchmarks.append((f"{RUN}:{approach}:{key}", key, winner["model"], True, "after", 42,
                           datetime.fromisoformat(saved["trained_at"]), saved["train_time_sec"],
                           previous["prediction_time_sec"], TRAIN[key], len(values), RUN, approach, key,
                           len(FEATURES), None, previous["prediction_time_sec"]))
    if len(benchmarks) != 5 or sum(r[10] for r in benchmarks) != 1414:
        raise ValueError("Incomplete run")
    target = spark.table(TABLE)
    current = target.where(F.col("run_id") == RUN).collect()
    expected = spark.createDataFrame(benchmarks, target.schema).collect()
    if verify or current:
        if sorted(current) != sorted(expected):
            raise ValueError("Unexpected benchmark rows")
    else:
        publish(spark, {TABLE: benchmarks})
    print("Verified five pipelines, 1414 predictions and five independent timings", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("save-regression-winners")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8").enableHiveSupport().getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        run(spark, args.verify_only)
    finally:
        spark.stop()
