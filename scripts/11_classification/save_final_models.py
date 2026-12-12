"""Save the five frozen classifiers, verify reloaded predictions and publish timings."""

import argparse
import hashlib
import json
import math
import re
from datetime import datetime, timezone
from functools import reduce
from pathlib import Path
from time import perf_counter

from pyspark.ml.classification import (DecisionTreeClassificationModel, GBTClassificationModel,
                                       LogisticRegressionModel)
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from evaluate_final import SPECIALISTS, SEED, TEST_ENGINES, check_source
from publish_final_to_hive import DATABASE, publish, read_csv
from train_classifier import LABEL, build_estimator, evaluate, feature_columns

MODELS = {"gbt": GBTClassificationModel, "decision_tree": DecisionTreeClassificationModel,
          "logistic_regression": LogisticRegressionModel}
REFERENCE = "nasa-test-global-gbt-20261212"


def read_json(spark, path):
    return json.loads(spark.read.text(path, wholetext=True).first().value)


def save_json(spark, path, data):
    target = spark._jvm.org.apache.hadoop.fs.Path(path)
    stream = target.getFileSystem(spark._jsc.hadoopConfiguration()).create(target, False)
    try:
        stream.write(bytearray(json.dumps(data, indent=2, allow_nan=False).encode()))
    finally:
        stream.close()


def verify(model, meta, tests, archive):
    seconds, report = 0., {}
    assembler = VectorAssembler(inputCols=meta["features"], outputCol="features")
    for ds in meta["datasets"]:
        reference = {(int(r["engine_id"]), int(r["cycle"])): r
                     for r in read_csv(archive / f"{ds.lower()}-predictions.csv")
                     if r["scope"] == meta["scope"]}
        metrics, = [r for r in read_csv(archive / "comparison.csv")
                    if r["dataset"] == ds and r["scope"] == meta["scope"]]
        vectors = assembler.transform(tests[ds]).select("engine_id", "cycle", "rul", LABEL, "features").cache()
        vectors.count()
        start = perf_counter()
        scored = (model.transform(vectors).withColumn("risk", vector_to_array("probability")[1])
                  .withColumn("prediction", (F.col("risk") > meta["threshold"]).cast("double")).cache())
        try:
            rows = scored.select("engine_id", "cycle", "rul", LABEL, "risk", "prediction").collect()
            seconds += perf_counter() - start
            scores = evaluate(scored)
        finally:
            scored.unpersist()
            vectors.unpersist()
        if len(rows) != TEST_ENGINES[ds] or len(reference) != len(rows):
            raise ValueError(f"{ds}: unexpected test size")
        errors, changes = [], 0
        for r in rows:
            old = reference.pop((r.engine_id, r.cycle))
            if r[LABEL] != int(old[LABEL]) or r.rul != float(old["rul"]) or not 0 <= r.risk <= 1:
                raise ValueError(f"{ds}: inconsistent test record {r.engine_id}")
            changes += int(r.prediction != float(old["prediction"]))
            errors.append(abs(r.risk - float(old["risk_probability"])))
        differences = {k: v - float(metrics[k]) for k, v in scores.items()
                       if not math.isclose(v, float(metrics[k]), abs_tol=1e-10, rel_tol=0)}
        report[ds] = dict(rows=len(rows), changed_classes=changes, max_error=max(errors),
                          metric_differences=differences)
        print(meta["model_id"], ds, report[ds], flush=True)
    return seconds, report


def run(spark, args):
    root = args.results_dir
    archive = root / "05_evaluations_finales" / "global-test-final"
    folder = f"hdfs://namenode:8020/data/models/classification/w5_h30/{args.run_id}"
    path = spark._jvm.org.apache.hadoop.fs.Path
    fs = path(folder).getFileSystem(spark._jsc.hadoopConfiguration())
    selection = json.loads((root / "04_validation_globale" / "global-validation/selected-model.json").read_text())
    configs = dict(SPECIALISTS, GLOBAL=tuple(selection[k] for k in ("model_name", "trial_id", "params", "threshold")))
    features = feature_columns(5)
    assembler = VectorAssembler(inputCols=features, outputCol="features")
    trains, tests, sources = {}, {}, {}
    for ds, config in SPECIALISTS.items():
        table = f"cmapss_features.{ds.lower()}_w5_h30"
        frame = spark.table(table + "_train_features")
        check_source(root, ds, config, frame)
        source, = {r["source_run"] for r in read_csv(root / "03_seuils" / "thresholds-20261212-094750" / ds /
                                                     "threshold-comparison.csv")}
        fingerprint = root / "02_hyperparametres" / source / "input-fingerprint.json"
        sources[ds] = dict(table=table + "_train_features", archive=source,
                           fingerprint_sha256=hashlib.sha256(fingerprint.read_bytes()).hexdigest())
        trains[ds] = assembler.transform(frame).select(LABEL, "features")
        tests[ds] = spark.table(table + "_test_features")
        print(ds, "fingerprint OK", flush=True)
    for r in read_csv(archive / "comparison.csv"):
        expected = configs["GLOBAL" if r["scope"] == "global" else r["dataset"]]
        if (r["model_name"], r["trial_id"], json.loads(r["params"]), float(r["threshold"])) != expected:
            raise ValueError("Frozen configuration differs from archive")

    benchmarks, valid = [], True
    for key, (name, trial, params, threshold) in configs.items():
        datasets = list(SPECIALISTS) if key == "GLOBAL" else [key]
        scope = "global" if key == "GLOBAL" else "specialized"
        base = f"{folder}/{key.lower()}"
        manifest = base + "/manifest.json"
        meta = dict(model_id=f"model-save:{args.run_id}:{key}:{scope}", scope=scope, datasets=datasets,
                    model_name=name, trial_id=trial, params=params, threshold=threshold,
                    decision="probability[1] > threshold", label=LABEL, seed=SEED, window=5, horizon=30,
                    features=features, sources={d: sources[d] for d in datasets}, reference=REFERENCE,
                    spark_version=spark.version, git_head=args.commit, path=base + "/model")
        if fs.exists(path(manifest)):
            saved = read_json(spark, manifest)
            if any(saved[k] != v for k, v in meta.items()):
                raise ValueError(f"{key}: conflicting manifest")
        else:
            if args.verify_only:
                raise ValueError(f"{key}: missing manifest, no training in verification mode")
            if fs.exists(path(meta["path"])):
                raise ValueError(f"{key}: model without manifest, refusing overwrite")
            train = reduce(lambda a, b: a.unionByName(b), (trains[d] for d in datasets)).cache()
            meta["train_rows"] = train.count()
            estimator = build_estimator(name, SEED, params)
            meta["trained_at"] = datetime.now(timezone.utc).isoformat()
            print("Fitting", key, meta["train_rows"], flush=True)
            start = perf_counter()
            fitted = estimator.fit(train)
            meta["train_time_sec"] = perf_counter() - start
            train.unpersist()
            fitted.save(meta["path"])
            save_json(spark, manifest, meta)
            saved = read_json(spark, manifest)
        model = MODELS[saved["model_name"]].load(saved["path"])
        seconds, report = verify(model, saved, tests, archive)
        valid &= all(not r["changed_classes"] and not r["metric_differences"] and r["max_error"] <= 1e-8
                     for r in report.values())
        verification = base + "/verification.json"
        if not fs.exists(path(verification)):
            if args.verify_only:
                raise ValueError(f"{key}: missing first verification")
            save_json(spark, verification, dict(prediction_time_sec=seconds, results=report))
        timing = read_json(spark, verification)
        for ds, current in report.items():
            previous = timing["results"][ds]
            # Distributed AUC summation can change the last binary digits.
            for field in ("rows", "changed_classes", "max_error"):
                if current[field] != previous[field]:
                    raise ValueError(f"{key}/{ds}: {field} changed between reloads")
            before, after = previous["metric_differences"], current["metric_differences"]
            for metric in before.keys() | after.keys():
                tolerance = 1e-12 if metric == "roc_auc" else 0
                if abs(before.get(metric, 0) - after.get(metric, 0)) > tolerance:
                    raise ValueError(f"{key}/{ds}: {metric} changed between reloads")
        print(key, "fit/predict seconds", saved["train_time_sec"], timing["prediction_time_sec"], flush=True)
        benchmarks.append((saved["model_id"], key, name, True, "after", SEED,
                           datetime.fromisoformat(saved["trained_at"]), saved["train_time_sec"],
                           timing["prediction_time_sec"], saved["train_rows"], sum(r["rows"] for r in report.values())))
    if not valid:
        if not args.verify_only:
            raise ValueError("Differences from NASA archive: timings withheld for review")
        # These timings describe the new fits, never the archived NASA experiments.
        print("Archive differences confirmed on reload. Publishing independent model-save timings only.")
    publish(spark, {f"{DATABASE}.model_benchmarks": benchmarks})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--verify-only", action="store_true",
                        help="No fits. Confirm existing reports and publish only the recorded model-save timings.")
    args = parser.parse_args()
    if not re.fullmatch("[a-zA-Z0-9_-]+", args.run_id):
        parser.error("Invalid run id")
    spark = (SparkSession.builder.appName("save-final-models").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8").enableHiveSupport().getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        run(spark, args)
    finally:
        spark.stop()
