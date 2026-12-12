"""Evaluate frozen specialized models, then one pooled model, on the NASA test engines."""

import argparse
import csv
import json
from functools import reduce
from pathlib import Path

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from check_feature_parity import fingerprint
from train_classifier import LABEL, build_estimator, evaluate, feature_columns
from tune_classifiers import write_csv

# Frozen from validation, before any test scoring.
SPECIALISTS = {
    "FD001": ("gbt", "gbt-03", {"maxDepth": 3, "maxIter": 20, "stepSize": 0.1}, 0.35),
    "FD002": ("decision_tree", "decision_tree-04", {"maxDepth": 10, "minInstancesPerNode": 5}, 0.10),
    "FD003": ("gbt", "gbt-02", {"maxDepth": 3, "maxIter": 20, "stepSize": 0.05}, 0.25),
    "FD004": ("logistic_regression", "logistic_regression-01",
              {"maxIter": 100, "regParam": 0.0, "elasticNetParam": 0.0}, 0.35),
}
GLOBAL = SPECIALISTS["FD004"]
TEST_ENGINES = {"FD001": 100, "FD002": 259, "FD003": 100, "FD004": 248}
SEED = 42


def check_source(results, dataset, config, train):
    # Hyperparameters come from the archived search. Thresholds come from the
    # user's final validation table, which supersedes the earlier local run.
    with (results / "03_seuils" / "thresholds-20261212-094750" / dataset / "threshold-comparison.csv").open(
        encoding="utf-8-sig", newline=""
    ) as stream:
        name, trial, params, threshold = config
        frozen, = [row for row in csv.DictReader(stream)
                   if row["stage"] == "selected" and row["model_name"] == name]
    if (frozen["trial_id"], json.loads(frozen["params"]), float(frozen["threshold"])) != (trial, params, threshold):
        raise ValueError(f"{dataset}: frozen model differs from the threshold archive")
    source = results / "02_hyperparametres" / frozen["source_run"]
    with (source / "comparison.csv").open(encoding="utf-8-sig", newline="") as stream:
        selected = [row for row in csv.DictReader(stream)
                    if row["stage"] == "selected" and row["model_name"] == name]
    if len(selected) != 1 or (
        selected[0]["trial_id"], json.loads(selected[0]["params"])
    ) != (trial, params):
        raise ValueError(f"{dataset}: frozen hyperparameters differ from the validation archive")
    manifest = json.loads((source / "input-fingerprint.json").read_text(encoding="utf-8"))
    if fingerprint(train) != manifest:
        raise ValueError(f"{dataset}: training features differ from the archived Hive input")


def score(model, vectors, dataset, scope, config):
    name, trial, params, threshold = config
    scored = model.transform(vectors).withColumn(
        "risk_probability", vector_to_array("probability")[1]
    ).withColumn("prediction", (F.col("risk_probability") > threshold).cast("double")).cache()
    try:
        rows = scored.select("engine_id", "cycle", "rul", LABEL, "risk_probability", "prediction").orderBy(
            "engine_id"
        ).collect()
        if len(rows) != TEST_ENGINES[dataset] or len({row.engine_id for row in rows}) != len(rows):
            raise ValueError(f"{dataset}: expected one test record per engine")
        if ({row[LABEL] for row in rows} != {0, 1}
                or any(row.rul is None or row.rul < 0 or row[LABEL] != int(row.rul <= 30) for row in rows)):
            raise ValueError(f"{dataset}: invalid test labels")
        context = {
            "dataset": dataset, "scope": scope, "model_name": name, "trial_id": trial,
            "threshold": threshold, "seed": SEED,
        }
        return (
            {**context, "params": json.dumps(params, sort_keys=True), "test_engines": len(rows),
             **evaluate(scored)},
            [{**context, **row.asDict()} for row in rows],
        )
    finally:
        scored.unpersist()


def run(spark, results, output):
    assembler = VectorAssembler(inputCols=feature_columns(5), outputCol="features")
    training = {}
    for dataset, config in SPECIALISTS.items():
        train = spark.table(f"cmapss_features.{dataset.lower()}_w5_h30_train_features")
        check_source(results, dataset, config, train)
        training[dataset] = assembler.transform(train).select("engine_id", "cycle", LABEL, "features")

    output.mkdir(parents=True, exist_ok=False)
    metrics, predictions = [], []
    tests = {}
    for dataset, config in SPECIALISTS.items():
        name, _, params, _ = config
        model = build_estimator(name, SEED, params).fit(training[dataset])
        test = spark.table(f"cmapss_features.{dataset.lower()}_w5_h30_test_features")
        tests[dataset] = assembler.transform(test).select("engine_id", "cycle", "rul", LABEL, "features")
        row, records = score(model, tests[dataset], dataset, "specialized", config)
        metrics.append(row)
        predictions.extend(records)
        print(f"Completed specialized evaluation for {dataset}", flush=True)

    name, _, params, _ = GLOBAL
    pooled = reduce(lambda left, right: left.unionByName(right), (
        frame.withColumn("dataset", F.lit(dataset)) for dataset, frame in training.items()
    ))
    global_model = build_estimator(name, SEED, params).fit(pooled)
    for dataset, test in tests.items():
        row, records = score(global_model, test, dataset, "global", GLOBAL)
        metrics.append(row)
        predictions.extend(records)
        write_csv(output / f"{dataset.lower()}-predictions.csv",
                  [record for record in predictions if record["dataset"] == dataset])
    write_csv(output / "comparison.csv", sorted(metrics, key=lambda row: (row["dataset"], row["scope"])))


def evaluate_selected_global(spark, results, output, selection):
    chosen = json.loads(selection.read_text(encoding="utf-8"))
    config = (chosen["model_name"], chosen["trial_id"], chosen["params"], chosen["threshold"])
    assembler = VectorAssembler(inputCols=feature_columns(5), outputCol="features")
    training = []
    for dataset, specialist in SPECIALISTS.items():
        train = spark.table(f"cmapss_features.{dataset.lower()}_w5_h30_train_features")
        check_source(results, dataset, specialist, train)
        training.append(assembler.transform(train).select(LABEL, "features"))
    pooled = reduce(lambda left, right: left.unionByName(right), training)
    model = build_estimator(config[0], SEED, config[2]).fit(pooled)

    output.mkdir(parents=True, exist_ok=False)
    archive = results / "05_evaluations_finales" / "test-final"
    with (archive / "comparison.csv").open(encoding="utf-8-sig", newline="") as stream:
        specialists = {row["dataset"]: row for row in csv.DictReader(stream)
                       if row["scope"] == "specialized"}
    comparison = []
    for dataset in SPECIALISTS:
        test = spark.table(f"cmapss_features.{dataset.lower()}_w5_h30_test_features")
        vectors = assembler.transform(test).select("engine_id", "cycle", "rul", LABEL, "features")
        metrics, predictions = score(model, vectors, dataset, "global", config)
        with (archive / f"{dataset.lower()}-predictions.csv").open(encoding="utf-8-sig", newline="") as stream:
            original = [row for row in csv.DictReader(stream) if row["scope"] == "specialized"]
        keys = ("engine_id", "cycle", "rul", LABEL)
        if {tuple(int(row[key]) for key in keys) for row in original} != {
            tuple(row[key] for key in keys) for row in predictions
        } or len(original) != len(predictions):
            raise ValueError(f"{dataset}: test motors, cycles or labels differ from the specialist archive")
        comparison.extend((specialists[dataset], metrics))
        write_csv(output / f"{dataset.lower()}-predictions.csv", original + predictions)
        print(f"{dataset}: new global evaluated on {len(predictions)} test motors", flush=True)
    write_csv(output / "comparison.csv", comparison)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--global-selection", type=Path, help="Evaluate a frozen pooled model against the archived specialists.")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("cmapss-final-classification")
             .config("spark.sql.shuffle.partitions", "8").enableHiveSupport().getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        if args.global_selection:
            evaluate_selected_global(spark, args.results_dir, args.output_dir, args.global_selection)
        else:
            run(spark, args.results_dir, args.output_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
