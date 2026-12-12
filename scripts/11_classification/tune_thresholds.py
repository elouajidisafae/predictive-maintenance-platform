"""Select classification thresholds on validation for frozen C-MAPSS models."""

import argparse
import csv
import json
from bisect import bisect_right
from math import isfinite
from pathlib import Path
from time import perf_counter

from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession

from check_feature_parity import fingerprint
from train_classifier import LABEL, MODELS, THRESHOLD, build_estimator, prepared_vectors
from tune_classifiers import EXPECTED, F1_DROP, PRECISION_DROP, write_csv

THRESHOLDS = tuple(step / 100 for step in range(10, 91, 5))


def threshold_trials(scores, thresholds=THRESHOLDS):
    if any(score is None or not isfinite(score) or not 0 <= score <= 1 for _, score in scores):
        raise ValueError("Invalid validation probability")
    positive = sorted(score for label, score in scores if label == 1)
    negative = sorted(score for label, score in scores if label == 0)
    if not positive or not negative or len(positive) + len(negative) != len(scores):
        raise ValueError("Expected both binary labels in validation")
    for threshold in thresholds:
        fn = bisect_right(positive, threshold)
        tn = bisect_right(negative, threshold)
        tp, fp = len(positive) - fn, len(negative) - tn
        yield {
            "threshold": threshold, "tn": tn, "fp": fp, "fn": fn, "tp": tp,
            "recall": tp / len(positive),
            "precision": tp / (tp + fp) if tp + fp else 0.0,
            "f1_score": 2 * tp / (2 * tp + fp + fn),
            "accuracy": (tp + tn) / len(scores),
        }


def select_threshold(trials):
    reference = next(row for row in trials if row["threshold"] == THRESHOLD)
    eligible = [
        row for row in trials
        if row["precision"] >= reference["precision"] - PRECISION_DROP - 1e-12
        and row["f1_score"] >= reference["f1_score"] - F1_DROP - 1e-12
    ]
    best = max(eligible, key=lambda row: (
        row["recall"], row["f1_score"], row["precision"],
        -round(abs(row["threshold"] - THRESHOLD), 10), row["threshold"],
    ))
    return reference, best


def run(spark, args):
    with (args.run_dir / "comparison.csv").open(encoding="utf-8-sig", newline="") as stream:
        frozen = [row for row in csv.DictReader(stream) if row["stage"] == "selected"]
    if (sorted(row["model_name"] for row in frozen) != sorted(MODELS)
            or {(row["dataset"], row["feature_set"], row["feature_tag"], row["seed"], row["threshold"])
                for row in frozen} != {(args.dataset, "temporal", "w5_h30", "42", str(THRESHOLD))}):
        raise ValueError("Expected four selected models from the temporal hyperparameter search")

    table = f"cmapss_features.{args.dataset.lower()}_w5_h30_train_features"
    expected = json.loads((args.run_dir / "input-fingerprint.json").read_text(encoding="utf-8"))
    actual = fingerprint(spark.table(table))
    if actual != expected:
        changed = [name for name, digest in actual["columns"].items()
                   if expected["columns"].get(name) != digest]
        raise ValueError(f"{table}: input fingerprint differs; changed columns: {changed}; "
                         f"keys match: {actual['keys_sha256'] == expected['keys_sha256']}")
    args.output_dir.mkdir(parents=True, exist_ok=False)
    trials, comparison = [], []
    with prepared_vectors(spark, args) as (train, validation, metadata):
        for row in frozen:
            if any(row.get(name) != str(value) for name, value in metadata.items()):
                raise ValueError("Validation split differs from the hyperparameter search")
        for row in frozen:
            name = row["model_name"]
            print(f"Scoring {args.dataset} {name} ({row['trial_id']})", flush=True)
            start = perf_counter()
            model = build_estimator(name, args.seed, json.loads(row["params"])).fit(train)
            train_time = perf_counter() - start
            start = perf_counter()
            scores = model.transform(validation).select(
                LABEL, vector_to_array("probability")[1].alias("risk_probability"),
            ).collect()
            prediction_time = perf_counter() - start
            if len(scores) != metadata["validation_rows"]:
                raise ValueError("Prediction count differs from validation row count")
            details = [{
                "dataset": args.dataset, "model_name": name, "trial_id": row["trial_id"],
                "params": row["params"], "source_run": args.run_dir.name, "seed": args.seed,
                "feature_tag": args.feature_tag, **metadata, "train_time_sec": train_time,
                "prediction_time_sec": prediction_time, **metrics,
            } for metrics in threshold_trials(scores)]
            reference, best = select_threshold(details)
            if any(reference[key] != int(row[key]) for key in ("tn", "fp", "fn", "tp")):
                print(f"{args.dataset} {name}: recomputed 0.5 matrix differs from the archived one; "
                      "thresholds use the recomputed reference.", flush=True)
            trials.extend(details)
            comparison.extend(({"stage": "baseline", **reference}, {"stage": "selected", **best}))
            write_csv(args.output_dir / "threshold-trials.csv", trials)
            write_csv(args.output_dir / "threshold-comparison.csv", comparison)
            print(f"{args.dataset} {name}: {THRESHOLD:.2f} -> {best['threshold']:.2f}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True, choices=EXPECTED)
    parser.add_argument("--run-dir", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    args = parser.parse_args()
    args.seed, args.window, args.feature_tag, args.feature_set = 42, 5, "w5_h30", "temporal"
    spark = (SparkSession.builder.appName(f"threshold-tuning-{args.dataset.lower()}")
             .config("spark.sql.shuffle.partitions", "8").enableHiveSupport().getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        run(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
