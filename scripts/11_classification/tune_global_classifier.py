"""Compare four fixed classifier configurations on pooled C-MAPSS validation."""

import argparse
import csv
import json
from contextlib import ExitStack
from functools import reduce
from pathlib import Path
from types import SimpleNamespace

from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from check_feature_parity import fingerprint
from train_classifier import LABEL, build_estimator, prepared_vectors
from tune_classifiers import EXPECTED, write_csv
from tune_thresholds import select_threshold, threshold_trials

THRESHOLDS = (0.25, 0.35, 0.40, 0.50)
RUNS = {
    "FD001": "FD001-20261212-003217",
    "FD002": "FD002-20261212-001527",
    "FD003": "FD003-20261212-001527",
    "FD004": "FD004-20261212-001527",
}


def union(frames):
    return reduce(lambda left, right: left.unionByName(right), frames)


def rank(row):
    return row["recall"], row["f1_score"], row["precision"]


def configurations(results):
    with (results / "02_hyperparametres" / RUNS["FD002"] / "comparison.csv").open(encoding="utf-8-sig", newline="") as stream:
        selected = {row["model_name"]: row for row in csv.DictReader(stream) if row["stage"] == "selected"}
    expected = {
        "logistic_regression": "logistic_regression-01",
        "decision_tree": "decision_tree-04",
        "random_forest": "random_forest-03",
        "gbt": "gbt-08",
    }
    if {name: row["trial_id"] for name, row in selected.items()} != expected:
        raise ValueError("FD002 configurations differ from the validated protocol")
    return selected


def run(spark, results, output):
    configs = configurations(results)
    output.mkdir(parents=True, exist_ok=False)
    trials, final, per_dataset, splits = [], [], [], []
    with ExitStack() as stack:
        train_frames, val_frames = [], []
        for dataset, run_name in RUNS.items():
            args = SimpleNamespace(dataset=dataset, feature_tag="w5_h30", window=5, feature_set="temporal", seed=42)
            table = f"cmapss_features.{dataset.lower()}_w5_h30_train_features"
            expected = json.loads((results / "02_hyperparametres" / run_name / "input-fingerprint.json").read_text(encoding="utf-8"))
            if fingerprint(spark.table(table)) != expected:
                raise ValueError(f"{dataset}: input fingerprint differs from the archived training data")
            train, validation, metadata = stack.enter_context(prepared_vectors(spark, args))
            checks = (metadata["train_rows"] + metadata["validation_rows"], metadata["train_engines"],
                      metadata["validation_engines"], metadata["train_sha256"], metadata["validation_sha256"])
            if checks != EXPECTED[dataset] or metadata["feature_count"] != 171:
                raise ValueError(f"{dataset}: validation split differs from the archived search")
            splits.append({"dataset": dataset, **metadata})
            train_frames.append(train)
            val_frames.append(validation.withColumn("dataset", F.lit(dataset)))
        write_csv(output / "splits.csv", splits)
        training, validation = union(train_frames), union(val_frames)
        expected_rows = sum(row["validation_rows"] for row in splits)
        for name, config in configs.items():
            ident = {"model_name": name, "trial_id": config["trial_id"], "params": config["params"]}
            print(f"Training pooled {name}", flush=True)
            fitted = build_estimator(name, 42, json.loads(config["params"])).fit(training)
            rows = fitted.transform(validation).select(
                "dataset", LABEL, vector_to_array("probability")[1],
            ).collect()
            if len(rows) != expected_rows:
                raise ValueError("Unexpected number of validation probabilities")
            details = [{**ident, **row} for row in threshold_trials(
                [(label, score) for _, label, score in rows], THRESHOLDS,
            )]
            reference, selected = select_threshold(details)
            breakdown = []
            for dataset in RUNS:
                scores = [(label, score) for key, label, score in rows if key == dataset]
                for stage, threshold in (("baseline", reference["threshold"]), ("selected", selected["threshold"])):
                    metrics, = threshold_trials(scores, (threshold,))
                    breakdown.append({**ident, "dataset": dataset, "stage": stage, **metrics})
            trials.extend(details)
            per_dataset.extend(breakdown)
            final.append({**selected, "macro_recall": sum(
                row["recall"] for row in breakdown if row["stage"] == "selected"
            ) / len(RUNS)})
            write_csv(output / "threshold-trials.csv", trials)
            write_csv(output / "validation-by-dataset.csv", per_dataset)
            print(f"{name}: threshold={selected['threshold']}, recall={selected['recall']:.4f}", flush=True)
    final.sort(key=rank, reverse=True)
    write_csv(output / "finalists.csv", final)
    best = final[0]
    frozen = {key: best[key] for key in ("model_name", "trial_id", "threshold")}
    frozen["params"] = json.loads(best["params"])
    (output / "selected-model.json").write_text(json.dumps(frozen, indent=2) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("cmapss-pooled-validation")
             .config("spark.sql.shuffle.partitions", "8").enableHiveSupport().getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        run(spark, args.results_dir, args.output_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
