"""Tune C-MAPSS classifiers using temporal training features and engine validation."""

import argparse
import csv
import json
from itertools import product
from pathlib import Path

from pyspark.sql import SparkSession

from check_feature_parity import fingerprint
from train_classifier import (
    BASELINE_PARAMS, THRESHOLD, build_estimator, fit_and_evaluate, prepared_vectors,
)

GRIDS = {
    "logistic_regression": [
        {"maxIter": 100, "regParam": reg, "elasticNetParam": mix}
        for reg, mix in ((0, 0), (0.01, 0), (0.01, 0.5), (0.1, 0), (0.1, 0.5), (0.1, 1))
    ],
    "decision_tree": [
        {"maxDepth": depth, "minInstancesPerNode": minimum}
        for depth, minimum in product((5, 10), (1, 5))
    ],
    "random_forest": [
        {"numTrees": trees, "maxDepth": depth, "featureSubsetStrategy": "sqrt"}
        for trees, depth in product((50, 100), (5, 10))
    ],
    "gbt": [
        {"maxIter": iterations, "maxDepth": depth, "stepSize": step}
        for iterations, depth, step in product((20, 50), (3, 5), (0.05, 0.1))
    ],
}
PRECISION_DROP = 0.05
F1_DROP = 0.02


# Counts and ordered key/label signatures from the validated comparison logs.
EXPECTED = {
    "FD001": (20631, 80, 20, "34517bf81fdf8ba50b384bff298a41517927c3458c5e5159ad7180c2791557f3",
              "4efae2f9be4f498da36fb0f258890d3b8bdc94c1deea0f452afe3420a29d8051"),
    "FD002": (53759, 208, 52, "23ac20a22b3d15c130ac51d8139f124d07394478d024a31e17907eb841c11cab",
              "b2cfdb9e321d6aa5276f4dc7815d53d9b59fb66ef9c01e5703bc1588ef1f8ea3"),
    "FD003": (24720, 80, 20, "c4798e9537445ba3fe20357517899dac1dbac8e647ef3ff8a8cab8daf9ba8cce",
              "8e1310212823f2f1b1c5fe7b1ff2dc6af8eddea179e51a7be67303b9d4e68c14"),
    "FD004": (61249, 199, 50, "a37fb2d6fb8b0beea0e1eb9f21cfd37e5e0bd68f1ee035252d06474d14c66f56",
              "46b723050e8feed6f7ab2bc28450ec04d37fd25d89d03ada9d3bbd95153fc9c6"),
}


def candidates(model_name):
    baseline = BASELINE_PARAMS[model_name]
    yield baseline, True, baseline in GRIDS[model_name]
    for params in GRIDS[model_name]:
        if params != baseline:
            yield params, False, True


def write_csv(path, rows):
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)


def run(spark, args):
    trials = []
    comparison = []
    table = f"cmapss_features.{args.dataset.lower()}_{args.feature_tag}_train_features"
    source = fingerprint(spark.table(table))
    with (args.output_dir / "input-fingerprint.json").open("w", encoding="utf-8") as stream:
        json.dump(source, stream, indent=2)
        stream.write("\n")
    with prepared_vectors(spark, args) as (train, validation, metadata):
        observed = (
            source["rows"], metadata["train_engines"], metadata["validation_engines"],
            metadata["train_sha256"], metadata["validation_sha256"],
        )
        if observed != EXPECTED[args.dataset] or metadata["feature_count"] != 171:
            raise ValueError(f"{args.dataset}: expected {EXPECTED[args.dataset]}, got {observed}; "
                             f"feature count: {metadata['feature_count']}")
        for name in GRIDS:
            model_trials = []
            for params, is_baseline, in_grid in candidates(name):
                print(f"Training {name} {params}", flush=True)
                metrics = fit_and_evaluate(
                    build_estimator(name, args.seed, params), train, validation,
                    metadata["validation_rows"], fixed_threshold=True,
                )
                row = {
                    "dataset": args.dataset, "model_name": name, "feature_set": args.feature_set,
                    "feature_tag": args.feature_tag, "seed": args.seed, "threshold": THRESHOLD,
                    "trial_id": f"{name}-{len(model_trials) + 1:02d}",
                    "params": json.dumps(params, sort_keys=True),
                    "is_baseline": is_baseline, "in_grid": in_grid,
                    **metadata, **metrics,
                }
                model_trials.append(row)
                trials.append(row)
                write_csv(args.output_dir / "trials.csv", trials)

            baseline = model_trials[0]
            eligible = [
                trial for trial in model_trials
                if trial["precision"] >= baseline["precision"] - PRECISION_DROP - 1e-12
                and trial["f1_score"] >= baseline["f1_score"] - F1_DROP - 1e-12
            ]
            selected = max(eligible, key=lambda row: (row["recall"], row["f1_score"], row["precision"]))
            comparison.extend((
                {"stage": "baseline", **baseline},
                {"stage": "selected", **selected},
            ))
            write_csv(args.output_dir / "comparison.csv", comparison)
            print(f"{name}: {baseline['trial_id']} -> {selected['trial_id']}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", choices=EXPECTED, default="FD001")
    parser.add_argument("--feature-tag", choices=("w5_h30",), default="w5_h30")
    parser.add_argument("--seed", type=int, choices=(42,), default=42)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    args.window = 5
    args.feature_set = "temporal"
    args.output_dir.mkdir(parents=True, exist_ok=False)

    spark = (
        SparkSession.builder.appName(f"cmapss-classification-tuning-{args.dataset.lower()}")
        .config("spark.sql.shuffle.partitions", "8")
        .enableHiveSupport().getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        run(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
