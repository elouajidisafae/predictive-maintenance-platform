"""Publish archived w5_h30 validation results only. No fitting or test data."""

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession

from publish_final_to_hive import DATABASE, DATASETS, publish, read_csv


def choice(row):
    return row["model_name"], row["trial_id"], float(row["threshold"])


def load_archives(root):
    tuning, timings = {}, {}
    global_dir = root / "04_validation_globale" / "global-validation"
    splits = {r["dataset"]: r for r in read_csv(global_dir / "splits.csv")}
    thresholds = root / "03_seuils" / "thresholds-20261212-094750"

    def add(row, run, scope, best):
        model, trial, threshold = choice(row)
        dataset = row.get("dataset", "GLOBAL")
        specialized = scope == "specialized"
        training = dataset if specialized else "GLOBAL"
        experiment = f"{run}:{training}:{model}:{trial}"
        key = experiment, dataset, trial, threshold, scope
        if key in tuning:
            raise ValueError(f"Duplicate evaluation: {key}")
        # Global validation used seed 42. Archive names lack an explicit UTC offset.
        seed = int(row["seed"]) if specialized else 42
        prefix = (experiment, dataset, model, True, "after", seed, None)
        counts = tuple(int(row[k]) for k in ("tn", "fp", "fn", "tp"))
        size = (sum(int(s["validation_rows"]) for s in splits.values())
                if dataset == "GLOBAL" else int(splits[dataset]["validation_rows"]))
        scores = tuple(float(row[k]) for k in ("accuracy", "precision", "recall", "f1_score"))
        auc = float(row["roc_auc"]) if row.get("roc_auc") else None
        if sum(counts) != size or min(counts) < 0 or not all(0 <= x <= 1 for x in (*scores, threshold)):
            raise ValueError(f"Invalid validation results: {key}")
        params = json.dumps(json.loads(row["params"]), sort_keys=True)
        tuning[key] = (*prefix, trial, params, "recall", scores[2], best, scope,
                       threshold, *scores, auc, *counts)
        if specialized:
            if seed != 42 or row["feature_tag"] != "w5_h30" or any(
                row[k] != v for k, v in splits[dataset].items()
            ):
                raise ValueError(f"Unexpected validation split: {key}")
            # All thresholds evaluated on the same probabilities share one timing.
            timing = (*prefix, float(row["train_time_sec"]), float(row["prediction_time_sec"]),
                      int(row["train_rows"]), size)
            if timings.setdefault(experiment, timing) != timing:
                raise ValueError(f"Inconsistent timings: {experiment}")

    for dataset in DATASETS:
        folder = thresholds / dataset
        trials = read_csv(folder / "threshold-trials.csv")
        source, = {r["source_run"] for r in trials}
        if not source.startswith(dataset + "-") or Path(source).name != source:
            raise ValueError(f"Invalid source archive: {source}")
        for run, rows, comparison, expected in (
            ("hyperparams-" + source, read_csv(root / "02_hyperparametres" / source / "trials.csv"),
             root / "02_hyperparametres" / source / "comparison.csv", 23),
            (thresholds.name, trials, folder / "threshold-comparison.csv", 68),
        ):
            selected = {choice(r) for r in read_csv(comparison) if r["stage"] == "selected"}
            if len(rows) != expected or len(selected) != 4 or not selected <= set(map(choice, rows)):
                raise ValueError(f"Incomplete archive: {comparison}")
            for row in rows:
                if row["dataset"] != dataset:
                    raise ValueError(f"Unexpected dataset in {run}")
                add(row, run, "specialized", choice(row) in selected)

    finalists = set(map(choice, read_csv(global_dir / "finalists.csv")))
    aggregate = read_csv(global_dir / "threshold-trials.csv")
    details = read_csv(global_dir / "validation-by-dataset.csv")
    if len(aggregate) != 16 or len(details) != 32 or len(finalists) != 4 or not finalists <= set(map(choice, aggregate)):
        raise ValueError("Incomplete global validation")
    for row in aggregate:
        add(row, global_dir.name, "global", choice(row) in finalists)
    for row in details:
        if (row["stage"] == "selected") != (choice(row) in finalists):
            raise ValueError(f"Inconsistent global selection: {choice(row)}")
        add(row, global_dir.name, "global_by_dataset", row["stage"] == "selected")
    if len(tuning) != 412 or len(timings) != 108:
        raise ValueError("Unexpected number of evaluations or timings")
    return {f"{DATABASE}.model_tuning": list(tuning.values()),
            f"{DATABASE}.model_benchmarks": list(timings.values())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", type=Path, required=True)
    records = load_archives(parser.parse_args().results_dir)
    spark = (SparkSession.builder.appName("publish-classification-validation")
             .config("spark.sql.shuffle.partitions", "2").enableHiveSupport().getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        publish(spark, records)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
