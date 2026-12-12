"""Publish final classification metrics and predictions to the existing Hive tables."""

import argparse
import csv
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

DATASETS = {"FD001": 100, "FD002": 259, "FD003": 100, "FD004": 248}
SCOPES = {"specialized", "global"}
DATABASE = "cmapss_ml_classification"


def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def load_results(source, run_id, timestamp):
    metrics = {}
    predictions = []
    for row in read_csv(source / "comparison.csv"):
        key = (row["dataset"], row["scope"])
        if key in metrics:
            raise ValueError(f"Duplicate metric row: {key}")
        metrics[key] = row
    if metrics.keys() != {(dataset, scope) for dataset in DATASETS for scope in SCOPES}:
        raise ValueError("Expected one comparison row per dataset and scope")

    metric_records = []
    for dataset, count in DATASETS.items():
        rows = read_csv(source / f"{dataset.lower()}-predictions.csv")
        ids_by_scope = []
        for scope in sorted(SCOPES):
            row = metrics[dataset, scope]
            prefix = (f"{run_id}:{dataset}:{scope}", dataset, row["model_name"], True,
                      "after", int(row["seed"]), timestamp)
            group = [item for item in rows if item["scope"] == scope]
            ids = {int(item["engine_id"]) for item in group}
            if len(group) != count or len(ids) != count or int(row["test_engines"]) != count:
                raise ValueError(f"{dataset} {scope}: unexpected test motor count")
            ids_by_scope.append(ids)
            counts = dict.fromkeys(((0, 0), (0, 1), (1, 0), (1, 1)), 0)
            for item in group:
                actual, predicted = int(item["failure_risk"]), int(float(item["prediction"]))
                probability = float(item["risk_probability"])
                if (item["dataset"], item["model_name"], item["seed"], item["threshold"]) != (
                    dataset, row["model_name"], row["seed"], row["threshold"]
                ) or not 0 <= probability <= 1 or predicted != int(probability > float(row["threshold"])):
                    raise ValueError(f"{dataset} {scope}: inconsistent prediction")
                counts[actual, predicted] += 1
                predictions.append((*prefix, int(item["engine_id"]), int(item["cycle"]),
                                    actual, predicted, probability))
            if tuple(counts.values()) != tuple(int(row[k]) for k in ("tn", "fp", "fn", "tp")):
                raise ValueError(f"{dataset} {scope}: confusion matrix differs from predictions")
            metric_records.append((*prefix, None, None, *(float(row[k]) for k in (
                "accuracy", "precision", "recall", "f1_score", "roc_auc",
            ))))
        if len(rows) != 2 * count or ids_by_scope[0] != ids_by_scope[1]:
            raise ValueError(f"{dataset}: scopes do not share the same test engines")
    return metric_records, predictions


def same_rows(actual, expected):
    return not actual.exceptAll(expected).take(1) and not expected.exceptAll(actual).take(1)


def publish(spark, records):
    """Preflight both tables before appending any missing complete experiment."""
    pending = []
    for table, rows in records.items():
        target = spark.table(table)
        frame = spark.createDataFrame(rows, target.schema)
        ids = sorted({row[0] for row in rows})
        existing = target.where(F.col("experiment_id").isin(ids))
        present = [row.experiment_id for row in existing.select("experiment_id").distinct().collect()]
        if present and not same_rows(existing, frame.where(F.col("experiment_id").isin(present))):
            raise ValueError(f"{table}: existing experiments differ from the expected results")
        pending.append((table, frame, ids, sorted(set(ids) - set(present))))

    for table, frame, ids, missing in pending:
        if missing:
            frame.where(F.col("experiment_id").isin(missing)).write.insertInto(table)
        actual = spark.table(table).where(F.col("experiment_id").isin(ids))
        if not same_rows(actual, frame):
            raise ValueError(f"{table}: verification after write failed")
        print(f"{table}: {actual.count()} verified rows ({len(missing)} new experiments)")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--experiment-date", type=datetime.fromisoformat, required=True)
    args = parser.parse_args()
    if args.experiment_date.utcoffset() is None:
        parser.error("--experiment-date must include a time zone, for example 2026-12-12T10:11:00Z")
    metrics, predictions = load_results(args.source, args.run_id, args.experiment_date)
    spark = (SparkSession.builder.appName("publish-final-classification")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8").enableHiveSupport().getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        publish(spark, {f"{DATABASE}.model_metrics": metrics, f"{DATABASE}.model_predictions": predictions})
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
