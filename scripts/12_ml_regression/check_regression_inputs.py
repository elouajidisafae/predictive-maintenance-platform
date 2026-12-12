"""Read-only checks for lot1_v1. Never fit a model or write a table."""

import csv
import json
import math
import sys
from functools import reduce
from pathlib import Path

import numpy
from pyspark.sql import SparkSession, Window, functions as F

scripts = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(scripts / name) for name in ("12_ml_regression", "11_classification")]
from train_regression import prepare_split, resolve_feature_columns
from tune_regression import build_tuned_pipeline
from check_feature_parity import FEATURES, fingerprint

ROOT = Path("/opt/results")
LOT = ROOT / "regression/lot1_v1"


def check_split(frame, keys, label, log):
    train, val = prepare_split(frame, keys, label)
    counts = [(part.select(*keys).distinct().count(), part.count()) for part in (train, val)]
    message = (f"{label} split (seed=42, keys={keys}): train={counts[0][0]} engines "
               f"({counts[0][1]} rows), val={counts[1][0]} engines ({counts[1][1]} rows), overlap=0")
    if message not in log.splitlines():
        raise ValueError(f"Partition counts differ from archive: {message}")


def check(spark):
    print("Spark", spark.version, "NumPy", numpy.__version__, flush=True)
    winners = json.loads((LOT / "winning_models_summary.json").read_text())["winning_models"]
    for winner in winners:
        build_tuned_pipeline(winner["model"], FEATURES, winner["best_params"])
    print("Five pipelines constructed without fitting", flush=True)
    logs = {k: (LOT / f"logs/approach_{k}_eval.log").read_text(encoding="utf-16") for k in "AB"}
    with (LOT / "model_predictions.csv").open(encoding="utf-8-sig", newline="") as stream:
        predictions = list(csv.DictReader(stream))
    pooled = []
    for ds in ("FD001", "FD002", "FD003", "FD004"):
        prefix = f"cmapss_features.{ds.lower()}_w5_h30"
        train = spark.table(prefix + "_train_features")
        test = spark.table(prefix + "_test_features")
        for frame in (train, test):
            if resolve_feature_columns(frame.columns) != FEATURES:
                raise ValueError(f"{ds}: feature names or order differ")
        source, = (ROOT / "classification" / "02_hyperparametres").glob(f"{ds}-*/input-fingerprint.json")
        if fingerprint(train) != json.loads(source.read_text()):
            raise ValueError(f"{ds}: training input differs from local reference")
        end = F.max("cycle").over(Window.partitionBy("engine_id"))
        expected = F.col("last_cycle") - F.col("cycle")
        invalid = train.withColumn("last_cycle", end).where(
            ~F.col("rul").eqNullSafe(expected) |
            ~F.col("failure_risk").eqNullSafe((expected <= 30).cast("int")))
        if invalid.take(1):
            raise ValueError(f"{ds}: invalid RUL or label")
        actual = []
        for row in test.collect():
            if not all(math.isfinite(row[c]) for c in FEATURES):
                raise ValueError(f"{ds}: invalid test features")
            actual.append((row.engine_id, row.cycle, row.rul))
        for scope in logs:
            archived = [(int(r["engine_id"]), int(r["cycle"]), float(r["actual_rul"]))
                        for r in predictions if r["test_dataset"] == ds and r["approach"] == scope]
            if sorted(actual) != sorted(archived):
                raise ValueError(f"{ds}: test keys or RUL differ from {scope}")
        keys = train.select("engine_id", "cycle")
        check_split(keys, ("engine_id",), f"ApproachA/{ds}", logs["A"])
        pooled.append(keys.withColumn("dataset", F.lit(ds)))
        print(ds, "local fingerprint, RUL, test and split OK", flush=True)
    check_split(reduce(lambda a, b: a.unionByName(b), pooled),
                ("dataset", "engine_id"), "ApproachB/GLOBAL", logs["B"])
    print("lot1_v1 input checks passed", flush=True)


if __name__ == "__main__":
    spark = (SparkSession.builder.appName("check-regression-inputs")
             .config("spark.sql.shuffle.partitions", "8").enableHiveSupport().getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        check(spark)
    finally:
        spark.stop()
