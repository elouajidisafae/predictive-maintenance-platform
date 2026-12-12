"""One read-only last-cycle inference for a complete NASA test fleet."""
import json
import math
import sys

from score_trajectories import SparkSession, SIZES, models, score, CLASS, REG


def main(spark, dataset, approach):
    if dataset not in SIZES or approach not in ("A", "B"):
        raise ValueError("Unknown fleet")
    frame = spark.table(f"cmapss_features.{dataset.lower()}_w5_h30_test_features")
    pair = models(spark, dataset if approach == "A" else "GLOBAL")
    rows = sorted(score(frame, dataset, approach, pair), key=lambda r: r.engine_id)
    if [r.engine_id for r in rows] != list(range(1, SIZES[dataset][0] + 1)):
        raise ValueError("Incomplete fleet")
    results = []
    for r in rows:
        if not math.isfinite(r.rul_predicted) or not 0 <= r.probability <= 1:
            raise ValueError("Invalid prediction")
        results.append(dict(r.asDict(), critical=r.probability > r.threshold))
    print("FLEET_RESULT=" + json.dumps(dict(dataset=dataset, approach=approach,
          classification=CLASS, regression=REG, rows=results), allow_nan=False), flush=True)


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Fleet-inference").enableHiveSupport().getOrCreate()
    try:
        main(spark, *sys.argv[1:])
    finally:
        spark.stop()
