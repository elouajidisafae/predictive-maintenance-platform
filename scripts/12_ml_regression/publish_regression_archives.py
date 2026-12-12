"""Publish only the verified historical lot1_v1 CSV files to Hive."""

import argparse
import csv
from collections import Counter
from datetime import datetime
from hashlib import sha256
from pathlib import Path

RUN = "lot1_v1"
FILES = {
    "benchmarks": (64, "C54A997384A483CAB6545904BBEB75927175C9839CC1C0F6A86026E1FFE973D1"),
    "metrics": (64, "D53FD9B44167E184ACA9E7F6DAF6EA37D9CC6DE9E4BA75628DCF37963BC1362F"),
    "predictions": (1414, "DE0A519634D721E44BF689A7ED0AB79FBBC392BFED577EFFB3311535AA46A35D"),
    "tuning": (32, "376BA4F915C1BF176837E258D8FD56ECC6D790A4D2EEC7FBF8A1723F6CAAFF61"),
}
# Training counts from the archived A/B split logs. Predictions cover test motors.
TRAIN = dict(FD001=16342, FD002=43459, FD003=19938, FD004=48885, GLOBAL=127365)
TEST = dict(FD001=100, FD002=259, FD003=100, FD004=248)


def common(r):
    variant = r.get("feature_set", "with_fe")
    exp = ":".join([RUN, r["approach"], variant, r["train_dataset"], r["test_dataset"], r["model"]])
    return dict(experiment_id=exp, dataset=r["test_dataset"], model_name=r["model"],
                feature_engineering=variant == "with_fe", optimization="after", seed=42,
                experiment_date=datetime.fromisoformat(r["run_timestamp"].replace("Z", "+00:00")),
                run_id=r["run_id"], approach=r["approach"], train_dataset=r["train_dataset"])


def load(root):
    result = {}
    timings = {}
    for kind, (count, digest) in FILES.items():
        path = root / f"model_{kind}.csv"
        raw = path.read_bytes()
        if sha256(raw).hexdigest().upper() != digest:
            raise ValueError(f"Unexpected source file: {path}")
        rows = result[kind] = []
        for r in csv.DictReader(raw.decode("utf-8-sig").splitlines()):
            row = common(r)
            exp = row["experiment_id"]
            if kind == "benchmarks":
                timings[exp] = dict(train_time_sec=float(r["train_sec"]),
                                    prediction_time_sec=float(r["total_pred_sec"]))
                row.update(**timings[exp], train_rows=TRAIN[r["train_dataset"]],
                           prediction_rows=TEST[r["test_dataset"]], n_features=int(r["n_features"]),
                           val_pred_sec=float(r["val_pred_sec"]), test_pred_sec=float(r["test_pred_sec"]))
            elif kind == "metrics":
                row.update(**timings[exp], rmse=float(r["test_rmse"]), mae=float(r["test_mae"]),
                           r2=float(r["test_r2"]), is_best_val=r["is_best_val"] == "t")
                row.update({k: float(r[k]) for k in ("val_rmse", "test_mse", "test_nasa", "test_nasa_mean")})
            elif kind == "predictions":
                row.update(engine_id=int(r["engine_id"]), cycle=int(r["cycle"]),
                           rul_actual=float(r["actual_rul"]), rul_predicted=float(r["predicted_rul"]))
                row.update({k: float(r[k]) for k in ("error", "abs_error", "nasa_sample_score")})
            else:
                row.update(trial_id="tuning-summary", params_json=r["selected_params"] or None,
                           metric_name="val_rmse", metric_value=float(r["tuned_val_rmse"]),
                           is_best=r["is_selected"] == "t")
                row.update({k: float(r[k]) for k in (
                    "base_val_rmse", "base_test_rmse", "tuned_test_rmse", "delta_test_rmse",
                    "tuned_test_mae", "tuned_test_r2", "tune_sec", "pred_sec")})
            rows.append(row)
        if len(rows) != count or len({(r["experiment_id"], r.get("engine_id")) for r in rows}) != count:
            raise ValueError(f"{kind}: unexpected volume or duplicate")
    winners = {r["experiment_id"]: TEST[r["dataset"]] for r in result["tuning"] if r["is_best"]}
    if Counter(r["experiment_id"] for r in result["predictions"]) != winners:
        raise ValueError("Predictions do not match selected models")
    return result


def publish(spark, records, verify_only):
    from pyspark.sql import functions as F
    # The entire lot is small. Compare exact multisets, including NULLs and duplicates.
    pending = []
    for kind, rows in records.items():
        name = f"cmapss_ml_regression.model_{kind}"
        schema = spark.table(name).schema
        if set(schema.names) != set(rows[0]):
            raise ValueError(f"{name}: incompatible schema")
        frame = spark.createDataFrame(rows, schema)
        expected = Counter(frame.collect())
        condition = (F.col("run_id") == RUN) | F.col("experiment_id").startswith(RUN + ":")
        existing = Counter(spark.table(name).where(condition).collect())
        if (existing or verify_only) and existing != expected:
            raise ValueError(f"{name}: missing, duplicate or divergent historical data")
        pending.append((name, frame, expected, condition, not existing))
    for name, frame, expected, condition, missing in pending:
        if missing:
            frame.coalesce(1).write.mode("append").insertInto(name)
            if Counter(spark.table(name).where(condition).collect()) != expected:
                raise ValueError(f"{name}: verification after insert failed")
        print(f"{name}: verified={len(expected)} inserted={len(expected) if missing else 0}", flush=True)


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    records = load(args.source)
    spark = (SparkSession.builder.appName("publish-regression-lot1")
             .config("spark.sql.session.timeZone", "UTC").enableHiveSupport().getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        publish(spark, records, args.verify_only)
    finally:
        spark.stop()
