"""Persist Lot 1 regression metrics, benchmarks, tuning, and best-model predictions to Hive."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS_DIR / "04_exploration"))
sys.path.insert(0, str(SCRIPTS_DIR / "10_feature_engineering"))
sys.path.insert(0, str(SCRIPTS_DIR / "12_ml_regression"))

from train_regression import (
    LABEL_COL,
    load_feature_tables,
    prepare_split,
    resolve_feature_columns,
)
from tune_regression import build_tuned_pipeline
from validate_fd001 import DATASETS

REGRESSION_DATABASE = "cmapss_ml_regression"
REGRESSION_ROOT = "hdfs://namenode:8020/data/ml/regression"
DEFAULT_RUN_ID = "lot1_v1"

WIN_PATTERN = re.compile(
    r"^Approach\s+([AB])\s+\((\w+)\):\s+best_model=(\w+)\s+"
    r"Val_RMSE=([\d.]+)\s+\(baseline=([\d.]+)\)\s+params=(\{.*\})$"
)


def resolve_default_log_dir():
    """Return /opt/project/root inside Docker if mounted, else repository root."""
    docker_root = Path("/opt/project/root")
    if docker_root.exists():
        return docker_root
    return Path(__file__).resolve().parents[2]


def parse_eval_log(path, run_id, run_ts):
    """Parse Sub-task 3 metrics and Sub-task 6 benchmarks from an eval log."""
    if not path.exists():
        raise ValueError(f"Missing evaluation log file: {path}")

    metrics_rows = []
    benchmark_rows = []
    section = None

    with path.open(encoding="utf-16") as handle:
        for raw_line in handle:
            line = raw_line.strip()
            if line.startswith("=== Sub-task 3:"):
                section = "metrics"
                continue
            if line.startswith("=== Sub-task 6:"):
                section = "benchmarks"
                continue
            if line.startswith("=== Sub-task "):
                section = None
                continue
            if not line or line.startswith(("FeatSet", "---", "App")):
                continue

            parts = line.split()
            if section == "metrics" and len(parts) == 12 and parts[0] in ("with_fe", "without_fe"):
                metrics_rows.append(
                    {
                        "run_id": run_id,
                        "run_timestamp": run_ts,
                        "feature_set": parts[0],
                        "approach": parts[1],
                        "train_dataset": parts[2],
                        "test_dataset": parts[3],
                        "model": parts[4],
                        "val_rmse": float(parts[5]),
                        "test_rmse": float(parts[6]),
                        "test_mae": float(parts[7]),
                        "test_mse": float(parts[8]),
                        "test_r2": float(parts[9]),
                        "test_nasa": float(parts[10]),
                        "test_nasa_mean": float(parts[11]),
                    }
                )
            elif (
                section == "benchmarks"
                and len(parts) == 9
                and parts[0] in ("with_fe", "without_fe")
                and parts[1].isdigit()
            ):
                val_pred = float(parts[7])
                test_pred = float(parts[8])
                benchmark_rows.append(
                    {
                        "run_id": run_id,
                        "run_timestamp": run_ts,
                        "feature_set": parts[0],
                        "n_features": int(parts[1]),
                        "approach": parts[2],
                        "train_dataset": parts[3],
                        "test_dataset": parts[4],
                        "model": parts[5],
                        "train_sec": float(parts[6]),
                        "val_pred_sec": val_pred,
                        "test_pred_sec": test_pred,
                        "total_pred_sec": val_pred + test_pred,
                    }
                )

    return metrics_rows, benchmark_rows


def parse_tuning_log(path, run_id, run_ts):
    """Parse selected best models and before/after tuning table from a tuning log."""
    if not path.exists():
        raise ValueError(f"Missing tuning log file: {path}")

    winners = {}
    tuning_rows = []
    section = None

    with path.open(encoding="utf-16") as handle:
        for raw_line in handle:
            line = raw_line.strip()
            if line.startswith("=== Validation Selection After Tuning"):
                section = "winners"
                continue
            if line.startswith("=== Before vs After Tuning Summary"):
                section = "summary"
                continue
            if not line or line.startswith(("App ", "---")):
                continue

            if section == "winners":
                match = WIN_PATTERN.match(line)
                if match:
                    approach, train_ds, model, _, _, params_str = match.groups()
                    winners[(approach, train_ds)] = {
                        "approach": approach,
                        "train_dataset": train_ds,
                        "model": model,
                        "params": json.loads(params_str),
                        "params_json": params_str,
                    }
            elif section == "summary":
                parts = line.split()
                if len(parts) == 13 and parts[0] in ("A", "B"):
                    win = winners.get((parts[0], parts[1]))
                    is_selected = bool(win and win["model"] == parts[3])
                    tuning_rows.append(
                        {
                            "run_id": run_id,
                            "run_timestamp": run_ts,
                            "approach": parts[0],
                            "train_dataset": parts[1],
                            "test_dataset": parts[2],
                            "model": parts[3],
                            "base_val_rmse": float(parts[4]),
                            "tuned_val_rmse": float(parts[5]),
                            "base_test_rmse": float(parts[6]),
                            "tuned_test_rmse": float(parts[7]),
                            "delta_test_rmse": float(parts[8]),
                            "tuned_test_mae": float(parts[9]),
                            "tuned_test_r2": float(parts[10]),
                            "tune_sec": float(parts[11]),
                            "pred_sec": float(parts[12]),
                            "is_selected": is_selected,
                            "selected_params": win["params_json"] if is_selected else None,
                        }
                    )

    return winners, tuning_rows


def mark_best_metrics(metrics_rows):
    """Flag the best model per (feature_set, approach, train_dataset, test_dataset) by Val_RMSE."""
    best_val = {}
    for row in metrics_rows:
        key = (row["feature_set"], row["approach"], row["train_dataset"], row["test_dataset"])
        if key not in best_val or row["val_rmse"] < best_val[key]:
            best_val[key] = row["val_rmse"]
    for row in metrics_rows:
        key = (row["feature_set"], row["approach"], row["train_dataset"], row["test_dataset"])
        row["is_best_val"] = abs(row["val_rmse"] - best_val[key]) < 1e-9


def generate_best_model_predictions(spark, winners, feature_cols, run_id, run_ts):
    """Retrain only the 5 winning Lot 1 models with optimal hyperparameters and predict test sets."""
    all_names = list(DATASETS.keys())
    tables = load_feature_tables(spark, all_names)
    prediction_dfs = []

    def format_preds(preds_df, approach, train_ds, test_ds, model_name):
        diff = F.col("prediction") - F.col(LABEL_COL)
        nasa_sample = F.when(diff < 0.0, F.exp(-diff / 13.0) - 1.0).otherwise(
            F.exp(diff / 10.0) - 1.0
        )
        return preds_df.select(
            F.lit(run_id).alias("run_id"),
            F.lit(run_ts).alias("run_timestamp"),
            F.lit(approach).alias("approach"),
            F.lit("with_fe").alias("feature_set"),
            F.lit(train_ds).alias("train_dataset"),
            F.lit(test_ds).alias("test_dataset"),
            F.lit(model_name).alias("model"),
            F.col("engine_id").cast("int").alias("engine_id"),
            F.col("cycle").cast("int").alias("cycle"),
            F.col(LABEL_COL).cast("double").alias("actual_rul"),
            F.col("prediction").cast("double").alias("predicted_rul"),
            diff.cast("double").alias("error"),
            F.abs(diff).cast("double").alias("abs_error"),
            nasa_sample.cast("double").alias("nasa_sample_score"),
        )

    # Approach A: 4 winning models (FD001..FD004)
    for name in all_names:
        win = winners.get(("A", name))
        if not win:
            raise ValueError(f"Missing winning model for Approach A ({name}) in tuning log")
        train_split, _ = prepare_split(tables[name]["train"], ("engine_id",), f"ApproachA/{name}")
        train_split.cache()
        test_df = tables[name]["test"].cache()
        try:
            pipeline = build_tuned_pipeline(win["model"], feature_cols, win["params"])
            fitted = pipeline.fit(train_split)
            preds = fitted.transform(test_df)
            prediction_dfs.append(format_preds(preds, "A", name, name, win["model"]))
        finally:
            train_split.unpersist()
            test_df.unpersist()

    # Approach B: 1 winning model (GLOBAL) evaluated on all 4 test sets
    win_b = winners.get(("B", "GLOBAL"))
    if not win_b:
        raise ValueError("Missing winning model for Approach B (GLOBAL) in tuning log")
    global_train = None
    for name in all_names:
        df = tables[name]["train"].withColumn("dataset", F.lit(name))
        global_train = df if global_train is None else global_train.unionByName(df)

    train_split, _ = prepare_split(global_train, ("dataset", "engine_id"), "ApproachB/GLOBAL")
    train_split.cache()
    try:
        pipeline = build_tuned_pipeline(win_b["model"], feature_cols, win_b["params"])
        fitted = pipeline.fit(train_split)
        for name in all_names:
            test_df = tables[name]["test"].cache()
            try:
                preds = fitted.transform(test_df)
                prediction_dfs.append(format_preds(preds, "B", "GLOBAL", name, win_b["model"]))
            finally:
                test_df.unpersist()
    finally:
        train_split.unpersist()

    combined = prediction_dfs[0]
    for df in prediction_dfs[1:]:
        combined = combined.unionByName(df)
    return combined


def check_hdfs_write_access(spark, hdfs_dir):
    """Verify target HDFS directory exists and is writable by spark."""
    if not hdfs_dir.startswith(REGRESSION_ROOT):
        raise ValueError(f"Refusing to write outside {REGRESSION_ROOT}: {hdfs_dir}")
    conf = spark._jsc.hadoopConfiguration()
    path = spark._jvm.org.apache.hadoop.fs.Path(hdfs_dir)
    fs = path.getFileSystem(conf)
    if not fs.exists(path):
        raise ValueError(
            f"HDFS directory {hdfs_dir} does not exist. Create it and chown spark first."
        )
    fs_action = spark._jvm.org.apache.hadoop.fs.permission.FsAction.WRITE
    try:
        fs.access(path, fs_action)
    except Exception as error:
        raise ValueError(f"HDFS write permission denied on {hdfs_dir}: {error}") from error


def table_exists(spark, full_table_name):
    """Return True if the Hive table exists."""
    db_name, tbl_name = full_table_name.split(".", 1)
    return spark.catalog.tableExists(tbl_name, db_name)


def safe_write_hive_table(spark, df, table_name, run_id, if_exists):
    """Safely write Parquet Hive table with run_id deduplication and read-back verification."""
    full_table = f"{REGRESSION_DATABASE}.{table_name}"
    location = f"{REGRESSION_ROOT}/{table_name}"
    columns = ", ".join(
        f"`{field.name}` {field.dataType.simpleString()}" for field in df.schema.fields
    )
    spark.sql(f"CREATE TABLE IF NOT EXISTS {full_table} ({columns}) USING PARQUET LOCATION '{location}'")

    metadata = {
        row.col_name: row.data_type
        for row in spark.sql(f"DESCRIBE TABLE EXTENDED {full_table}").collect()
    }
    if metadata.get("Location") != location or metadata.get("Provider", "").lower() != "parquet":
        raise ValueError(f"{full_table}: expected Parquet at {location}, found {metadata}")

    new_count = df.count()
    existing_df = spark.table(full_table)
    existing_has_run = existing_df.where(F.col("run_id") == run_id).limit(1).count() > 0

    if if_exists == "skip" and existing_has_run:
        print(f"{full_table}: run_id={run_id!r} already exists; skipping write.")
        return

    if if_exists == "replace-run":
        preserved = existing_df.where(F.col("run_id") != run_id).collect()
        if preserved:
            preserved_df = spark.createDataFrame(preserved, schema=df.schema)
            to_write = preserved_df.unionByName(df)
        else:
            to_write = df
        to_write.write.mode("overwrite").insertInto(full_table)
    else:
        df.write.mode("overwrite").insertInto(full_table)

    read_back = spark.table(full_table)
    written_for_run = read_back.where(F.col("run_id") == run_id).count()
    if written_for_run != new_count:
        raise ValueError(
            f"{full_table}: read-back count mismatch for run_id={run_id!r} "
            f"({written_for_run}/{new_count})"
        )
    print(f"{full_table}: {written_for_run} rows for run_id={run_id!r} verified (total={read_back.count()}).")


METRICS_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("run_timestamp", StringType(), False),
        StructField("feature_set", StringType(), False),
        StructField("approach", StringType(), False),
        StructField("train_dataset", StringType(), False),
        StructField("test_dataset", StringType(), False),
        StructField("model", StringType(), False),
        StructField("val_rmse", DoubleType(), False),
        StructField("test_rmse", DoubleType(), False),
        StructField("test_mae", DoubleType(), False),
        StructField("test_mse", DoubleType(), False),
        StructField("test_r2", DoubleType(), False),
        StructField("test_nasa", DoubleType(), False),
        StructField("test_nasa_mean", DoubleType(), False),
        StructField("is_best_val", BooleanType(), False),
    ]
)

BENCHMARKS_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("run_timestamp", StringType(), False),
        StructField("feature_set", StringType(), False),
        StructField("n_features", IntegerType(), False),
        StructField("approach", StringType(), False),
        StructField("train_dataset", StringType(), False),
        StructField("test_dataset", StringType(), False),
        StructField("model", StringType(), False),
        StructField("train_sec", DoubleType(), False),
        StructField("val_pred_sec", DoubleType(), False),
        StructField("test_pred_sec", DoubleType(), False),
        StructField("total_pred_sec", DoubleType(), False),
    ]
)

TUNING_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("run_timestamp", StringType(), False),
        StructField("approach", StringType(), False),
        StructField("train_dataset", StringType(), False),
        StructField("test_dataset", StringType(), False),
        StructField("model", StringType(), False),
        StructField("base_val_rmse", DoubleType(), False),
        StructField("tuned_val_rmse", DoubleType(), False),
        StructField("base_test_rmse", DoubleType(), False),
        StructField("tuned_test_rmse", DoubleType(), False),
        StructField("delta_test_rmse", DoubleType(), False),
        StructField("tuned_test_mae", DoubleType(), False),
        StructField("tuned_test_r2", DoubleType(), False),
        StructField("tune_sec", DoubleType(), False),
        StructField("pred_sec", DoubleType(), False),
        StructField("is_selected", BooleanType(), False),
        StructField("selected_params", StringType(), True),
    ]
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--log-dir",
        type=Path,
        default=resolve_default_log_dir(),
        help="Directory containing Lot 1 .log files",
    )
    parser.add_argument(
        "--run-id",
        default=DEFAULT_RUN_ID,
        help=f"Run identifier used for idempotent storage (default: {DEFAULT_RUN_ID})",
    )
    parser.add_argument(
        "--if-exists",
        choices=("replace-run", "skip", "overwrite"),
        default="replace-run",
        help="Safe write strategy if data already exists (default: replace-run)",
    )
    parser.add_argument(
        "--check-only",
        action="store_true",
        help="Parse logs and verify HDFS write permissions without training or writing Hive",
    )
    args = parser.parse_args()

    run_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    m_a, b_a = parse_eval_log(args.log_dir / "approach_A_eval.log", args.run_id, run_ts)
    m_b, b_b = parse_eval_log(args.log_dir / "approach_B_eval.log", args.run_id, run_ts)
    metrics_rows = m_a + m_b
    benchmark_rows = b_a + b_b
    mark_best_metrics(metrics_rows)

    win_a, t_a = parse_tuning_log(args.log_dir / "approach_A_tuning.log", args.run_id, run_ts)
    win_b, t_b = parse_tuning_log(args.log_dir / "approach_B_tuning.log", args.run_id, run_ts)
    winners = {**win_a, **win_b}
    tuning_rows = t_a + t_b

    if len(metrics_rows) != 64 or len(benchmark_rows) != 64 or len(tuning_rows) != 32 or len(winners) != 5:
        raise ValueError(
            f"Unexpected parsed row counts: metrics={len(metrics_rows)}/64, "
            f"benchmarks={len(benchmark_rows)}/64, tuning={len(tuning_rows)}/32, winners={len(winners)}/5"
        )
    print(
        f"Parsed Lot 1 logs: {len(metrics_rows)} metrics, {len(benchmark_rows)} benchmarks, "
        f"{len(tuning_rows)} tuning rows, {len(winners)} winning models."
    )

    spark = (
        SparkSession.builder.appName("save-regression-hive")
        .config("spark.sql.shuffle.partitions", "8")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        check_hdfs_write_access(spark, REGRESSION_ROOT)
        if args.check_only:
            print("Hive regression storage pre-check passed (logs + HDFS permissions).")
            return 0

        spark.sql(
            f"CREATE DATABASE IF NOT EXISTS {REGRESSION_DATABASE} LOCATION '{REGRESSION_ROOT}'"
        )

        metrics_df = spark.createDataFrame(metrics_rows, schema=METRICS_SCHEMA)
        benchmarks_df = spark.createDataFrame(benchmark_rows, schema=BENCHMARKS_SCHEMA)
        tuning_df = spark.createDataFrame(tuning_rows, schema=TUNING_SCHEMA)

        fe_cols = resolve_feature_columns(
            spark.table("cmapss_features.fd001_train_features").columns
        )
        predictions_df = generate_best_model_predictions(
            spark, winners, fe_cols, args.run_id, run_ts
        ).cache()

        try:
            pred_count = predictions_df.count()
            expected_preds = sum(DATASETS[n]["rul"][0] for n in DATASETS) * 2
            if pred_count != expected_preds:
                raise ValueError(f"Expected {expected_preds} prediction rows, got {pred_count}")

            safe_write_hive_table(spark, metrics_df, "model_metrics", args.run_id, args.if_exists)
            safe_write_hive_table(spark, benchmarks_df, "model_benchmarks", args.run_id, args.if_exists)
            safe_write_hive_table(spark, tuning_df, "model_tuning", args.run_id, args.if_exists)
            safe_write_hive_table(
                spark, predictions_df, "model_predictions", args.run_id, args.if_exists
            )
        finally:
            predictions_df.unpersist()

        print("Regression Hive storage validation passed.")
        return 0
    except ValueError as error:
        print(f"FAIL: {error}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
