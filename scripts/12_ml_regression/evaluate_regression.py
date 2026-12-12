"""Comprehensive evaluation and benchmarking for Spark ML regression (Sub-tasks 3 to 6)."""

import argparse
import json
from pathlib import Path
import sys
import time

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.sql import SparkSession, functions as F

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS_DIR / "04_exploration"))
sys.path.insert(0, str(SCRIPTS_DIR / "10_feature_engineering"))
sys.path.insert(0, str(SCRIPTS_DIR / "12_ml_regression"))

from build_features import SENSOR_COLUMNS, SETTING_COLUMNS
from train_regression import (
    LABEL_COL,
    MODEL_NAMES,
    build_pipeline,
    load_feature_tables,
    prepare_split,
    resolve_feature_columns,
)
from tune_regression import PARAM_GRIDS, build_tuned_pipeline
from validate_fd001 import DATASETS

RAW_FEATURE_COLS = list(SETTING_COLUMNS) + list(SENSOR_COLUMNS)


def compute_nasa_score(predictions_df):
    """Compute asymmetric NASA C-MAPSS score (total and mean per sample).

    d = prediction - rul:
      d < 0 (early prediction):  exp(-d / 13) - 1
      d >= 0 (late prediction):  exp(d / 10) - 1
    """
    diff = F.col("prediction") - F.col(LABEL_COL)
    sample_score = F.when(diff < 0.0, F.exp(-diff / 13.0) - 1.0).otherwise(
        F.exp(diff / 10.0) - 1.0
    )
    row = predictions_df.agg(
        F.sum(sample_score).alias("total_score"),
        F.avg(sample_score).alias("mean_score"),
    ).first()
    return float(row.total_score), float(row.mean_score)


def evaluate_full_metrics(predictions_df, expected_rows, label):
    """Validate predictions and compute RMSE, MAE, MSE, R2, and NASA Score."""
    actual_rows = predictions_df.count()
    if actual_rows != expected_rows:
        raise ValueError(f"{label}: expected {expected_rows} predictions, got {actual_rows}")

    invalid = predictions_df.where(
        F.col("prediction").isNull()
        | F.isnan(F.col("prediction"))
        | (F.abs(F.col("prediction")) == float("inf"))
    ).count()
    if invalid:
        raise ValueError(f"{label}: {invalid} invalid predictions detected")

    metrics = {}
    for metric_name in ("rmse", "mae", "mse", "r2"):
        evaluator = RegressionEvaluator(
            labelCol=LABEL_COL, predictionCol="prediction", metricName=metric_name
        )
        metrics[metric_name] = float(evaluator.evaluate(predictions_df))

    nasa_total, nasa_mean = compute_nasa_score(predictions_df)
    metrics["nasa_score"] = nasa_total
    metrics["nasa_mean"] = nasa_mean
    return metrics


def fit_and_select_model(
    model_name,
    feature_cols,
    train_split,
    val_split,
    val_rows,
    tuning_mode,
    context_label,
):
    """Fit model(s) on train_split and select strictly by lowest Val_RMSE."""
    if tuning_mode == "baseline":
        pipeline = build_pipeline(model_name, feature_cols)
        t0 = time.perf_counter()
        fitted_model = pipeline.fit(train_split)
        train_sec = time.perf_counter() - t0

        t1 = time.perf_counter()
        val_preds = fitted_model.transform(val_split)
        val_metrics = evaluate_full_metrics(val_preds, val_rows, f"{context_label}/val")
        val_pred_sec = time.perf_counter() - t1
        return fitted_model, {"mode": "baseline"}, val_metrics, train_sec, val_pred_sec

    best_params = None
    best_model = None
    best_val_metrics = None
    best_train_sec = 0.0
    best_val_pred_sec = 0.0

    for params in PARAM_GRIDS[model_name]:
        pipeline = build_tuned_pipeline(model_name, feature_cols, params)
        t0 = time.perf_counter()
        candidate_model = pipeline.fit(train_split)
        cand_train_sec = time.perf_counter() - t0

        t1 = time.perf_counter()
        val_preds = candidate_model.transform(val_split)
        cand_val_metrics = evaluate_full_metrics(val_preds, val_rows, f"{context_label}/tune_val")
        cand_val_pred_sec = time.perf_counter() - t1

        if best_val_metrics is None or cand_val_metrics["rmse"] < best_val_metrics["rmse"]:
            best_params = params
            best_model = candidate_model
            best_val_metrics = cand_val_metrics
            best_train_sec = cand_train_sec
            best_val_pred_sec = cand_val_pred_sec

    return best_model, best_params, best_val_metrics, best_train_sec, best_val_pred_sec


def evaluate_feature_set(
    feature_set_name,
    feature_cols,
    approach,
    train_label,
    train_split,
    val_split,
    test_sets,
    tuning_mode,
):
    """Evaluate all 4 regression models for one feature set on identical splits."""
    val_rows = val_split.count()
    results = []

    for model_name in MODEL_NAMES:
        context = f"{feature_set_name}/{approach}/{train_label}/{model_name}"
        fitted_model, best_params, val_metrics, train_sec, val_pred_sec = fit_and_select_model(
            model_name,
            feature_cols,
            train_split,
            val_split,
            val_rows,
            tuning_mode,
            context,
        )

        for test_label, (test_df, expected_test_rows) in test_sets.items():
            t2 = time.perf_counter()
            test_preds = fitted_model.transform(test_df)
            test_metrics = evaluate_full_metrics(
                test_preds, expected_test_rows, f"{context}->{test_label}/test"
            )
            test_pred_sec = time.perf_counter() - t2

            results.append(
                {
                    "feature_set": feature_set_name,
                    "n_features": len(feature_cols),
                    "approach": approach,
                    "train_dataset": train_label,
                    "test_dataset": test_label,
                    "model": model_name,
                    "best_params": json.dumps(best_params, sort_keys=True),
                    "val_rmse": val_metrics["rmse"],
                    "val_mae": val_metrics["mae"],
                    "val_mse": val_metrics["mse"],
                    "val_r2": val_metrics["r2"],
                    "val_nasa": val_metrics["nasa_score"],
                    "test_rmse": test_metrics["rmse"],
                    "test_mae": test_metrics["mae"],
                    "test_mse": test_metrics["mse"],
                    "test_r2": test_metrics["r2"],
                    "test_nasa": test_metrics["nasa_score"],
                    "test_nasa_mean": test_metrics["nasa_mean"],
                    "train_sec": train_sec,
                    "val_pred_sec": val_pred_sec,
                    "test_pred_sec": test_pred_sec,
                    "total_pred_sec": val_pred_sec + test_pred_sec,
                }
            )
    return results


def print_full_metrics_table(results):
    """Sub-task 3: Print validation selection and full test metrics (including NASA Score)."""
    print("\n=== Sub-task 3: Full Evaluation Metrics (Selection strictly on Val_RMSE) ===")
    header = (
        f"{'FeatSet':<10} {'App':<3} {'Train':<6} {'Test':<6} {'Model':<21} "
        f"{'ValRMSE':>7} {'TstRMSE':>7} {'TstMAE':>7} {'TstMSE':>9} "
        f"{'TstR2':>6} {'NASA_Tot':>10} {'NASA_Avg':>8}"
    )
    print(header)
    print("-" * len(header))
    for r in results:
        print(
            f"{r['feature_set']:<10} {r['approach']:<3} {r['train_dataset']:<6} "
            f"{r['test_dataset']:<6} {r['model']:<21} {r['val_rmse']:>7.2f} "
            f"{r['test_rmse']:>7.2f} {r['test_mae']:>7.2f} {r['test_mse']:>9.1f} "
            f"{r['test_r2']:>6.3f} {r['test_nasa']:>10.1f} {r['test_nasa_mean']:>8.2f}"
        )


def print_fe_comparison_table(results):
    """Sub-task 4: Compare with_fe vs without_fe on identical splits."""
    indexed = {
        (r["feature_set"], r["approach"], r["train_dataset"], r["test_dataset"], r["model"]): r
        for r in results
    }
    keys = sorted(
        {
            (r["approach"], r["train_dataset"], r["test_dataset"], r["model"])
            for r in results
        }
    )
    pairs = [
        (indexed[("without_fe", *k)], indexed[("with_fe", *k)])
        for k in keys
        if ("without_fe", *k) in indexed and ("with_fe", *k) in indexed
    ]
    if not pairs:
        return

    print("\n=== Sub-task 4: With FE (171) vs Without FE (24) on Identical Splits ===")
    header = (
        f"{'App':<3} {'Train':<6} {'Test':<6} {'Model':<21} "
        f"{'NoFE_RMSE':>9} {'FE_RMSE':>8} {'dRMSE':>7} "
        f"{'NoFE_NASA':>10} {'FE_NASA':>10}"
    )
    print(header)
    print("-" * len(header))
    for no_fe, fe in pairs:
        d_rmse = fe["test_rmse"] - no_fe["test_rmse"]
        print(
            f"{fe['approach']:<3} {fe['train_dataset']:<6} {fe['test_dataset']:<6} "
            f"{fe['model']:<21} {no_fe['test_rmse']:>9.2f} {fe['test_rmse']:>8.2f} "
            f"{d_rmse:>+7.2f} {no_fe['test_nasa']:>10.1f} {fe['test_nasa']:>10.1f}"
        )


def print_dataset_comparison_table(results):
    """Sub-task 5: Compare best validation-selected models across FD001..FD004."""
    print("\n=== Sub-task 5: Best Model per Dataset & Approach (Selected on Val_RMSE) ===")
    best_by_group = {}
    for r in results:
        key = (r["feature_set"], r["approach"], r["train_dataset"], r["test_dataset"])
        cur = best_by_group.get(key)
        if cur is None or r["val_rmse"] < cur["val_rmse"]:
            best_by_group[key] = r

    header = (
        f"{'FeatSet':<10} {'App':<3} {'Train':<6} {'Test':<6} {'Best_Model':<21} "
        f"{'ValRMSE':>7} {'TstRMSE':>7} {'TstMAE':>7} {'TstR2':>6} {'NASA_Avg':>8}"
    )
    print(header)
    print("-" * len(header))
    for key in sorted(best_by_group):
        r = best_by_group[key]
        print(
            f"{r['feature_set']:<10} {r['approach']:<3} {r['train_dataset']:<6} "
            f"{r['test_dataset']:<6} {r['model']:<21} {r['val_rmse']:>7.2f} "
            f"{r['test_rmse']:>7.2f} {r['test_mae']:>7.2f} {r['test_r2']:>6.3f} "
            f"{r['test_nasa_mean']:>8.2f}"
        )


def print_timing_table(results):
    """Sub-task 6: Print training and prediction time benchmarks."""
    print("\n=== Sub-task 6: Training and Prediction Time Benchmarks ===")
    header = (
        f"{'FeatSet':<10} {'NFeat':>5} {'App':<3} {'Train':<6} {'Test':<6} "
        f"{'Model':<21} {'Train(s)':>8} {'ValPred(s)':>10} {'TstPred(s)':>10}"
    )
    print(header)
    print("-" * len(header))
    for r in results:
        print(
            f"{r['feature_set']:<10} {r['n_features']:>5} {r['approach']:<3} "
            f"{r['train_dataset']:<6} {r['test_dataset']:<6} {r['model']:<21} "
            f"{r['train_sec']:>8.2f} {r['val_pred_sec']:>10.2f} {r['test_pred_sec']:>10.2f}"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--approach",
        type=str.upper,
        choices=("A", "B", "ALL"),
        default="ALL",
        help="Training approach: A (per-dataset), B (global), or ALL (default)",
    )
    parser.add_argument(
        "--dataset",
        type=str.upper,
        choices=(*DATASETS.keys(), "ALL"),
        default="ALL",
        help="Subset(s) for Approach A (default: ALL). Approach B always uses FD001..FD004.",
    )
    parser.add_argument(
        "--feature-set",
        choices=("with_fe", "without_fe", "both"),
        default="both",
        help="Evaluate with FE (171), without FE (24), or both on identical splits (default: both)",
    )
    parser.add_argument(
        "--tuning-mode",
        choices=("tune", "baseline"),
        default="tune",
        help="Use validation-tuned hyperparameters (tune, default) or baseline defaults",
    )
    parser.add_argument(
        "--check-only",
        action="store_true",
        help="Verify inputs, feature sets (171 vs 24), and identical splits without training",
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("evaluate-regression-cmapss")
        .config("spark.sql.shuffle.partitions", "8")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        all_names = list(DATASETS.keys())
        tables = load_feature_tables(spark, all_names)
        fe_cols = resolve_feature_columns(tables["FD001"]["train"].columns)
        raw_cols = list(RAW_FEATURE_COLS)
        if len(raw_cols) != 24:
            raise ValueError(f"Expected 24 raw feature columns, got {len(raw_cols)}")

        feature_sets = []
        if args.feature_set in ("without_fe", "both"):
            feature_sets.append(("without_fe", raw_cols))
        if args.feature_set in ("with_fe", "both"):
            feature_sets.append(("with_fe", fe_cols))

        print(
            f"Evaluation config: approach={args.approach}, dataset={args.dataset}, "
            f"feature_set={args.feature_set}, tuning_mode={args.tuning_mode}"
        )

        all_results = []
        run_a = args.approach in ("A", "ALL")
        run_b = args.approach in ("B", "ALL")

        if run_a:
            a_names = all_names if args.dataset == "ALL" else [args.dataset]
            for name in a_names:
                train_split, val_split = prepare_split(
                    tables[name]["train"], ("engine_id",), f"ApproachA/{name}"
                )
                if args.check_only:
                    continue
                train_split.cache()
                val_split.cache()
                test_df = tables[name]["test"].cache()
                try:
                    expected_test = DATASETS[name]["rul"][0]
                    for fs_name, cols in feature_sets:
                        all_results.extend(
                            evaluate_feature_set(
                                fs_name,
                                cols,
                                "A",
                                name,
                                train_split,
                                val_split,
                                {name: (test_df, expected_test)},
                                args.tuning_mode,
                            )
                        )
                finally:
                    train_split.unpersist()
                    val_split.unpersist()
                    test_df.unpersist()

        if run_b:
            global_train = None
            for name in all_names:
                df = tables[name]["train"].withColumn("dataset", F.lit(name))
                global_train = df if global_train is None else global_train.unionByName(df)

            train_split, val_split = prepare_split(
                global_train, ("dataset", "engine_id"), "ApproachB/GLOBAL"
            )
            if not args.check_only:
                train_split.cache()
                val_split.cache()
                test_sets = {
                    name: (tables[name]["test"].cache(), DATASETS[name]["rul"][0])
                    for name in all_names
                }
                try:
                    for fs_name, cols in feature_sets:
                        all_results.extend(
                            evaluate_feature_set(
                                fs_name,
                                cols,
                                "B",
                                "GLOBAL",
                                train_split,
                                val_split,
                                test_sets,
                                args.tuning_mode,
                            )
                        )
                finally:
                    train_split.unpersist()
                    val_split.unpersist()
                    for test_df, _ in test_sets.values():
                        test_df.unpersist()

        if args.check_only:
            print("Regression evaluation preparation and split check passed.")
            return 0

        print_full_metrics_table(all_results)
        print_fe_comparison_table(all_results)
        print_dataset_comparison_table(all_results)
        print_timing_table(all_results)
        print("\nRegression Lot 1 evaluation completed successfully.")
        return 0
    except ValueError as error:
        print(f"FAIL: {error}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
