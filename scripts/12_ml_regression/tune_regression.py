"""Hyperparameter tuning and before/after comparison for Spark ML regression models."""

import argparse
import json
from pathlib import Path
import sys
import time

from pyspark.ml import Pipeline
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.regression import (
    DecisionTreeRegressor,
    GBTRegressor,
    LinearRegression,
    RandomForestRegressor,
)
from pyspark.sql import SparkSession, functions as F

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS_DIR / "04_exploration"))
sys.path.insert(0, str(SCRIPTS_DIR / "12_ml_regression"))

from train_regression import (
    DEFAULT_SPLIT_SEED,
    LABEL_COL,
    MODEL_NAMES,
    build_pipeline,
    evaluate_predictions,
    load_feature_tables,
    prepare_split,
    resolve_feature_columns,
)
from validate_fd001 import DATASETS

PARAM_GRIDS = {
    "LinearRegression": [
        {"regParam": reg, "elasticNetParam": enet}
        for reg in (0.01, 0.1, 1.0)
        for enet in (0.0, 0.5)
    ],
    "DecisionTreeRegressor": [
        {"maxDepth": depth, "minInstancesPerNode": min_inst}
        for depth in (4, 6, 8)
        for min_inst in (5, 10)
    ],
    "RandomForestRegressor": [
        {"numTrees": trees, "maxDepth": depth}
        for trees in (30, 50)
        for depth in (6, 10)
    ],
    "GBTRegressor": [
        {"maxIter": iters, "maxDepth": depth, "stepSize": step}
        for iters, depth, step in (
            (30, 3, 0.1),
            (30, 5, 0.05),
            (50, 3, 0.05),
            (50, 4, 0.1),
        )
    ],
}


def build_tuned_pipeline(model_name, feature_cols, params):
    """Build a Spark ML Pipeline with candidate hyperparameters.

    For LinearRegression, StandardScaler is fitted strictly on train_split.
    """
    if model_name == "LinearRegression":
        assembler = VectorAssembler(
            inputCols=feature_cols, outputCol="raw_features", handleInvalid="error"
        )
        scaler = StandardScaler(
            inputCol="raw_features", outputCol="features", withMean=True, withStd=True
        )
        estimator = LinearRegression(
            featuresCol="features",
            labelCol=LABEL_COL,
            maxIter=100,
            regParam=params["regParam"],
            elasticNetParam=params["elasticNetParam"],
        )
        return Pipeline(stages=[assembler, scaler, estimator])

    assembler = VectorAssembler(
        inputCols=feature_cols, outputCol="features", handleInvalid="error"
    )
    if model_name == "DecisionTreeRegressor":
        estimator = DecisionTreeRegressor(
            featuresCol="features",
            labelCol=LABEL_COL,
            maxDepth=params["maxDepth"],
            minInstancesPerNode=params["minInstancesPerNode"],
            seed=DEFAULT_SPLIT_SEED,
        )
    elif model_name == "RandomForestRegressor":
        estimator = RandomForestRegressor(
            featuresCol="features",
            labelCol=LABEL_COL,
            numTrees=params["numTrees"],
            maxDepth=params["maxDepth"],
            seed=DEFAULT_SPLIT_SEED,
        )
    elif model_name == "GBTRegressor":
        estimator = GBTRegressor(
            featuresCol="features",
            labelCol=LABEL_COL,
            maxIter=params["maxIter"],
            maxDepth=params["maxDepth"],
            stepSize=params["stepSize"],
            seed=DEFAULT_SPLIT_SEED,
        )
    else:
        raise ValueError(f"Unsupported model: {model_name}")

    return Pipeline(stages=[assembler, estimator])


def tune_and_compare(approach, train_label, train_split, val_split, test_sets, feature_cols):
    """Tune all 4 models strictly on val_split, then compare before vs after on test_sets."""
    val_rows = val_split.count()
    results = []

    for model_name in MODEL_NAMES:
        # 1. Baseline model
        base_pipeline = build_pipeline(model_name, feature_cols)
        t_base0 = time.perf_counter()
        base_model = base_pipeline.fit(train_split)
        base_train_sec = time.perf_counter() - t_base0
        base_val_metrics = evaluate_predictions(
            base_model.transform(val_split),
            val_rows,
            f"{approach}/{train_label}/{model_name}/base_val",
        )

        # 2. Grid search evaluated strictly on val_split
        best_params = None
        best_model = None
        best_val_metrics = None
        t_tune0 = time.perf_counter()

        for params in PARAM_GRIDS[model_name]:
            candidate_pipeline = build_tuned_pipeline(model_name, feature_cols, params)
            candidate_model = candidate_pipeline.fit(train_split)
            candidate_val = evaluate_predictions(
                candidate_model.transform(val_split),
                val_rows,
                f"{approach}/{train_label}/{model_name}/tune_val",
            )
            if best_val_metrics is None or candidate_val["rmse"] < best_val_metrics["rmse"]:
                best_params = params
                best_model = candidate_model
                best_val_metrics = candidate_val

        tune_sec = time.perf_counter() - t_tune0

        # 3. Final evaluation on test_sets (reserved for evaluation only)
        for test_label, (test_df, expected_test_rows) in test_sets.items():
            base_test_metrics = evaluate_predictions(
                base_model.transform(test_df),
                expected_test_rows,
                f"{approach}/{train_label}->{test_label}/{model_name}/base_test",
            )
            t_pred0 = time.perf_counter()
            tuned_test_metrics = evaluate_predictions(
                best_model.transform(test_df),
                expected_test_rows,
                f"{approach}/{train_label}->{test_label}/{model_name}/tuned_test",
            )
            pred_sec = time.perf_counter() - t_pred0

            results.append(
                {
                    "approach": approach,
                    "train_dataset": train_label,
                    "test_dataset": test_label,
                    "model": model_name,
                    "best_params": json.dumps(best_params, sort_keys=True),
                    "base_val_rmse": base_val_metrics["rmse"],
                    "tuned_val_rmse": best_val_metrics["rmse"],
                    "base_test_rmse": base_test_metrics["rmse"],
                    "tuned_test_rmse": tuned_test_metrics["rmse"],
                    "tuned_test_mae": tuned_test_metrics["mae"],
                    "tuned_test_r2": tuned_test_metrics["r2"],
                    "delta_val_rmse": best_val_metrics["rmse"] - base_val_metrics["rmse"],
                    "delta_test_rmse": tuned_test_metrics["rmse"] - base_test_metrics["rmse"],
                    "base_train_sec": base_train_sec,
                    "tune_sec": tune_sec,
                    "pred_sec": pred_sec,
                }
            )
    return results


def print_tuning_summary(results):
    """Print validation-selected best models and before/after comparison table."""
    print("\n=== Validation Selection After Tuning (strictly based on Tuned_Val_RMSE) ===")
    best_by_group = {}
    for row in results:
        key = (row["approach"], row["train_dataset"])
        current = best_by_group.get(key)
        if current is None or row["tuned_val_rmse"] < current["tuned_val_rmse"]:
            best_by_group[key] = row

    for (approach, train_ds), best in best_by_group.items():
        print(
            f"Approach {approach} ({train_ds}): best_model={best['model']} "
            f"Val_RMSE={best['tuned_val_rmse']:.2f} (baseline={best['base_val_rmse']:.2f}) "
            f"params={best['best_params']}"
        )

    print("\n=== Before vs After Tuning Summary ===")
    header = (
        f"{'App':<4} {'Train':<6} {'Test':<6} {'Model':<22} "
        f"{'BaseVal':>7} {'TuneVal':>7} {'BaseTst':>7} {'TuneTst':>7} "
        f"{'dTst':>6} {'TstMAE':>7} {'TstR2':>6} {'Tune(s)':>7} {'Pred(s)':>7}"
    )
    print(header)
    print("-" * len(header))
    for row in results:
        print(
            f"{row['approach']:<4} {row['train_dataset']:<6} {row['test_dataset']:<6} "
            f"{row['model']:<22} {row['base_val_rmse']:>7.2f} {row['tuned_val_rmse']:>7.2f} "
            f"{row['base_test_rmse']:>7.2f} {row['tuned_test_rmse']:>7.2f} "
            f"{row['delta_test_rmse']:>+6.2f} {row['tuned_test_mae']:>7.2f} "
            f"{row['tuned_test_r2']:>6.3f} {row['tune_sec']:>7.1f} {row['pred_sec']:>7.2f}"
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
        "--check-only",
        action="store_true",
        help="Validate inputs, splits, and grid sizes without running tuning",
    )
    args = parser.parse_args()

    total_grid = sum(len(grid) for grid in PARAM_GRIDS.values())
    print(f"Tuning grid configured: {total_grid} combinations per training set.")

    spark = (
        SparkSession.builder.appName("tune-regression-cmapss")
        .config("spark.sql.shuffle.partitions", "8")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        all_names = list(DATASETS.keys())
        tables = load_feature_tables(spark, all_names)
        feature_cols = resolve_feature_columns(tables["FD001"]["train"].columns)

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
                    all_results.extend(
                        tune_and_compare(
                            "A",
                            name,
                            train_split,
                            val_split,
                            {name: (test_df, expected_test)},
                            feature_cols,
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
                    all_results.extend(
                        tune_and_compare(
                            "B",
                            "GLOBAL",
                            train_split,
                            val_split,
                            test_sets,
                            feature_cols,
                        )
                    )
                finally:
                    train_split.unpersist()
                    val_split.unpersist()
                    for test_df, _ in test_sets.values():
                        test_df.unpersist()

        if args.check_only:
            print("Regression tuning preparation and grid check passed.")
            return 0

        print_tuning_summary(all_results)
        print("Regression hyperparameter tuning validation passed.")
        return 0
    except ValueError as error:
        print(f"FAIL: {error}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
