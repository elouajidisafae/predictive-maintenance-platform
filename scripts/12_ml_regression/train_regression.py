"""Train baseline Spark ML regression models (Approaches A and B) on C-MAPSS features."""

import argparse
from pathlib import Path
import sys
import time

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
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
sys.path.insert(0, str(SCRIPTS_DIR / "10_feature_engineering"))

from build_features import (
    DEFAULT_SPLIT_SEED,
    DEFAULT_VAL_RATIO,
    FEATURES_DATABASE,
    SENSOR_COLUMNS,
    SETTING_COLUMNS,
    TARGET_COLUMNS,
    invalid_feature_counts,
    split_train_val_by_engine,
)
from validate_fd001 import DATASETS

LABEL_COL = "rul"
NON_FEATURE_COLS = {"dataset", "engine_id", "cycle", *TARGET_COLUMNS}
MODEL_NAMES = (
    "LinearRegression",
    "DecisionTreeRegressor",
    "RandomForestRegressor",
    "GBTRegressor",
)


def resolve_feature_columns(columns):
    """Select the 171 ML input columns, excluding IDs, dataset, and targets."""
    feature_cols = [col for col in columns if col not in NON_FEATURE_COLS]
    expected_count = len(SETTING_COLUMNS) + len(SENSOR_COLUMNS) * 8
    if len(feature_cols) != expected_count:
        raise ValueError(
            f"Expected {expected_count} ML feature columns, found {len(feature_cols)}"
        )
    return feature_cols


def load_feature_tables(spark, dataset_names):
    """Load train and test feature tables from Hive cmapss_features."""
    tables = {}
    for name in dataset_names:
        prefix = name.lower()
        train_df = spark.table(f"{FEATURES_DATABASE}.{prefix}_train_features")
        test_df = spark.table(f"{FEATURES_DATABASE}.{prefix}_test_features")

        for label, df in ((f"{prefix}_train_features", train_df), (f"{prefix}_test_features", test_df)):
            invalid = invalid_feature_counts(df)
            if invalid:
                raise ValueError(f"{label}: invalid values detected: {invalid}")

        train_df = train_df.withColumn(LABEL_COL, F.col(LABEL_COL).cast("double"))
        test_df = test_df.withColumn(LABEL_COL, F.col(LABEL_COL).cast("double"))
        if train_df.schema.simpleString() != test_df.schema.simpleString():
            raise ValueError(f"{name}: train and test feature schemas differ")

        tables[name] = {"train": train_df, "test": test_df}
    return tables


def prepare_split(df, engine_cols, label):
    """Perform a leakage-free 80/20 engine-level split and verify zero overlap."""
    train_split, val_split, n_train_eng, n_val_eng = split_train_val_by_engine(
        df, engine_cols, val_ratio=DEFAULT_VAL_RATIO, seed=DEFAULT_SPLIT_SEED
    )
    overlap = (
        train_split.select(*engine_cols)
        .distinct()
        .intersect(val_split.select(*engine_cols).distinct())
        .count()
    )
    if overlap != 0:
        raise ValueError(f"{label}: engine overlap detected between train and val ({overlap})")

    train_rows = train_split.count()
    val_rows = val_split.count()
    print(
        f"{label} split (seed={DEFAULT_SPLIT_SEED}, keys={engine_cols}): "
        f"train={n_train_eng} engines ({train_rows} rows), "
        f"val={n_val_eng} engines ({val_rows} rows), overlap={overlap}"
    )
    return train_split, val_split


def build_pipeline(model_name, feature_cols):
    """Build a Spark ML Pipeline; StandardScaler is applied only for LinearRegression."""
    if model_name == "LinearRegression":
        assembler = VectorAssembler(
            inputCols=feature_cols, outputCol="raw_features", handleInvalid="error"
        )
        scaler = StandardScaler(
            inputCol="raw_features", outputCol="features", withMean=True, withStd=True
        )
        estimator = LinearRegression(
            featuresCol="features", labelCol=LABEL_COL, maxIter=100, regParam=0.01
        )
        return Pipeline(stages=[assembler, scaler, estimator])

    assembler = VectorAssembler(
        inputCols=feature_cols, outputCol="features", handleInvalid="error"
    )
    if model_name == "DecisionTreeRegressor":
        estimator = DecisionTreeRegressor(
            featuresCol="features", labelCol=LABEL_COL, seed=DEFAULT_SPLIT_SEED
        )
    elif model_name == "RandomForestRegressor":
        estimator = RandomForestRegressor(
            featuresCol="features", labelCol=LABEL_COL, numTrees=20, seed=DEFAULT_SPLIT_SEED
        )
    elif model_name == "GBTRegressor":
        estimator = GBTRegressor(
            featuresCol="features", labelCol=LABEL_COL, maxIter=20, seed=DEFAULT_SPLIT_SEED
        )
    else:
        raise ValueError(f"Unsupported model: {model_name}")

    return Pipeline(stages=[assembler, estimator])


def evaluate_predictions(predictions_df, expected_rows, label):
    """Validate prediction column and compute RMSE, MAE, and R2."""
    actual_rows = predictions_df.count()
    if actual_rows != expected_rows:
        raise ValueError(f"{label}: expected {expected_rows} predictions, got {actual_rows}")

    invalid_preds = predictions_df.where(
        F.col("prediction").isNull()
        | F.isnan(F.col("prediction"))
        | (F.abs(F.col("prediction")) == float("inf"))
    ).count()
    if invalid_preds:
        raise ValueError(f"{label}: {invalid_preds} invalid predictions detected")

    metrics = {}
    for metric_name in ("rmse", "mae", "r2"):
        evaluator = RegressionEvaluator(
            labelCol=LABEL_COL, predictionCol="prediction", metricName=metric_name
        )
        metrics[metric_name] = evaluator.evaluate(predictions_df)
    return metrics


def train_and_evaluate(
    approach,
    train_label,
    train_split,
    val_split,
    test_sets,
    feature_cols,
):
    """Fit all 4 models on train_split, compare on val_split, and evaluate on test_sets."""
    val_rows = val_split.count()
    results = []

    for model_name in MODEL_NAMES:
        pipeline = build_pipeline(model_name, feature_cols)
        t0 = time.perf_counter()
        # Fit strictly on train_split (including StandardScaler for LinearRegression).
        fitted_model = pipeline.fit(train_split)
        train_sec = time.perf_counter() - t0

        t1 = time.perf_counter()
        val_preds = fitted_model.transform(val_split)
        val_metrics = evaluate_predictions(
            val_preds, val_rows, f"{approach}/{train_label}/{model_name}/val"
        )
        val_sec = time.perf_counter() - t1

        for test_label, (test_df, expected_test_rows) in test_sets.items():
            t2 = time.perf_counter()
            test_preds = fitted_model.transform(test_df)
            test_metrics = evaluate_predictions(
                test_preds,
                expected_test_rows,
                f"{approach}/{train_label}->{test_label}/{model_name}/test",
            )
            test_sec = time.perf_counter() - t2
            results.append(
                {
                    "approach": approach,
                    "train_dataset": train_label,
                    "test_dataset": test_label,
                    "model": model_name,
                    "val_rmse": val_metrics["rmse"],
                    "val_mae": val_metrics["mae"],
                    "val_r2": val_metrics["r2"],
                    "test_rmse": test_metrics["rmse"],
                    "test_mae": test_metrics["mae"],
                    "test_r2": test_metrics["r2"],
                    "train_sec": train_sec,
                    "pred_sec": val_sec + test_sec,
                }
            )
    return results


def print_summary(results):
    """Print validation-based model selection and the final metrics summary."""
    print("\n=== Validation Model Selection (strictly based on Val_RMSE) ===")
    best_by_group = {}
    for row in results:
        key = (row["approach"], row["train_dataset"])
        current = best_by_group.get(key)
        if current is None or row["val_rmse"] < current["val_rmse"]:
            best_by_group[key] = row

    for (approach, train_ds), best in best_by_group.items():
        print(
            f"Approach {approach} ({train_ds}): best_model={best['model']} "
            f"(Val_RMSE={best['val_rmse']:.2f}, Val_MAE={best['val_mae']:.2f}, Val_R2={best['val_r2']:.3f})"
        )

    print("\n=== Final Evaluation Summary (Test reserved for final evaluation only) ===")
    header = (
        f"{'App':<4} {'Train':<6} {'Test':<6} {'Model':<22} "
        f"{'Val_RMSE':>8} {'Val_MAE':>8} {'Val_R2':>7} "
        f"{'Test_RMSE':>9} {'Test_MAE':>8} {'Test_R2':>7} {'Train(s)':>8} {'Pred(s)':>7}"
    )
    print(header)
    print("-" * len(header))
    for row in results:
        print(
            f"{row['approach']:<4} {row['train_dataset']:<6} {row['test_dataset']:<6} "
            f"{row['model']:<22} {row['val_rmse']:>8.2f} {row['val_mae']:>8.2f} "
            f"{row['val_r2']:>7.3f} {row['test_rmse']:>9.2f} {row['test_mae']:>8.2f} "
            f"{row['test_r2']:>7.3f} {row['train_sec']:>8.2f} {row['pred_sec']:>7.2f}"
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
        help="Only validate Hive inputs, feature selection, and leakage-free splits",
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("train-regression-cmapss")
        .config("spark.sql.shuffle.partitions", "8")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        all_names = list(DATASETS.keys())
        tables = load_feature_tables(spark, all_names)
        feature_cols = resolve_feature_columns(tables["FD001"]["train"].columns)
        print(f"Selected {len(feature_cols)} ML feature columns; target={LABEL_COL!r}.")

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
                        train_and_evaluate(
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
                        train_and_evaluate(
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
            print("Regression ML preparation and split check passed.")
            return 0

        print_summary(all_results)
        expected_runs = (
            (len(all_names if args.dataset == "ALL" else [args.dataset]) * len(MODEL_NAMES) if run_a else 0)
            + (len(all_names) * len(MODEL_NAMES) if run_b else 0)
        )
        if len(all_results) != expected_runs:
            raise ValueError(
                f"Expected {expected_runs} evaluation rows, got {len(all_results)}"
            )
        print("Regression training validation passed.")
        return 0
    except ValueError as error:
        print(f"FAIL: {error}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
