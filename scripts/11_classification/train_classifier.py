"""Train and evaluate a Spark ML classifier on held-out C-MAPSS training engines."""

import argparse
from contextlib import contextmanager
import re
import sys
from hashlib import sha256
from pathlib import Path
from time import perf_counter

from pyspark.ml.classification import DecisionTreeClassifier, GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "10_feature_engineering"))
from build_features import (
    DATASETS, DEFAULT_SPLIT_SEED, DEFAULT_WINDOW, SENSOR_COLUMNS,
    SETTING_COLUMNS, split_train_val_by_engine,
)

LABEL = "failure_risk"
MODELS = ("logistic_regression", "decision_tree", "random_forest", "gbt")
ROLLING_STATS = ("mean", "min", "max", "std", "range", "trend")


def feature_columns(window_size):
    return [
        *SETTING_COLUMNS,
        *SENSOR_COLUMNS,
        *(
            column
            for sensor in SENSOR_COLUMNS
            for column in (
                *(f"{sensor}_roll_{stat}_{window_size}" for stat in ROLLING_STATS),
                f"{sensor}_delta_1",
            )
        ),
    ]


ESTIMATORS = {
    "logistic_regression": LogisticRegression,
    "decision_tree": DecisionTreeClassifier,
    "random_forest": RandomForestClassifier,
    "gbt": GBTClassifier,
}
BASELINE_PARAMS = {
    "logistic_regression": {"maxIter": 100, "regParam": 0.0, "elasticNetParam": 0.0},
    "decision_tree": {"maxDepth": 5, "minInstancesPerNode": 1},
    "random_forest": {"maxDepth": 5, "numTrees": 20, "featureSubsetStrategy": "auto"},
    "gbt": {"maxDepth": 5, "maxIter": 20, "stepSize": 0.1},
}
THRESHOLD = 0.5


def build_estimator(model_name, seed, params=None):
    options = {**BASELINE_PARAMS[model_name], **(params or {})}
    if model_name == "logistic_regression":
        options["threshold"] = THRESHOLD
    else:
        options["seed"] = seed
    return ESTIMATORS[model_name](labelCol=LABEL, **options)


def validate_classes(frame, split_name):
    labels = {row[LABEL] for row in frame.select(LABEL).distinct().collect()}
    if labels != {0, 1}:
        raise ValueError(f"{split_name}: expected labels 0 and 1, got {labels!r}")


def split_signature(frame):
    rows = frame.select("engine_id", "cycle", LABEL).orderBy("engine_id", "cycle", LABEL)
    digest = sha256()
    for engine_id, cycle, label in rows.toLocalIterator():
        digest.update(f"{engine_id},{cycle},{label}\n".encode("ascii"))
    return digest.hexdigest()


def evaluate(predictions):
    counts = {
        (int(row[LABEL]), int(row.prediction)): row["count"]
        for row in predictions.groupBy(LABEL, "prediction").count().collect()
    }
    tn, fp, fn, tp = (
        counts.get(pair, 0) for pair in ((0, 0), (0, 1), (1, 0), (1, 1))
    )
    total = tn + fp + fn + tp
    accuracy = (tn + tp) / total
    majority_accuracy = max(tn + fp, fn + tp) / total
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn)
    f1_score = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    roc_auc = BinaryClassificationEvaluator(
        labelCol=LABEL, rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    ).evaluate(predictions)
    return {
        "tn": tn, "fp": fp, "fn": fn, "tp": tp,
        "majority_accuracy": majority_accuracy, "accuracy": accuracy,
        "precision": precision, "recall": recall, "f1_score": f1_score, "roc_auc": roc_auc,
    }


def print_metrics(metrics):
    tn, fp, fn, tp = (metrics[key] for key in ("tn", "fp", "fn", "tp"))
    print("Confusion matrix (rows=actual, columns=predicted; classes 0, 1)")
    print(f"[[{tn}, {fp}], [{fn}, {tp}]]")
    print(f"Missed imminent failures (false negatives): {fn}/{fn + tp}")
    print(f"Majority-class baseline accuracy: {metrics['majority_accuracy']:.4f}")
    for name in ("accuracy", "precision", "recall", "f1_score", "roc_auc"):
        print(f"{name}: {metrics[name]:.4f}")


@contextmanager
def prepared_vectors(spark, args):
    prefix = args.dataset.lower()
    if args.feature_tag:
        prefix += f"_{args.feature_tag}"
    table = f"cmapss_features.{prefix}_train_features"
    print(f"Source table: {table}")
    frame = spark.table(table)
    inputs = (
        [*SETTING_COLUMNS, *SENSOR_COLUMNS]
        if args.feature_set == "raw"
        else feature_columns(args.window)
    )
    required = ["engine_id", "cycle", LABEL, *inputs]
    missing = sorted(set(required) - set(frame.columns))
    if missing:
        raise ValueError(f"{table}: missing required columns: {', '.join(missing)}")

    train, validation, train_engines, validation_engines = split_train_val_by_engine(
        frame.select(*required), ("engine_id",), seed=args.seed
    )
    if train.select("engine_id").intersect(validation.select("engine_id")).limit(1).count():
        raise ValueError("An engine is shared between training and validation")
    validate_classes(train, "training")
    validate_classes(validation, "validation")
    print(f"Feature set: {args.feature_set}")
    signatures = {
        "train_sha256": split_signature(train),
        "validation_sha256": split_signature(validation),
    }
    print(f"Training SHA-256: {signatures['train_sha256']}")
    print(f"Validation SHA-256: {signatures['validation_sha256']}")

    assembler = VectorAssembler(inputCols=inputs, outputCol="features")
    train_vectors = assembler.transform(train).select(LABEL, "features").cache()
    validation_vectors = assembler.transform(validation).select(LABEL, "features").cache()
    try:
        train_rows = train_vectors.count()
        validation_rows = validation_vectors.count()
        print(f"Spark ML inputs: {len(inputs)}")
        print(f"Training: {train_engines} engines, {train_rows} rows")
        print(f"Validation: {validation_engines} engines, {validation_rows} rows (seed={args.seed})")
        yield train_vectors, validation_vectors, {
            **signatures, "train_rows": train_rows, "validation_rows": validation_rows,
            "train_engines": train_engines, "validation_engines": validation_engines,
            "feature_count": len(inputs),
        }
    finally:
        train_vectors.unpersist()
        validation_vectors.unpersist()


def fit_and_evaluate(estimator, train, validation, validation_rows, fixed_threshold=False):
    start = perf_counter()
    model = estimator.fit(train)
    train_time = perf_counter() - start

    start = perf_counter()
    predictions = model.transform(validation)
    if fixed_threshold:
        predictions = predictions.withColumn(
            "prediction", (vector_to_array("probability")[1] > THRESHOLD).cast("double")
        )
    predictions = predictions.select(LABEL, "prediction", "rawPrediction").cache()
    try:
        if predictions.count() != validation_rows:
            raise ValueError("Prediction count differs from validation row count")
        prediction_time = perf_counter() - start
        return {
            **evaluate(predictions), "train_time_sec": train_time,
            "prediction_time_sec": prediction_time,
        }
    finally:
        predictions.unpersist()


def run(spark, args):
    print(f"Model: {args.model}")
    with prepared_vectors(spark, args) as (train, validation, metadata):
        metrics = fit_and_evaluate(
            build_estimator(args.model, args.seed), train, validation, metadata["validation_rows"]
        )
    print(f"Train time (s): {metrics['train_time_sec']:.3f}")
    print(f"Validation prediction time (s): {metrics['prediction_time_sec']:.3f}")
    print_metrics(metrics)
    print(f"{args.dataset} {args.model} validation completed.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=str.upper, choices=tuple(DATASETS), default="FD001")
    parser.add_argument("--feature-tag", default="w5_h30")
    parser.add_argument("--window", type=int, default=DEFAULT_WINDOW)
    parser.add_argument("--feature-set", choices=("raw", "temporal"), default="temporal",
                        help="Use raw settings and sensors only, or also include temporal features.")
    parser.add_argument("--model", choices=MODELS, default="logistic_regression")
    parser.add_argument("--seed", type=int, default=DEFAULT_SPLIT_SEED)
    args = parser.parse_args()
    if args.window < 2:
        parser.error("--window must be at least 2")
    if args.feature_tag and not re.fullmatch(r"[a-z][a-z0-9_]*", args.feature_tag):
        parser.error("--feature-tag must start with a lowercase letter and contain only lowercase letters, digits or underscores")

    spark = (
        SparkSession.builder.appName(f"cmapss-classification-{args.model}")
        .config("spark.sql.shuffle.partitions", "8")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        run(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
