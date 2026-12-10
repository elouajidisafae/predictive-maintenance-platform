"""Feature engineering pipeline for NASA C-MAPSS prepared Hive tables."""

import argparse
import math
import random
import re
import sys
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import DoubleType, FloatType

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "04_exploration"))
from validate_fd001 import DATASETS

PREPARED_DATABASE = "cmapss_prepared"
FEATURES_DATABASE = "cmapss_features"
FEATURES_ROOT = "hdfs://namenode:8020/data/features/cmapss"
DEFAULT_HORIZON = 30
DEFAULT_WINDOW = 5
DEFAULT_VAL_RATIO = 0.2
DEFAULT_SPLIT_SEED = 42
KEY_COLUMNS = ("engine_id", "cycle")
SETTING_COLUMNS = tuple(f"operational_setting_{index}" for index in range(1, 4))
SENSOR_COLUMNS = tuple(f"sensor_{index}" for index in range(1, 22))
TRAJECTORY_COLUMNS = KEY_COLUMNS + SETTING_COLUMNS + SENSOR_COLUMNS
RUL_COLUMNS = ("engine_id", "rul")
TARGET_COLUMNS = ("rul", "failure_risk")


def resolve_datasets(dataset_arg):
    """Return the list of dataset names to process."""
    if dataset_arg == "ALL":
        return list(DATASETS.keys())
    return [dataset_arg]


def load_prepared_frames(spark, dataset_arg):
    """Load prepared train, test, and rul tables from Hive.

    When dataset_arg is 'ALL', each subset schema is checked for compatibility
    before union, and a 'dataset' column is prepended so engine IDs across
    FD001..FD004 remain distinct.
    """
    datasets = resolve_datasets(dataset_arg)
    multi = len(datasets) > 1
    frames = {"train": None, "test": None, "rul": None}
    expected_schemas = {}

    for name in datasets:
        prefix = name.lower()
        for split in ("train", "test", "rul"):
            table_name = f"{PREPARED_DATABASE}.{prefix}_{split}"
            df = spark.table(table_name)
            expected_cols = RUL_COLUMNS if split == "rul" else TRAJECTORY_COLUMNS
            validate_columns(df, expected_cols, table_name)

            # Ensure identical column order and data types across subsets before union.
            df = df.select(*expected_cols)
            schema_sig = df.schema.simpleString()
            if split not in expected_schemas:
                expected_schemas[split] = schema_sig
            elif schema_sig != expected_schemas[split]:
                raise ValueError(
                    f"{table_name}: incompatible schema for union "
                    f"(expected {expected_schemas[split]}, got {schema_sig})"
                )

            if multi:
                df = df.withColumn("dataset", F.lit(name)).select("dataset", *expected_cols)
            frames[split] = df if frames[split] is None else frames[split].unionByName(df)

    engine_cols = ("dataset", "engine_id") if multi else ("engine_id",)
    key_cols = engine_cols + ("cycle",)
    return frames, engine_cols, key_cols


def validate_columns(frame, expected_columns, label):
    """Verify that the DataFrame contains the exact expected columns."""
    actual = tuple(frame.columns)
    missing = [col for col in expected_columns if col not in actual]
    extra = [col for col in actual if col not in expected_columns]
    if missing or extra:
        raise ValueError(
            f"{label}: schema mismatch (missing={missing}, unexpected={extra})"
        )


def check_trajectory_order(frame, engine_cols, label):
    """Verify uniqueness of (engine, cycle) and contiguous cycle ordering from 1."""
    key_cols = engine_cols + ("cycle",)
    invalid_key = F.lit(False)
    for name in key_cols:
        invalid_key = invalid_key | F.col(name).isNull()
    null_keys = frame.where(invalid_key).count()
    if null_keys:
        raise ValueError(f"{label}: {null_keys} rows with null keys")
    duplicates = frame.groupBy(*key_cols).count().where(F.col("count") > 1).count()

    window_spec = Window.partitionBy(*engine_cols).orderBy("cycle")
    with_prev = frame.withColumn("prev_cycle", F.lag("cycle").over(window_spec))
    order_issues = with_prev.where(
        (F.col("prev_cycle").isNull() & (F.col("cycle") != 1))
        | (F.col("prev_cycle").isNotNull() & ((F.col("cycle") - F.col("prev_cycle")) != 1))
    ).count()

    print(f"{label}: {duplicates} duplicate keys, {order_issues} cycle order/continuity issues")
    if duplicates or order_issues:
        raise ValueError(f"{label}: invalid keys or non-contiguous cycle order")


def check_test_rul_alignment(test_df, rul_df, engine_cols, label):
    """Verify non-null, unique, non-negative RUL values and exact engine match with test."""
    null_rul = rul_df.where(F.col("engine_id").isNull() | F.col("rul").isNull()).count()
    duplicate_rul = rul_df.groupBy(*engine_cols).count().where(F.col("count") > 1).count()
    negative_rul = rul_df.where(F.col("rul") < 0).count()

    test_engines = test_df.select(*engine_cols).distinct()
    rul_engines = rul_df.select(*engine_cols).distinct()
    missing_rul = test_engines.subtract(rul_engines).count()
    extra_rul = rul_engines.subtract(test_engines).count()

    print(
        f"{label} checks: {null_rul} null rows, {duplicate_rul} duplicate keys, "
        f"{negative_rul} negative values, {missing_rul} test engines without RUL, "
        f"{extra_rul} RUL keys without test"
    )
    if null_rul or duplicate_rul or negative_rul or missing_rul or extra_rul:
        raise ValueError(f"{label}: invalid RUL values or engine alignment")


def run_input_checks(frames, dataset_arg, engine_cols, multi):
    """Identify columns, print dataset summaries, and validate cycle order and RUL."""
    prefix_cols = ("dataset",) if multi else ()
    validate_columns(frames["train"], prefix_cols + TRAJECTORY_COLUMNS, f"{dataset_arg}_train")
    validate_columns(frames["test"], prefix_cols + TRAJECTORY_COLUMNS, f"{dataset_arg}_test")
    validate_columns(frames["rul"], prefix_cols + RUL_COLUMNS, f"{dataset_arg}_rul")

    print("=== Identified Columns ===")
    print(f"- Keys: {', '.join(engine_cols + ('cycle',))}")
    print(f"- Operational settings ({len(SETTING_COLUMNS)}): {', '.join(SETTING_COLUMNS)}")
    print(f"- Sensors ({len(SENSOR_COLUMNS)}): {', '.join(SENSOR_COLUMNS)}")
    print(f"- Target reference (rul table): {', '.join(prefix_cols + RUL_COLUMNS)}")

    print("=== Dataset Summary & Integrity Checks ===")
    for split in ("train", "test"):
        df = frames[split]
        row_count = df.count()
        if not row_count:
            raise ValueError(f"{dataset_arg}_{split}: empty input table")
        per_engine = df.groupBy(*engine_cols).agg(
            F.min("cycle").alias("min_c"),
            F.max("cycle").alias("max_c"),
        )
        stats = per_engine.agg(
            F.count("*").alias("engines"),
            F.min("min_c").alias("global_min_c"),
            F.max("max_c").alias("global_max_c"),
            F.min("max_c").alias("min_len"),
            F.avg("max_c").alias("avg_len"),
        ).first()
        print(
            f"{dataset_arg}_{split}: {row_count} rows, {stats.engines} engines, "
            f"cycle range [{stats.global_min_c}..{stats.global_max_c}], "
            f"trajectory length min={stats.min_len}, avg={stats.avg_len:.1f}, max={stats.global_max_c}"
        )
        check_trajectory_order(df, engine_cols, f"{dataset_arg}_{split}")

    rul_df = frames["rul"]
    rul_stats = rul_df.agg(
        F.count("*").alias("rows"),
        F.count_distinct(*engine_cols).alias("engines"),
        F.min("rul").alias("min_rul"),
        F.max("rul").alias("max_rul"),
        F.avg("rul").alias("avg_rul"),
    ).first()
    if not rul_stats.rows:
        raise ValueError(f"{dataset_arg}_rul: empty input table")
    print(
        f"{dataset_arg}_rul: {rul_stats.rows} rows, {rul_stats.engines} engines, "
        f"RUL min={rul_stats.min_rul}, avg={rul_stats.avg_rul:.2f}, max={rul_stats.max_rul}"
    )
    check_test_rul_alignment(frames["test"], rul_df, engine_cols, f"{dataset_arg}_rul")


def build_train_targets(train_df, engine_cols, horizon):
    """Compute regression target `rul` and binary target `failure_risk` on train."""
    engine_window = Window.partitionBy(*engine_cols)
    return (
        train_df.withColumn("last_cycle", F.max("cycle").over(engine_window))
        .withColumn("rul", F.col("last_cycle") - F.col("cycle"))
        .drop("last_cycle")
        .withColumn(
            "failure_risk",
            F.when(F.col("rul") <= F.lit(horizon), F.lit(1)).otherwise(F.lit(0)),
        )
    )


def build_test_targets(test_df, rul_df, engine_cols, horizon):
    """Keep the last observed cycle per test engine and join reference RUL."""
    engine_window = Window.partitionBy(*engine_cols)
    last_test = (
        test_df.withColumn("last_cycle", F.max("cycle").over(engine_window))
        .where(F.col("cycle") == F.col("last_cycle"))
        .drop("last_cycle")
    )
    return last_test.join(rul_df, on=list(engine_cols), how="inner").withColumn(
        "failure_risk",
        F.when(F.col("rul") <= F.lit(horizon), F.lit(1)).otherwise(F.lit(0)),
    )


def check_targets(train_targets, test_targets, raw_train, raw_rul, engine_cols, dataset_arg, horizon):
    """Validate constructed targets and print class balance and RUL statistics."""
    expected_train_rows = raw_train.count()
    actual_train_rows = train_targets.count()
    expected_engines = raw_train.select(*engine_cols).distinct().count()
    zero_rul_engines = train_targets.where(F.col("rul") == 0).count()
    invalid_train = train_targets.where(
        F.col("rul").isNull() | (F.col("rul") < 0) | (~F.col("failure_risk").isin(0, 1))
    ).count()
    if (
        actual_train_rows != expected_train_rows
        or zero_rul_engines != expected_engines
        or invalid_train
    ):
        raise ValueError(
            f"{dataset_arg}_train targets invalid: rows={actual_train_rows}/{expected_train_rows}, "
            f"zero_rul_engines={zero_rul_engines}/{expected_engines}, invalid={invalid_train}"
        )

    expected_test_rows = raw_rul.count()
    actual_test_rows = test_targets.count()
    invalid_test = test_targets.where(
        F.col("rul").isNull() | (F.col("rul") < 0) | (~F.col("failure_risk").isin(0, 1))
    ).count()
    if actual_test_rows != expected_test_rows or invalid_test:
        raise ValueError(
            f"{dataset_arg}_test targets invalid: rows={actual_test_rows}/{expected_test_rows}, "
            f"invalid={invalid_test}"
        )

    print(f"=== Target Summary (horizon={horizon} cycles) ===")
    for label, df in ((f"{dataset_arg}_train", train_targets), (f"{dataset_arg}_test", test_targets)):
        stats = df.agg(
            F.count("*").alias("rows"),
            F.min("rul").alias("min_rul"),
            F.avg("rul").alias("avg_rul"),
            F.max("rul").alias("max_rul"),
            F.sum(F.when(F.col("failure_risk") == 1, 1).otherwise(0)).alias("positives"),
            F.sum(F.when(F.col("failure_risk") == 0, 1).otherwise(0)).alias("negatives"),
        ).first()
        pos_pct = (100.0 * stats.positives / stats.rows) if stats.rows else 0.0
        print(
            f"{label}: {stats.rows} rows, RUL [min={stats.min_rul}, avg={stats.avg_rul:.2f}, max={stats.max_rul}], "
            f"failure_risk=1: {stats.positives} ({pos_pct:.1f}%), failure_risk=0: {stats.negatives}"
        )


def add_temporal_features(frame, engine_cols, window_size):
    """Compute causal rolling statistics, range, trend, and 1-step delta for all 21 sensors.

    At cycle 1 (or when history is shorter than window_size), rolling stats use
    available cycles and undefined stddev_samp / trend / lag-1 delta are set to 0.0.
    """
    order_window = Window.partitionBy(*engine_cols).orderBy("cycle")
    rolling_window = order_window.rowsBetween(-(window_size - 1), 0)
    cycle_col = F.col("cycle").cast("double")
    var_cycle = F.var_pop(cycle_col).over(rolling_window)

    feature_exprs = []
    for sensor in SENSOR_COLUMNS:
        col = F.col(sensor)
        roll_min = F.min(col).over(rolling_window)
        roll_max = F.max(col).over(rolling_window)
        cov_sensor_cycle = F.covar_pop(col, cycle_col).over(rolling_window)
        feature_exprs.extend(
            [
                F.avg(col).over(rolling_window).alias(f"{sensor}_roll_mean_{window_size}"),
                roll_min.alias(f"{sensor}_roll_min_{window_size}"),
                roll_max.alias(f"{sensor}_roll_max_{window_size}"),
                F.coalesce(F.stddev_samp(col).over(rolling_window), F.lit(0.0)).alias(
                    f"{sensor}_roll_std_{window_size}"
                ),
                (roll_max - roll_min).alias(f"{sensor}_roll_range_{window_size}"),
                F.when(var_cycle > 0.0, cov_sensor_cycle / var_cycle)
                .otherwise(F.lit(0.0))
                .alias(f"{sensor}_roll_trend_{window_size}"),
                F.coalesce(col - F.lag(col, 1).over(order_window), F.lit(0.0)).alias(
                    f"{sensor}_delta_1"
                ),
            ]
        )

    return frame.select(*frame.columns, *feature_exprs)


def check_rolling_range_trend_math(spark, window_size):
    """Verify causal Range and Trend calculations on synthetic values [10, 20, 90]."""
    base_values = {col: 0.0 for col in SETTING_COLUMNS + SENSOR_COLUMNS}
    rows = []
    for cycle, value in ((1, 10.0), (2, 20.0), (3, 90.0)):
        row = {"engine_id": 1, "cycle": cycle, **base_values, "sensor_1": value}
        rows.append(row)

    sample_df = spark.createDataFrame(rows)
    result = (
        add_temporal_features(sample_df, ("engine_id",), window_size)
        .orderBy("cycle")
        .select(
            "cycle",
            f"sensor_1_roll_range_{window_size}",
            f"sensor_1_roll_trend_{window_size}",
        )
        .collect()
    )
    expected_ranges = (0.0, 10.0, 70.0 if window_size == 2 else 80.0)
    expected_trends = (0.0, 10.0, 70.0 if window_size == 2 else 40.0)
    for row, exp_range, exp_trend in zip(result, expected_ranges, expected_trends):
        got_range = row[f"sensor_1_roll_range_{window_size}"]
        got_trend = row[f"sensor_1_roll_trend_{window_size}"]
        if not all(
            got is not None and math.isclose(got, expected, rel_tol=0, abs_tol=1e-9)
            for got, expected in ((got_range, exp_range), (got_trend, exp_trend))
        ):
            raise ValueError(
                f"Numerical Range/Trend self-test failed at cycle {row.cycle}: "
                f"got range={got_range}, trend={got_trend}; "
                f"expected range={exp_range}, trend={exp_trend}"
            )
    print(
        "Numerical Range/Trend self-test passed "
        f"(window={window_size}, Range={expected_ranges}, Trend={expected_trends})."
    )


def invalid_feature_counts(frame):
    """Count NULL, NaN, or infinite values across all columns in one pass."""
    checks = []
    for field in frame.schema.fields:
        col = F.col(field.name)
        invalid = col.isNull()
        if isinstance(field.dataType, (DoubleType, FloatType)):
            invalid = invalid | F.isnan(col) | (F.abs(col) == float("inf"))
        checks.append(F.count(F.when(invalid, 1)).alias(field.name))
    counts = frame.agg(*checks).first().asDict()
    return {name: count for name, count in counts.items() if count}


def check_features(
    train_features,
    test_features,
    raw_train,
    raw_rul,
    dataset_arg,
    window_size,
):
    """Validate generated temporal features and print a sample engine preview."""
    if train_features.columns != test_features.columns:
        train_set = set(train_features.columns)
        test_set = set(test_features.columns)
        missing_in_test = sorted(train_set - test_set)
        missing_in_train = sorted(test_set - train_set)
        raise ValueError(
            f"{dataset_arg}: train and test feature columns differ "
            f"(missing_in_test={missing_in_test}, missing_in_train={missing_in_train}, "
            f"same_set={train_set == test_set})"
        )

    expected_train = raw_train.count()
    actual_train = train_features.count()
    expected_test = raw_rul.count()
    actual_test = test_features.count()
    if actual_train != expected_train or actual_test != expected_test:
        raise ValueError(
            f"{dataset_arg} feature row mismatch: train={actual_train}/{expected_train}, "
            f"test={actual_test}/{expected_test}"
        )

    for label, df in ((f"{dataset_arg}_train_features", train_features), (f"{dataset_arg}_test_features", test_features)):
        invalid = invalid_feature_counts(df)
        if invalid:
            raise ValueError(f"{label}: invalid values detected: {invalid}")

    check_rolling_range_trend_math(train_features.sparkSession, window_size)

    added_count = len(SENSOR_COLUMNS) * 7
    print(
        f"=== Temporal Features Summary (window={window_size}, added={added_count}, "
        f"total_cols={len(train_features.columns)}) ==="
    )
    print(f"{dataset_arg}_train_features: {actual_train} rows, 0 null/NaN/Inf values")
    print(f"{dataset_arg}_test_features: {actual_test} rows, 0 null/NaN/Inf values")

    preview_cols = [
        *(["dataset"] if "dataset" in train_features.columns else []),
        "engine_id",
        "cycle",
        "sensor_2",
        f"sensor_2_roll_mean_{window_size}",
        f"sensor_2_roll_std_{window_size}",
        f"sensor_2_roll_range_{window_size}",
        f"sensor_2_roll_trend_{window_size}",
        "sensor_2_delta_1",
        "rul",
        "failure_risk",
    ]
    print("Sample preview (engine_id=1, first 6 cycles in train):")
    (
        train_features.where((F.col("engine_id") == 1) & (F.col("cycle") <= 6))
        .orderBy(*(["dataset", "cycle"] if "dataset" in train_features.columns else ["cycle"]))
        .select(*preview_cols)
        .show(6, truncate=False)
    )


def split_train_val_by_engine(train_features, engine_cols, val_ratio=DEFAULT_VAL_RATIO, seed=DEFAULT_SPLIT_SEED):
    """Deterministically split train rows into train/val groups by engine ID."""
    engines = [
        tuple(row[col] for col in engine_cols)
        for row in train_features.select(*engine_cols).distinct().orderBy(*engine_cols).collect()
    ]
    if len(engines) < 2:
        raise ValueError("Need at least 2 engines to perform an engine-level train/val split")

    shuffled = list(engines)
    random.Random(seed).shuffle(shuffled)
    val_count = max(1, min(len(shuffled) - 1, int(round(len(shuffled) * val_ratio))))
    val_keys = shuffled[:val_count]

    spark = train_features.sparkSession
    val_key_df = spark.createDataFrame(val_keys, schema=list(engine_cols))
    val_split = train_features.join(F.broadcast(val_key_df), on=list(engine_cols), how="inner")
    train_split = train_features.join(F.broadcast(val_key_df), on=list(engine_cols), how="left_anti")
    return train_split, val_split, len(shuffled) - val_count, val_count


def find_constant_raw_sensors(train_df):
    """Identify raw sensors with zero variance on train only (without dropping them)."""
    agg_exprs = [F.stddev_samp(F.col(sensor)).alias(sensor) for sensor in SENSOR_COLUMNS]
    stds = train_df.agg(*agg_exprs).first().asDict()
    return [sensor for sensor in SENSOR_COLUMNS if stds[sensor] is None or stds[sensor] == 0.0]


def check_no_leakage(train_features, test_features, engine_cols, dataset_arg):
    """Verify strict separation of IDs, features, targets, and engine-level split."""
    id_cols = engine_cols + ("cycle",)
    for forbidden in ("last_cycle",):
        if forbidden in train_features.columns or forbidden in test_features.columns:
            raise ValueError(f"{dataset_arg}: forbidden auxiliary column {forbidden!r} found")

    feature_cols = [
        col for col in train_features.columns if col not in id_cols and col not in TARGET_COLUMNS
    ]
    expected_feature_count = len(SETTING_COLUMNS) + len(SENSOR_COLUMNS) * 8
    if len(feature_cols) != expected_feature_count:
        raise ValueError(
            f"{dataset_arg}: expected {expected_feature_count} ML feature columns, got {len(feature_cols)}"
        )

    id_set, target_set, feat_set = set(id_cols), set(TARGET_COLUMNS), set(feature_cols)
    if (id_set & target_set) or (id_set & feat_set) or (target_set & feat_set):
        raise ValueError(f"{dataset_arg}: column role sets overlap")

    train_split, val_split, n_train_eng, n_val_eng = split_train_val_by_engine(
        train_features, engine_cols
    )
    overlap = (
        train_split.select(*engine_cols)
        .distinct()
        .intersect(val_split.select(*engine_cols).distinct())
        .count()
    )
    train_split_rows = train_split.count()
    val_split_rows = val_split.count()
    total_rows = train_features.count()
    if overlap != 0 or (train_split_rows + val_split_rows) != total_rows:
        raise ValueError(
            f"{dataset_arg}: invalid engine split (overlap={overlap}, "
            f"rows={train_split_rows}+{val_split_rows}!={total_rows})"
        )

    constant_sensors = find_constant_raw_sensors(train_split)

    print("=== Data Leakage Checks ===")
    print(f"- ID columns ({len(id_cols)}): {', '.join(id_cols)}")
    print(f"- Target columns ({len(TARGET_COLUMNS)}): {', '.join(TARGET_COLUMNS)}")
    print(f"- ML feature columns ({len(feature_cols)}): excluded IDs and targets")
    print(
        f"- Reproducible 80/20 engine split (seed={DEFAULT_SPLIT_SEED}): "
        f"train={n_train_eng} engines ({train_split_rows} rows), "
        f"val={n_val_eng} engines ({val_split_rows} rows), overlap={overlap} engines"
    )
    print(
        f"- Constant raw sensors on train (info only, not dropped): "
        f"{constant_sensors if constant_sensors else 'none'}"
    )


def check_hdfs_write_access(spark, hdfs_dir):
    """Verify that the target HDFS directory exists and is writable by Spark."""
    if not hdfs_dir.startswith(FEATURES_ROOT):
        raise ValueError(f"Refusing to write outside {FEATURES_ROOT}: {hdfs_dir}")

    conf = spark._jsc.hadoopConfiguration()
    path = spark._jvm.org.apache.hadoop.fs.Path(hdfs_dir)
    fs = path.getFileSystem(conf)
    if not fs.exists(path):
        raise ValueError(
            f"HDFS directory {hdfs_dir} does not exist. Create it and grant ownership to spark first."
        )
    fs_action = spark._jvm.org.apache.hadoop.fs.permission.FsAction.WRITE
    try:
        fs.access(path, fs_action)
    except Exception as error:
        raise ValueError(f"HDFS write permission denied on {hdfs_dir}: {error}") from error


def write_features(spark, train_features, test_features, prefix, engine_cols):
    """Create Parquet Hive tables in cmapss_features, write data, and verify read-back."""
    dataset_dir = f"{FEATURES_ROOT}/{prefix}"
    check_hdfs_write_access(spark, dataset_dir)

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {FEATURES_DATABASE} LOCATION '{FEATURES_ROOT}'")

    outputs = {
        f"{prefix}_train_features": train_features,
        f"{prefix}_test_features": test_features,
    }
    for name, df in outputs.items():
        table = f"{FEATURES_DATABASE}.{name}"
        location = f"{dataset_dir}/{name}"
        columns = ", ".join(
            f"`{field.name}` {field.dataType.simpleString()}" for field in df.schema.fields
        )
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({columns}) USING PARQUET LOCATION '{location}'")

        metadata = {
            row.col_name: row.data_type
            for row in spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
        }
        provider = metadata.get("Provider", "")
        actual_location = metadata.get("Location")
        hadoop_path = spark._jvm.org.apache.hadoop.fs.Path
        if (
            not actual_location
            or not hadoop_path(actual_location).equals(hadoop_path(location))
            or provider.lower() != "parquet"
        ):
            raise ValueError(
                f"{table}: expected Parquet at {location}, found {provider!r} at {actual_location!r}"
            )
        if spark.table(table).schema.simpleString() != df.schema.simpleString():
            raise ValueError(f"{table}: existing Hive table schema differs from computed features")

    for name, df in outputs.items():
        table = f"{FEATURES_DATABASE}.{name}"
        df.write.mode("overwrite").insertInto(table)

    verify_written_features(spark, train_features, test_features, prefix, engine_cols)


def verify_written_features(spark, expected_train, expected_test, prefix, engine_cols):
    """Read back Hive feature tables and verify schemas, counts, targets, and values."""
    train_table = f"{FEATURES_DATABASE}.{prefix}_train_features"
    test_table = f"{FEATURES_DATABASE}.{prefix}_test_features"

    read_train = spark.table(train_table)
    read_test = spark.table(test_table)

    if read_train.schema.simpleString() != expected_train.schema.simpleString():
        raise ValueError(f"{train_table}: read-back schema differs from expected")
    if read_test.schema.simpleString() != expected_test.schema.simpleString():
        raise ValueError(f"{test_table}: read-back schema differs from expected")

    expected_train_rows = expected_train.count()
    actual_train_rows = read_train.count()
    expected_engines = expected_train.select(*engine_cols).distinct().count()
    zero_rul_rows = read_train.where(F.col("rul") == 0).count()
    if actual_train_rows != expected_train_rows or zero_rul_rows != expected_engines:
        raise ValueError(
            f"{train_table}: read-back check failed "
            f"(rows={actual_train_rows}/{expected_train_rows}, zero_rul={zero_rul_rows}/{expected_engines})"
        )

    expected_test_rows = expected_test.count()
    actual_test_rows = read_test.count()
    actual_test_engines = read_test.select(*engine_cols).distinct().count()
    if actual_test_rows != expected_test_rows or actual_test_engines != expected_test_rows:
        raise ValueError(
            f"{test_table}: read-back check failed "
            f"(rows={actual_test_rows}/{expected_test_rows}, distinct_engines={actual_test_engines})"
        )

    for table_name, df in ((train_table, read_train), (test_table, read_test)):
        invalid = invalid_feature_counts(df)
        if invalid:
            raise ValueError(f"{table_name}: invalid values after Hive read-back: {invalid}")

    print("=== Hive Read-Back Verification ===")
    print(f"{train_table}: {actual_train_rows} rows, {zero_rul_rows} engines at rul=0, verified")
    print(f"{test_table}: {actual_test_rows} rows, {actual_test_engines} engines with RUL, verified")


def main():
    parser = argparse.ArgumentParser(
        description="C-MAPSS feature engineering verification and Parquet/Hive writer."
    )
    parser.add_argument(
        "--dataset",
        type=str.upper,
        choices=(*DATASETS.keys(), "ALL"),
        default="FD001",
        help="Prepared C-MAPSS subset to inspect, or ALL for combined mode",
    )
    parser.add_argument(
        "--horizon",
        type=int,
        default=DEFAULT_HORIZON,
        help="Failure risk horizon in cycles for binary target failure_risk (default: 30)",
    )
    parser.add_argument(
        "--window",
        type=int,
        default=DEFAULT_WINDOW,
        help="Causal rolling window size in cycles (default: 5)",
    )
    parser.add_argument("--output-tag", help="Append a tag to the output table names and HDFS directory")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--check-only",
        action="store_true",
        help="Only verify input columns and cycle order (default)",
    )
    mode.add_argument(
        "--check-targets",
        action="store_true",
        help="Verify inputs and validate target construction (rul and failure_risk) without writing Hive tables",
    )
    mode.add_argument(
        "--check-features",
        action="store_true",
        help="Verify inputs, targets, and temporal features without writing Hive tables",
    )
    mode.add_argument(
        "--check-leakage",
        action="store_true",
        help="Verify inputs, targets, temporal features, and anti-leakage rules without writing Hive tables",
    )
    mode.add_argument(
        "--write-features",
        action="store_true",
        help="Run all checks (1-4) and write Parquet feature tables into cmapss_features",
    )
    args = parser.parse_args()

    if args.output_tag and (not args.write_features or not re.fullmatch(r"[a-z][a-z0-9_]*", args.output_tag)):
        parser.error("--output-tag requires --write-features and lowercase letters, digits or underscores, starting with a letter")
    if args.horizon < 0:
        print("FAIL: --horizon must be a non-negative integer", file=sys.stderr)
        return 1
    if args.window < 2:
        print("FAIL: --window must be at least 2 cycles", file=sys.stderr)
        return 1

    spark = (
        SparkSession.builder.appName("feature-engineering-cmapss")
        .config("spark.sql.shuffle.partitions", "8")
        .enableHiveSupport()
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        multi = args.dataset == "ALL"
        frames, engine_cols, _ = load_prepared_frames(spark, args.dataset)
        run_input_checks(frames, args.dataset, engine_cols, multi)
        print(f"{args.dataset} input columns and cycle order check passed.")

        run_checks = args.check_targets or args.check_features or args.check_leakage or args.write_features
        if run_checks:
            train_targets = build_train_targets(frames["train"], engine_cols, args.horizon)
            test_targets = build_test_targets(frames["test"], frames["rul"], engine_cols, args.horizon)
            check_targets(
                train_targets,
                test_targets,
                frames["train"],
                frames["rul"],
                engine_cols,
                args.dataset,
                args.horizon,
            )
            print(f"{args.dataset} target construction check passed.")

        if args.check_features or args.check_leakage or args.write_features:
            train_with_features = add_temporal_features(frames["train"], engine_cols, args.window)
            train_features = build_train_targets(train_with_features, engine_cols, args.horizon)
            test_with_features = add_temporal_features(frames["test"], engine_cols, args.window)
            test_features = build_test_targets(
                test_with_features, frames["rul"], engine_cols, args.horizon
            )
            check_features(
                train_features,
                test_features,
                frames["train"],
                frames["rul"],
                args.dataset,
                args.window,
            )
            print(f"{args.dataset} temporal features check passed.")

        if args.check_leakage or args.write_features:
            check_no_leakage(train_features, test_features, engine_cols, args.dataset)
            print(f"{args.dataset} anti-leakage check passed.")

        if args.write_features:
            prefix = args.dataset.lower()
            if args.output_tag:
                prefix = f"{prefix}_{args.output_tag}"
            write_features(spark, train_features, test_features, prefix, engine_cols)
            print(f"{args.dataset} feature tables validation passed.")
        return 0
    except ValueError as error:
        print(f"FAIL: {error}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
