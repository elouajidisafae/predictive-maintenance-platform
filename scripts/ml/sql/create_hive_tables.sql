-- Tables Parquet du contrat commun pour les résultats Spark ML.

CREATE DATABASE IF NOT EXISTS cmapss_ml_regression;

CREATE TABLE IF NOT EXISTS cmapss_ml_regression.model_metrics (
    experiment_id STRING,
    dataset STRING,
    model_name STRING,
    feature_engineering BOOLEAN,
    optimization STRING,
    seed BIGINT,
    experiment_date TIMESTAMP,
    train_time_sec DOUBLE,
    prediction_time_sec DOUBLE,
    rmse DOUBLE,
    mae DOUBLE,
    r2 DOUBLE,
    run_id STRING,
    approach STRING,
    train_dataset STRING,
    val_rmse DOUBLE,
    test_mse DOUBLE,
    test_nasa DOUBLE,
    test_nasa_mean DOUBLE,
    is_best_val BOOLEAN
) STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS cmapss_ml_regression.model_predictions (
    experiment_id STRING,
    dataset STRING,
    model_name STRING,
    feature_engineering BOOLEAN,
    optimization STRING,
    seed BIGINT,
    experiment_date TIMESTAMP,
    engine_id INT,
    cycle INT,
    rul_actual DOUBLE,
    rul_predicted DOUBLE,
    run_id STRING,
    approach STRING,
    train_dataset STRING,
    `error` DOUBLE,
    abs_error DOUBLE,
    nasa_sample_score DOUBLE
) STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS cmapss_ml_regression.model_benchmarks (
    experiment_id STRING,
    dataset STRING,
    model_name STRING,
    feature_engineering BOOLEAN,
    optimization STRING,
    seed BIGINT,
    experiment_date TIMESTAMP,
    train_time_sec DOUBLE,
    prediction_time_sec DOUBLE,
    train_rows BIGINT,
    prediction_rows BIGINT,
    run_id STRING,
    approach STRING,
    train_dataset STRING,
    n_features INT,
    val_pred_sec DOUBLE,
    test_pred_sec DOUBLE
) STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS cmapss_ml_regression.model_tuning (
    experiment_id STRING,
    dataset STRING,
    model_name STRING,
    feature_engineering BOOLEAN,
    optimization STRING,
    seed BIGINT,
    experiment_date TIMESTAMP,
    trial_id STRING,
    params_json STRING,
    metric_name STRING,
    metric_value DOUBLE,
    is_best BOOLEAN,
    run_id STRING,
    approach STRING,
    train_dataset STRING,
    base_val_rmse DOUBLE,
    base_test_rmse DOUBLE,
    tuned_test_rmse DOUBLE,
    delta_test_rmse DOUBLE,
    tuned_test_mae DOUBLE,
    tuned_test_r2 DOUBLE,
    tune_sec DOUBLE,
    pred_sec DOUBLE
) STORED AS PARQUET;

CREATE DATABASE IF NOT EXISTS cmapss_ml_classification;

CREATE TABLE IF NOT EXISTS cmapss_ml_classification.model_metrics (
    experiment_id STRING,
    dataset STRING,
    model_name STRING,
    feature_engineering BOOLEAN,
    optimization STRING,
    seed BIGINT,
    experiment_date TIMESTAMP,
    train_time_sec DOUBLE,
    prediction_time_sec DOUBLE,
    accuracy DOUBLE,
    `precision` DOUBLE,
    recall DOUBLE,
    f1_score DOUBLE,
    auc DOUBLE
) STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS cmapss_ml_classification.model_predictions (
    experiment_id STRING,
    dataset STRING,
    model_name STRING,
    feature_engineering BOOLEAN,
    optimization STRING,
    seed BIGINT,
    experiment_date TIMESTAMP,
    engine_id INT,
    cycle INT,
    failure_risk_actual INT,
    failure_risk_predicted INT,
    failure_probability DOUBLE
) STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS cmapss_ml_classification.model_benchmarks (
    experiment_id STRING,
    dataset STRING,
    model_name STRING,
    feature_engineering BOOLEAN,
    optimization STRING,
    seed BIGINT,
    experiment_date TIMESTAMP,
    train_time_sec DOUBLE,
    prediction_time_sec DOUBLE,
    train_rows BIGINT,
    prediction_rows BIGINT
) STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS cmapss_ml_classification.model_tuning (
    experiment_id STRING,
    dataset STRING,
    model_name STRING,
    feature_engineering BOOLEAN,
    optimization STRING,
    seed BIGINT,
    experiment_date TIMESTAMP,
    trial_id STRING,
    params_json STRING,
    metric_name STRING,
    metric_value DOUBLE,
    is_best BOOLEAN,
    evaluation_scope STRING,
    threshold DOUBLE,
    accuracy DOUBLE,
    `precision` DOUBLE,
    recall DOUBLE,
    f1_score DOUBLE,
    auc DOUBLE,
    tn BIGINT,
    fp BIGINT,
    fn BIGINT,
    tp BIGINT
) STORED AS PARQUET;
