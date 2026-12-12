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
    r2 DOUBLE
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
    rul_predicted DOUBLE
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
    prediction_rows BIGINT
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
    is_best BOOLEAN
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
    is_best BOOLEAN
) STORED AS PARQUET;
