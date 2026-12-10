\set ON_ERROR_STOP on
SELECT 'CREATE DATABASE predictive_maintenance' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'predictive_maintenance') \gexec
\connect predictive_maintenance
BEGIN;

CREATE TABLE IF NOT EXISTS regression_metrics (
    experiment_id text NOT NULL,
    dataset text NOT NULL,
    model_name text NOT NULL,
    feature_engineering boolean NOT NULL,
    optimization text NOT NULL,
    seed bigint NOT NULL,
    experiment_date timestamp without time zone NOT NULL,
    train_time_sec double precision NOT NULL,
    prediction_time_sec double precision NOT NULL,
    rmse double precision NOT NULL,
    mae double precision NOT NULL,
    r2 double precision NOT NULL,
    PRIMARY KEY (experiment_id)
);

CREATE TABLE IF NOT EXISTS regression_predictions (
    experiment_id text NOT NULL,
    dataset text NOT NULL,
    model_name text NOT NULL,
    feature_engineering boolean NOT NULL,
    optimization text NOT NULL,
    seed bigint NOT NULL,
    experiment_date timestamp without time zone NOT NULL,
    engine_id integer NOT NULL,
    cycle integer NOT NULL,
    rul_actual double precision NOT NULL,
    rul_predicted double precision NOT NULL,
    PRIMARY KEY (experiment_id, engine_id, cycle)
);

CREATE TABLE IF NOT EXISTS regression_benchmarks (
    experiment_id text NOT NULL,
    dataset text NOT NULL,
    model_name text NOT NULL,
    feature_engineering boolean NOT NULL,
    optimization text NOT NULL,
    seed bigint NOT NULL,
    experiment_date timestamp without time zone NOT NULL,
    train_time_sec double precision NOT NULL,
    prediction_time_sec double precision NOT NULL,
    train_rows bigint NOT NULL,
    prediction_rows bigint NOT NULL,
    PRIMARY KEY (experiment_id)
);

CREATE TABLE IF NOT EXISTS regression_tuning (
    experiment_id text NOT NULL,
    dataset text NOT NULL,
    model_name text NOT NULL,
    feature_engineering boolean NOT NULL,
    optimization text NOT NULL,
    seed bigint NOT NULL,
    experiment_date timestamp without time zone NOT NULL,
    trial_id text NOT NULL,
    params_json text NOT NULL,
    metric_name text NOT NULL,
    metric_value double precision NOT NULL,
    is_best boolean NOT NULL,
    PRIMARY KEY (experiment_id, trial_id)
);

CREATE TABLE IF NOT EXISTS classification_metrics (
    experiment_id text NOT NULL,
    dataset text NOT NULL,
    model_name text NOT NULL,
    feature_engineering boolean NOT NULL,
    optimization text NOT NULL,
    seed bigint NOT NULL,
    experiment_date timestamp without time zone NOT NULL,
    train_time_sec double precision NOT NULL,
    prediction_time_sec double precision NOT NULL,
    accuracy double precision NOT NULL,
    precision double precision NOT NULL,
    recall double precision NOT NULL,
    f1_score double precision NOT NULL,
    auc double precision NOT NULL,
    PRIMARY KEY (experiment_id)
);

CREATE TABLE IF NOT EXISTS classification_predictions (
    experiment_id text NOT NULL,
    dataset text NOT NULL,
    model_name text NOT NULL,
    feature_engineering boolean NOT NULL,
    optimization text NOT NULL,
    seed bigint NOT NULL,
    experiment_date timestamp without time zone NOT NULL,
    engine_id integer NOT NULL,
    cycle integer NOT NULL,
    failure_risk_actual integer NOT NULL,
    failure_risk_predicted integer NOT NULL,
    failure_probability double precision,
    PRIMARY KEY (experiment_id, engine_id, cycle)
);

CREATE TABLE IF NOT EXISTS classification_benchmarks (
    experiment_id text NOT NULL,
    dataset text NOT NULL,
    model_name text NOT NULL,
    feature_engineering boolean NOT NULL,
    optimization text NOT NULL,
    seed bigint NOT NULL,
    experiment_date timestamp without time zone NOT NULL,
    train_time_sec double precision NOT NULL,
    prediction_time_sec double precision NOT NULL,
    train_rows bigint NOT NULL,
    prediction_rows bigint NOT NULL,
    PRIMARY KEY (experiment_id)
);

CREATE TABLE IF NOT EXISTS classification_tuning (
    experiment_id text NOT NULL,
    dataset text NOT NULL,
    model_name text NOT NULL,
    feature_engineering boolean NOT NULL,
    optimization text NOT NULL,
    seed bigint NOT NULL,
    experiment_date timestamp without time zone NOT NULL,
    trial_id text NOT NULL,
    params_json text NOT NULL,
    metric_name text NOT NULL,
    metric_value double precision NOT NULL,
    is_best boolean NOT NULL,
    PRIMARY KEY (experiment_id, trial_id)
);

COMMIT;
