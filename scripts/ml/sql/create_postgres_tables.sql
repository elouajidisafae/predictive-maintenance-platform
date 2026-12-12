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
    run_id text,
    approach text,
    train_dataset text,
    val_rmse double precision,
    test_mse double precision,
    test_nasa double precision,
    test_nasa_mean double precision,
    is_best_val boolean,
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
    run_id text,
    approach text,
    train_dataset text,
    error double precision,
    abs_error double precision,
    nasa_sample_score double precision,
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
    run_id text,
    approach text,
    train_dataset text,
    n_features integer,
    val_pred_sec double precision,
    test_pred_sec double precision,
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
    params_json text,
    metric_name text NOT NULL,
    metric_value double precision NOT NULL,
    is_best boolean NOT NULL,
    run_id text,
    approach text,
    train_dataset text,
    base_val_rmse double precision,
    base_test_rmse double precision,
    tuned_test_rmse double precision,
    delta_test_rmse double precision,
    tuned_test_mae double precision,
    tuned_test_r2 double precision,
    tune_sec double precision,
    pred_sec double precision,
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
    train_time_sec double precision,
    prediction_time_sec double precision,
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
    experiment_date timestamp without time zone,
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
    experiment_date timestamp without time zone,
    trial_id text NOT NULL,
    params_json text NOT NULL,
    metric_name text NOT NULL,
    metric_value double precision NOT NULL,
    is_best boolean NOT NULL,
    evaluation_scope text NOT NULL,
    threshold double precision NOT NULL,
    accuracy double precision,
    precision double precision,
    recall double precision,
    f1_score double precision,
    auc double precision,
    tn bigint,
    fp bigint,
    fn bigint,
    tp bigint,
    PRIMARY KEY (experiment_id, dataset, trial_id, threshold, evaluation_scope)
);

COMMIT;
