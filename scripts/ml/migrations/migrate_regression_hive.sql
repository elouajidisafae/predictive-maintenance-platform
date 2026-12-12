ALTER TABLE cmapss_ml_regression.model_metrics ADD COLUMNS (
    run_id STRING,
    approach STRING,
    train_dataset STRING,
    val_rmse DOUBLE,
    test_mse DOUBLE,
    test_nasa DOUBLE,
    test_nasa_mean DOUBLE,
    is_best_val BOOLEAN
);
ALTER TABLE cmapss_ml_regression.model_predictions ADD COLUMNS (
    run_id STRING,
    approach STRING,
    train_dataset STRING,
    `error` DOUBLE,
    abs_error DOUBLE,
    nasa_sample_score DOUBLE
);
ALTER TABLE cmapss_ml_regression.model_benchmarks ADD COLUMNS (
    run_id STRING,
    approach STRING,
    train_dataset STRING,
    n_features INT,
    val_pred_sec DOUBLE,
    test_pred_sec DOUBLE
);
ALTER TABLE cmapss_ml_regression.model_tuning ADD COLUMNS (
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
);
