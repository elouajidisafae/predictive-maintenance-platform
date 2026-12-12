\set ON_ERROR_STOP on
BEGIN;
ALTER TABLE public.regression_metrics
    ADD COLUMN IF NOT EXISTS run_id text,
    ADD COLUMN IF NOT EXISTS approach text,
    ADD COLUMN IF NOT EXISTS train_dataset text,
    ADD COLUMN IF NOT EXISTS val_rmse double precision,
    ADD COLUMN IF NOT EXISTS test_mse double precision,
    ADD COLUMN IF NOT EXISTS test_nasa double precision,
    ADD COLUMN IF NOT EXISTS test_nasa_mean double precision,
    ADD COLUMN IF NOT EXISTS is_best_val boolean;
ALTER TABLE public.regression_predictions
    ADD COLUMN IF NOT EXISTS run_id text,
    ADD COLUMN IF NOT EXISTS approach text,
    ADD COLUMN IF NOT EXISTS train_dataset text,
    ADD COLUMN IF NOT EXISTS error double precision,
    ADD COLUMN IF NOT EXISTS abs_error double precision,
    ADD COLUMN IF NOT EXISTS nasa_sample_score double precision;
ALTER TABLE public.regression_benchmarks
    ADD COLUMN IF NOT EXISTS run_id text,
    ADD COLUMN IF NOT EXISTS approach text,
    ADD COLUMN IF NOT EXISTS train_dataset text,
    ADD COLUMN IF NOT EXISTS n_features integer,
    ADD COLUMN IF NOT EXISTS val_pred_sec double precision,
    ADD COLUMN IF NOT EXISTS test_pred_sec double precision;
ALTER TABLE public.regression_tuning
    ADD COLUMN IF NOT EXISTS run_id text,
    ADD COLUMN IF NOT EXISTS approach text,
    ADD COLUMN IF NOT EXISTS train_dataset text,
    ADD COLUMN IF NOT EXISTS base_val_rmse double precision,
    ADD COLUMN IF NOT EXISTS base_test_rmse double precision,
    ADD COLUMN IF NOT EXISTS tuned_test_rmse double precision,
    ADD COLUMN IF NOT EXISTS delta_test_rmse double precision,
    ADD COLUMN IF NOT EXISTS tuned_test_mae double precision,
    ADD COLUMN IF NOT EXISTS tuned_test_r2 double precision,
    ADD COLUMN IF NOT EXISTS tune_sec double precision,
    ADD COLUMN IF NOT EXISTS pred_sec double precision,
    ALTER COLUMN params_json DROP NOT NULL;
COMMIT;
