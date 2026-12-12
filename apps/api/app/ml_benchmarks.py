"""Read the small cross-model comparisons without duplicating stored results."""
from fastapi import APIRouter, HTTPException

from .predictions import Dataset, HISTORY, query

router = APIRouter(prefix="/api/ml/benchmarks")


@router.get("/classification/{dataset}")
def classification(dataset: Dataset):
    result = query("""
        WITH validation AS (
            SELECT t.model_name, t.trial_id, t.is_best, t.threshold, t.recall, t.precision,
                   t.f1_score, t.auc, t.tn, t.fp, t.fn, t.tp, b.train_time_sec, b.prediction_time_sec,
                   CASE WHEN t.evaluation_scope='global_by_dataset' THEN 'global'
                        WHEN t.experiment_id LIKE 'thresholds-%' THEN 'thresholds'
                        ELSE 'grid' END AS phase
            FROM classification_tuning t LEFT JOIN classification_benchmarks b USING (experiment_id)
            WHERE t.dataset=:'ds' AND (t.experiment_id LIKE 'hyperparams-%'
                  OR t.experiment_id LIKE 'thresholds-20261212-094750:%'
                  OR t.experiment_id LIKE 'global-validation:%')
        ), test AS (
            SELECT split_part(m.experiment_id, ':', 3) AS scope, m.model_name,
                   m.recall, m.precision, m.f1_score, m.auc,
                   count(*) FILTER (WHERE failure_risk_actual=0 AND failure_risk_predicted=0) AS tn,
                   count(*) FILTER (WHERE failure_risk_actual=0 AND failure_risk_predicted=1) AS fp,
                   count(*) FILTER (WHERE failure_risk_actual=1 AND failure_risk_predicted=0) AS fn,
                   count(*) FILTER (WHERE failure_risk_actual=1 AND failure_risk_predicted=1) AS tp
            FROM classification_metrics m JOIN classification_predictions p USING (experiment_id)
            WHERE m.dataset=:'ds' AND m.experiment_id LIKE :'history' || ':%'
            GROUP BY m.experiment_id
        )
        SELECT json_build_object(
            'validation', (SELECT json_agg(v ORDER BY model_name,trial_id,threshold) FROM validation v),
            'test', (SELECT json_agg(t ORDER BY scope DESC) FROM test t),
            'saved', (SELECT json_agg(b ORDER BY dataset) FROM classification_benchmarks b
                      WHERE experiment_id LIKE 'model-save:final-20261212:%' AND dataset IN (:'ds','GLOBAL'))
        );
    """, ds=dataset, history=HISTORY)
    if not result["validation"] or not result["test"]:
        raise HTTPException(404, "Comparaison de classification indisponible.")
    return result


@router.get("/regression/{dataset}")
def regression(dataset: Dataset):
    result = query("""
        WITH metrics AS (
            SELECT m.approach, m.model_name, m.feature_engineering, m.val_rmse, m.rmse, m.mae,
                   m.r2, m.is_best_val, t.base_val_rmse, t.base_test_rmse,
                   b.train_time_sec, b.val_pred_sec, b.test_pred_sec
            FROM regression_metrics m
            LEFT JOIN regression_tuning t ON t.experiment_id=m.experiment_id AND t.trial_id='tuning-summary'
            LEFT JOIN regression_benchmarks b ON b.experiment_id=m.experiment_id
            WHERE m.run_id='lot1_v1' AND m.dataset=:'ds'
        )
        SELECT json_build_object(
            'metrics', (SELECT json_agg(m ORDER BY approach,model_name) FROM metrics m),
            'points', (SELECT json_agg(json_build_array(approach, rul_actual, rul_predicted, engine_id)
                              ORDER BY approach,engine_id) FROM regression_predictions
                       WHERE run_id='lot1_v1' AND dataset=:'ds' AND feature_engineering),
            'saved', (SELECT json_agg(b ORDER BY approach) FROM regression_benchmarks b
                      WHERE run_id='regression-save-20261212' AND dataset IN (:'ds','GLOBAL'))
        );
    """, ds=dataset)
    if not result["metrics"] or not result["points"]:
        raise HTTPException(404, "Comparaison de régression indisponible.")
    return result
