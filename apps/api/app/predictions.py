"""Read-only local PostgreSQL access through the existing Compose service."""
import json
import subprocess
import logging
from threading import Lock
from pathlib import Path
from typing import Literal

from fastapi import APIRouter, HTTPException, Header

ROOT = Path(__file__).resolve().parents[3]
router = APIRouter(prefix="/api/ml")
Dataset = Literal["FD001", "FD002", "FD003", "FD004"]
Approach = Literal["A", "B"]
RUN = "test-w5_h30-20261212-v1"
HISTORY = "nasa-test-global-gbt-20261212"
batch_lock = Lock()


@router.post("/batch/{dataset}")
def batch(dataset: Dataset, approach: Approach, x_fleet_action: Literal["score"] = Header()):
    if not batch_lock.acquire(blocking=False):
        raise HTTPException(409, "Un lot Spark est déjà en cours.")
    try:
        command = ["docker", "compose", "run", "--rm", "--no-deps", "-T",
                   "-e", "HADOOP_USER_NAME=hive", "spark", "/opt/spark/bin/spark-submit",
                   "--master", "local[2]", "--driver-memory", "3g",
                   "/opt/project/scripts/ml/score_fleet.py", dataset, approach]
        result = subprocess.run(command, cwd=ROOT, capture_output=True, encoding="utf8", errors="replace")
        for line in result.stdout.splitlines():
            if line.startswith("FLEET_RESULT=") and result.returncode == 0:
                return json.loads(line.split("=", 1)[1])
        logging.error("Spark: %s", (result.stdout + result.stderr)[-6000:])
        raise HTTPException(503, "Échec du lot Spark. Consultez le terminal FastAPI.")
    except (OSError, ValueError) as exc:
        raise HTTPException(503, "Docker ou résultat Spark indisponible.") from exc
    finally:
        batch_lock.release()


def query(sql, **params):
    # psql quotes variables as SQL literals. No shell or published database port.
    command = ["docker", "compose", "exec", "-T", "-e", "PGOPTIONS=-c default_transaction_read_only=on",
               "postgres", "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-U", "maintenance_admin",
               "-d", "predictive_maintenance"]
    for name, value in params.items():
        command.extend(["-v", f"{name}={value}"])
    try:
        output = subprocess.run(command, cwd=ROOT, input=sql, encoding="utf-8", capture_output=True,
                                timeout=15, check=True)
        return json.loads(output.stdout) if output.stdout.strip() else None
    except (OSError, subprocess.SubprocessError, ValueError) as error:
        raise HTTPException(503, "Résultats ML indisponibles. Vérifiez Docker et PostgreSQL.") from error


@router.get("/fleet/{dataset}")
def fleet(dataset: Dataset, approach: Approach = "B"):
    scope = "global" if approach == "B" else "specialized"
    rows = query("""
        WITH fleet AS (
            SELECT r.engine_id, r.cycle, r.rul_predicted, c.failure_probability AS probability,
                   c.failure_risk_predicted = 1 AS critical
            FROM regression_predictions r JOIN classification_predictions c USING(dataset,engine_id,cycle)
            WHERE r.dataset=:'dataset' AND r.run_id='lot1_v1' AND r.approach=:'approach'
              AND c.experiment_id=:'experiment'
        )
        SELECT json_build_object(
            'engines', json_agg(fleet ORDER BY rul_predicted, engine_id),
            'critical', count(*) FILTER (WHERE critical), 'mean_rul', avg(rul_predicted),
            'features', (SELECT max(n_features) FROM regression_benchmarks
                         WHERE run_id='lot1_v1' AND feature_engineering),
            'models', (SELECT count(*) FROM classification_benchmarks
                       WHERE experiment_id LIKE 'model-save:final-20261212:%')
                    + (SELECT count(*) FROM regression_benchmarks WHERE run_id='regression-save-20261212')
        ) FROM fleet;
    """, dataset=dataset, approach=approach, experiment=f"{HISTORY}:{dataset}:{scope}")
    if not rows["engines"]:
        raise HTTPException(404, "Aucune prédiction historique disponible.")
    return dict(rows, dataset=dataset, approach=approach, classification_run=HISTORY, regression_run="lot1_v1")


@router.get("/history/{dataset}/{engine_id}")
def history(dataset: Dataset, engine_id: int, approach: Approach = "B"):
    rows = query("""
        SELECT json_build_object('classification_run', classification_run,
            'regression_run', regression_run, 'threshold', threshold,
            'cycles', json_agg(json_build_object('cycle', cycle, 'rul_actual', rul_actual,
                'rul_predicted', rul_predicted, 'probability', probability) ORDER BY cycle))
        FROM trajectory_predictions
        WHERE run_id=:'run' AND dataset=:'dataset' AND approach=:'approach' AND engine_id=:'engine'
        GROUP BY classification_run, regression_run, threshold;
    """, run=RUN, dataset=dataset, approach=approach, engine=engine_id)
    if not rows:
        raise HTTPException(404, "Aucune trajectoire de test pour ce moteur.")
    return dict(rows, dataset=dataset, approach=approach, engine_id=engine_id, run_id=RUN)
