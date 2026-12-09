"""Read local aggregate metrics exported after Spark ML evaluation."""

from csv import DictReader
from enum import Enum
from math import isfinite
from pathlib import Path

from fastapi import HTTPException
from pydantic import BaseModel


class Target(str, Enum):
    rul = "rul"
    panne_proche = "panne_proche"


METRICS = {
    Target.rul: {"rmse", "mae", "r2"},
    Target.panne_proche: {"f1", "precision", "recall", "auc"},
}
FIELDS = {"dataset", "target", "evaluation", "model", "metric", "value"}
RESULTS_PATH = Path(__file__).resolve().parents[3] / "data" / "visualisation" / "model-metrics.csv"


class ModelMetric(BaseModel):
    evaluation: str
    model: str
    metric: str
    value: float


def read_model_metrics(dataset: str, target: Target) -> list[ModelMetric]:
    try:
        file = RESULTS_PATH.open(encoding="utf-8-sig", newline="")
    except FileNotFoundError:
        return []

    output = []
    keys = set()
    with file:
        reader = DictReader(file)
        if not FIELDS.issubset(reader.fieldnames or ()):
            raise HTTPException(status_code=422, detail="L’en-tête du CSV des modèles est incomplet.")
        for row in reader:
            if (row["dataset"], row["target"]) != (dataset, target.value):
                continue
            evaluation = (row["evaluation"] or "").strip()
            model = (row["model"] or "").strip()
            metric = row["metric"]
            key = (evaluation, model, metric)
            try:
                value = float(row["value"])
                if not evaluation or not model or metric not in METRICS[target] or not isfinite(value) or key in keys:
                    raise ValueError
            except (ValueError, TypeError) as error:
                raise HTTPException(
                    status_code=422, detail=f"Mesure ML invalide ou en double à la ligne {reader.line_num}."
                ) from error
            keys.add(key)
            output.append(ModelMetric(evaluation=evaluation, model=model, metric=metric, value=value))
    return sorted(output, key=lambda item: (item.evaluation, item.model, item.metric))
